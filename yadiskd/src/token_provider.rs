use std::sync::Arc;
use std::time::{Duration, Instant};

use thiserror::Error;
use yadisk_core::{OAuthClient, OAuthError};

use crate::storage::{OAuthState, StorageError, TokenStore};

const SAVE_RETRY_INTERVAL: Duration = Duration::from_secs(60);
/// The refresh token expires together with the access token. Yandex advises to
/// renew both every three months, long before that.
const RENEW_AFTER_SECS: i64 = 30 * 24 * 3600;
const RENEW_RETRY_INTERVAL: Duration = Duration::from_secs(24 * 3600);

#[derive(Debug, Error)]
pub enum TokenProviderError {
    #[error("not signed in")]
    SignedOut,
    #[error("oauth client is required to refresh expired token")]
    MissingOAuthClient,
    #[error("refresh token is missing")]
    MissingRefreshToken,
    #[error("oauth refresh failed: {0}")]
    OAuth(#[from] OAuthError),
    #[error("failed to save token: {0}")]
    Storage(Box<StorageError>),
}

impl From<StorageError> for TokenProviderError {
    fn from(err: StorageError) -> Self {
        Self::Storage(Box::new(err))
    }
}

impl TokenProviderError {
    /// Whether only signing in again helps.
    pub fn needs_sign_in(&self) -> bool {
        match self {
            Self::MissingOAuthClient | Self::MissingRefreshToken => true,
            Self::OAuth(OAuthError::Api { status, .. }) => {
                matches!(status.as_u16(), 400 | 401 | 403)
            }
            _ => false,
        }
    }
}

/// Holds the current token. An empty access token means signed out.
pub struct TokenProvider {
    state: OAuthState,
    oauth_client: Option<OAuthClient>,
    refresh_skew_secs: i64,
    store: Option<Arc<dyn TokenStore>>,
    /// Set while the current token is not in the store: when to try again.
    save_at: Option<Instant>,
    /// Not to be renewed early before this moment.
    renew_at: Option<Instant>,
}

impl TokenProvider {
    pub fn new(state: OAuthState, oauth_client: Option<OAuthClient>) -> Self {
        Self {
            state,
            oauth_client,
            refresh_skew_secs: 60,
            store: None,
            save_at: None,
            renew_at: None,
        }
    }

    pub async fn valid_access_token(&mut self) -> Result<String, TokenProviderError> {
        if self.state.access_token.is_empty() {
            return Err(TokenProviderError::SignedOut);
        }
        if self.should_refresh() {
            self.refresh().await?;
        } else if self.save_at.is_some_and(|at| at <= Instant::now()) {
            self.save_refreshed().await;
        } else if self.should_renew() {
            self.renew_at = Some(Instant::now() + RENEW_RETRY_INTERVAL);
            // The current token still works.
            if let Err(err) = self.refresh().await {
                eprintln!("[yadiskd] warning: failed to renew the token early: {err}");
            }
        }
        Ok(self.state.access_token.clone())
    }

    pub fn state(&self) -> &OAuthState {
        &self.state
    }

    /// Replaces a token the server refused, unless another request did already.
    pub async fn replace_rejected(&mut self, used: &str) -> Result<String, TokenProviderError> {
        if self.state.access_token != used {
            return self.valid_access_token().await;
        }
        self.refresh_now().await
    }

    pub async fn refresh_now(&mut self) -> Result<String, TokenProviderError> {
        if self.state.access_token.is_empty() {
            return Err(TokenProviderError::SignedOut);
        }
        self.refresh().await?;
        Ok(self.state.access_token.clone())
    }

    /// Uses a token that is already in `store`.
    pub fn restore(&mut self, state: OAuthState, store: Option<Arc<dyn TokenStore>>) {
        self.state = state;
        self.store = store;
        self.save_at = None;
        self.renew_at = None;
    }

    /// Saves a new token and uses it from now on.
    pub async fn sign_in(
        &mut self,
        state: OAuthState,
        store: Arc<dyn TokenStore>,
    ) -> Result<(), TokenProviderError> {
        save_state(Arc::clone(&store), state.clone()).await?;
        self.restore(state, Some(store));
        Ok(())
    }

    /// Forgets the token, so that nothing can use it or write it back.
    pub fn sign_out(&mut self) {
        self.restore(OAuthState::from_access_token(String::new()), None);
    }

    /// The previous refresh token may be invalid by now, so a failure to save is
    /// retried, but does not stop the work.
    async fn save_refreshed(&mut self) {
        let Some(store) = self.store.clone() else {
            return;
        };
        self.save_at = Some(Instant::now() + SAVE_RETRY_INTERVAL);
        match save_state(store, self.state.clone()).await {
            Ok(()) => self.save_at = None,
            Err(err) => eprintln!("[yadiskd] warning: failed to save refreshed token: {err}"),
        }
    }

    fn should_refresh(&self) -> bool {
        let Some(expires_at) = self.state.expires_at else {
            return false;
        };
        expires_at <= now_unix().saturating_add(self.refresh_skew_secs)
    }

    fn should_renew(&self) -> bool {
        let is_old = self
            .state
            .obtained_at
            .is_none_or(|at| at.saturating_add(RENEW_AFTER_SECS) <= now_unix());
        is_old
            && self.state.refresh_token.is_some()
            && self.oauth_client.is_some()
            && self.renew_at.is_none_or(|at| at <= Instant::now())
    }

    async fn refresh(&mut self) -> Result<(), TokenProviderError> {
        let refresh_token = self
            .state
            .refresh_token
            .clone()
            .ok_or(TokenProviderError::MissingRefreshToken)?;
        let client = self
            .oauth_client
            .as_ref()
            .ok_or(TokenProviderError::MissingOAuthClient)?;
        let token = client
            .refresh_token(&refresh_token, self.state.scope.as_deref())
            .await?;
        let mut refreshed = OAuthState::from_oauth_token(&token);
        if refreshed.refresh_token.is_none() {
            refreshed.refresh_token = Some(refresh_token);
        }
        if refreshed.scope.is_none() {
            refreshed.scope = self.state.scope.clone();
        }
        if refreshed.token_type.is_none() {
            refreshed.token_type = self.state.token_type.clone();
        }
        self.state = refreshed;
        self.save_refreshed().await;
        Ok(())
    }
}

/// The keyring client blocks, possibly until the user unlocks the keyring.
async fn save_state(store: Arc<dyn TokenStore>, state: OAuthState) -> Result<(), StorageError> {
    match tokio::task::spawn_blocking(move || store.save(&state)).await {
        Ok(result) => result,
        Err(err) => std::panic::resume_unwind(err.into_panic()),
    }
}

fn now_unix() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use wiremock::matchers::{body_string_contains, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn returns_current_token_when_not_expired() {
        let mut provider = TokenProvider::new(
            OAuthState {
                access_token: "token-1".into(),
                refresh_token: Some("refresh-1".into()),
                expires_at: Some(i64::MAX),
                scope: Some("disk:read".into()),
                token_type: Some("bearer".into()),
                obtained_at: Some(i64::MAX),
            },
            None,
        );

        let token = provider
            .valid_access_token()
            .await
            .expect("token should be valid");
        assert_eq!(token, "token-1");
    }

    #[tokio::test]
    async fn refreshes_token_when_expired() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/token"))
            .and(body_string_contains("grant_type=refresh_token"))
            .and(body_string_contains("refresh_token=refresh-1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "access_token": "new-token",
                "token_type": "bearer",
                "expires_in": 3600,
                "refresh_token": "refresh-2",
                "scope": "disk:read"
            })))
            .mount(&server)
            .await;
        let oauth_client = OAuthClient::with_base_url(&server.uri(), "client-id", "secret")
            .expect("oauth client should be built");
        let mut provider = TokenProvider::new(
            OAuthState {
                access_token: "old-token".into(),
                refresh_token: Some("refresh-1".into()),
                expires_at: Some(0),
                scope: Some("disk:read".into()),
                token_type: Some("bearer".into()),
                obtained_at: Some(i64::MAX),
            },
            Some(oauth_client),
        );

        let token = provider
            .valid_access_token()
            .await
            .expect("token should refresh");
        assert_eq!(token, "new-token");
        assert_eq!(provider.state().refresh_token.as_deref(), Some("refresh-2"));
    }

    #[tokio::test]
    async fn returns_error_when_expired_and_no_refresh_token() {
        let mut provider = TokenProvider::new(
            OAuthState {
                access_token: "old-token".into(),
                refresh_token: None,
                expires_at: Some(0),
                scope: None,
                token_type: Some("bearer".into()),
                obtained_at: Some(i64::MAX),
            },
            None,
        );

        let err = provider
            .valid_access_token()
            .await
            .expect_err("expected missing refresh token error");
        assert!(matches!(err, TokenProviderError::MissingRefreshToken));
    }

    #[tokio::test]
    async fn returns_error_when_expired_without_oauth_client() {
        let mut provider = TokenProvider::new(
            OAuthState {
                access_token: "old-token".into(),
                refresh_token: Some("refresh-1".into()),
                expires_at: Some(0),
                scope: None,
                token_type: Some("bearer".into()),
                obtained_at: Some(i64::MAX),
            },
            None,
        );

        let err = provider
            .valid_access_token()
            .await
            .expect_err("expected missing client error");
        assert!(matches!(err, TokenProviderError::MissingOAuthClient));
    }

    #[derive(Default)]
    struct MemoryStore {
        saved: std::sync::Mutex<Vec<OAuthState>>,
        failures: std::sync::atomic::AtomicUsize,
    }

    impl TokenStore for MemoryStore {
        fn save(&self, state: &OAuthState) -> Result<(), StorageError> {
            use std::sync::atomic::Ordering;
            let failures = self.failures.load(Ordering::SeqCst);
            if failures > 0 {
                self.failures.store(failures - 1, Ordering::SeqCst);
                return Err(StorageError::TokenNotFound);
            }
            self.saved.lock().unwrap().push(state.clone());
            Ok(())
        }
    }

    async fn provider_with_store(server: &MockServer, store: &Arc<MemoryStore>) -> TokenProvider {
        Mock::given(method("POST"))
            .and(path("/token"))
            .and(body_string_contains("refresh_token=refresh-1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "access_token": "new-token",
                "token_type": "bearer",
                "expires_in": 3600,
                "refresh_token": "refresh-2"
            })))
            .expect(1)
            .mount(server)
            .await;
        let client = OAuthClient::with_base_url(&server.uri(), "client-id", "secret").unwrap();
        let mut state = OAuthState::from_access_token("old-token");
        state.refresh_token = Some("refresh-1".into());
        let mut provider =
            TokenProvider::new(OAuthState::from_access_token(String::new()), Some(client));
        provider.restore(state, Some(Arc::clone(store) as Arc<dyn TokenStore>));
        provider
    }

    #[tokio::test]
    async fn refreshed_token_is_saved_once_for_concurrent_rejections() {
        let server = MockServer::start().await;
        let store = Arc::new(MemoryStore::default());
        let mut provider = provider_with_store(&server, &store).await;
        for _ in 0..3 {
            let token = provider.replace_rejected("old-token").await.unwrap();
            assert_eq!(token, "new-token");
        }
        let saved = store.saved.lock().unwrap();
        assert_eq!(saved.len(), 1);
        assert_eq!(saved[0].refresh_token.as_deref(), Some("refresh-2"));
    }

    #[tokio::test]
    async fn failed_save_is_retried_until_it_succeeds() {
        let server = MockServer::start().await;
        let store = Arc::new(MemoryStore::default());
        store.failures.store(1, std::sync::atomic::Ordering::SeqCst);
        let mut provider = provider_with_store(&server, &store).await;
        assert_eq!(provider.refresh_now().await.unwrap(), "new-token");
        assert!(store.saved.lock().unwrap().is_empty());
        provider.save_at = Some(Instant::now());
        provider.valid_access_token().await.unwrap();
        assert_eq!(store.saved.lock().unwrap().len(), 1);
        assert!(provider.save_at.is_none());
    }

    #[tokio::test]
    async fn old_token_is_renewed_long_before_it_expires() {
        let server = MockServer::start().await;
        let store = Arc::new(MemoryStore::default());
        let mut provider = provider_with_store(&server, &store).await;
        provider.state.expires_at = Some(i64::MAX);
        provider.state.obtained_at = Some(now_unix() - RENEW_AFTER_SECS + 1000);
        assert_eq!(provider.valid_access_token().await.unwrap(), "old-token");
        provider.state.obtained_at = Some(now_unix() - RENEW_AFTER_SECS);
        assert_eq!(provider.valid_access_token().await.unwrap(), "new-token");
        assert_eq!(store.saved.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn token_stays_in_use_if_it_cannot_be_renewed_early() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(400))
            .expect(1)
            .mount(&server)
            .await;
        let client = OAuthClient::with_base_url(&server.uri(), "client-id", "secret").unwrap();
        let mut state = OAuthState::from_access_token("old-token");
        state.refresh_token = Some("refresh-1".into());
        let mut provider = TokenProvider::new(state, Some(client));
        for _ in 0..3 {
            assert_eq!(provider.valid_access_token().await.unwrap(), "old-token");
        }
    }

    #[tokio::test]
    async fn signed_out_provider_neither_returns_nor_saves_a_token() {
        let server = MockServer::start().await;
        let store = Arc::new(MemoryStore::default());
        let mut provider = provider_with_store(&server, &store).await;
        provider.refresh_now().await.unwrap();
        provider.save_at = Some(Instant::now());
        provider.sign_out();
        for result in [
            provider.valid_access_token().await,
            provider.replace_rejected("new-token").await,
        ] {
            assert!(matches!(result, Err(TokenProviderError::SignedOut)));
        }
        assert_eq!(store.saved.lock().unwrap().len(), 1);
    }
}
