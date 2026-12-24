//! The application registered at Yandex that the user signs in to.

use yadisk_core::{OAuthClient, OAuthError};

/// Set when official packages are built. It is not a secret: PKCE protects the
/// sign-in, so no client secret is shipped.
const SHARED_CLIENT_ID: Option<&str> = option_env!("YADISK_OAUTH_CLIENT_ID");

#[derive(Debug, PartialEq, Eq)]
pub struct OAuthApp {
    pub client_id: String,
    client_secret: Option<String>,
}

impl OAuthApp {
    /// The application of the user, otherwise the shared one.
    pub fn configured() -> Option<Self> {
        Self::choose(
            std::env::var("YADISK_CLIENT_ID").ok(),
            std::env::var("YADISK_CLIENT_SECRET").ok(),
            SHARED_CLIENT_ID,
        )
    }

    fn choose(id: Option<String>, secret: Option<String>, shared: Option<&str>) -> Option<Self> {
        let given = |value: Option<String>| {
            value
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };
        if let Some(client_id) = given(id) {
            return Some(Self {
                client_id,
                client_secret: given(secret),
            });
        }
        Some(Self {
            client_id: given(shared.map(String::from))?,
            client_secret: None,
        })
    }

    pub fn client(&self) -> Result<OAuthClient, OAuthError> {
        match &self.client_secret {
            Some(secret) => OAuthClient::new(&self.client_id, secret),
            None => OAuthClient::public(&self.client_id),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn own_application_comes_before_the_shared_one() {
        let text = |value: &str| Some(value.to_string());
        let app = OAuthApp::choose(text("own"), text("secret"), Some("shared")).unwrap();
        assert_eq!(
            (app.client_id.as_str(), app.client_secret),
            ("own", text("secret"))
        );
        // The secret of another application must not be sent for the shared one.
        let app = OAuthApp::choose(text(" "), text("secret"), Some("shared")).unwrap();
        assert_eq!(
            (app.client_id.as_str(), app.client_secret),
            ("shared", None)
        );
        assert_eq!(OAuthApp::choose(None, None, Some("")), None);
        assert_eq!(OAuthApp::choose(None, None, None), None);
    }
}
