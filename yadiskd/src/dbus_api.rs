#![allow(dead_code)]

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::sync::RwLock;
use url::Url;
use yadisk_core::OAuthClient;
use yadisk_integrations::components::IntegrationStatus;
use yadisk_integrations::ids::{
    DBUS_ERROR_BUSY, DBUS_ERROR_FAILED, DBUS_ERROR_INVALID_PATH, DBUS_ERROR_NOT_FOUND,
    FUSE_STAGING_DIR,
};
use zbus::{interface, object_server::SignalEmitter};

use crate::daemon::SyncFolder;
use crate::oauth_app::OAuthApp;
use crate::storage::{OAuthState, TokenStorage};
use crate::sync::engine::AuthStatus;
use crate::sync::engine::EngineError;
use crate::sync::engine::PathDisplayState;
use crate::sync::engine::SyncEngine;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathState {
    CloudOnly,
    Cached,
    Syncing,
    Error,
    Partial,
    Temporary,
}

impl PathState {
    pub fn as_str(self) -> &'static str {
        match self {
            PathState::CloudOnly => "cloud_only",
            PathState::Cached => "cached",
            PathState::Syncing => "syncing",
            PathState::Error => "error",
            PathState::Partial => "partial",
            PathState::Temporary => "temporary",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConflictInfo {
    pub id: u64,
    pub path: String,
    pub renamed_local: String,
}

type FullStateSnapshot = (Vec<(String, String)>, Vec<(u64, String, String)>);

#[derive(Debug, Error)]
pub enum DbusServiceError {
    #[error("path does not exist")]
    NotFound,
    #[error("operation in progress")]
    Busy,
    #[error("invalid path")]
    InvalidPath,
    #[error("operation failed")]
    Failed,
}

pub fn dbus_error_name(err: &DbusServiceError) -> &'static str {
    match err {
        DbusServiceError::NotFound => DBUS_ERROR_NOT_FOUND,
        DbusServiceError::Busy => DBUS_ERROR_BUSY,
        DbusServiceError::InvalidPath => DBUS_ERROR_INVALID_PATH,
        DbusServiceError::Failed => DBUS_ERROR_FAILED,
    }
}

fn map_to_fdo(err: DbusServiceError) -> zbus::fdo::Error {
    zbus::fdo::Error::Failed(format!("{}: {}", dbus_error_name(&err), err))
}

#[derive(Default)]
pub struct SyncDbusService {
    backend: Option<Arc<SyncEngine>>,
    states: RwLock<HashMap<String, PathState>>,
    pinned: RwLock<HashMap<String, bool>>,
    conflicts: RwLock<Vec<ConflictInfo>>,
    folder: Arc<SyncFolder>,
}

impl SyncDbusService {
    pub fn with_engine(engine: Arc<SyncEngine>, folder: Arc<SyncFolder>) -> Self {
        Self {
            folder,
            backend: Some(engine),
            states: RwLock::new(HashMap::new()),
            pinned: RwLock::new(HashMap::new()),
            conflicts: RwLock::new(Vec::new()),
        }
    }

    fn engine(&self) -> zbus::fdo::Result<&SyncEngine> {
        self.backend
            .as_deref()
            .ok_or_else(|| map_to_fdo(DbusServiceError::Failed))
    }

    /// Checks a path that is already spelled as in the index.
    fn index_path(path: &str) -> zbus::fdo::Result<&str> {
        let valid = path
            .strip_prefix("disk:/")
            .is_some_and(|rest| rest.split('/').all(|name| !matches!(name, "" | "." | "..")));
        valid
            .then_some(path)
            .ok_or_else(|| map_to_fdo(DbusServiceError::InvalidPath))
    }

    fn canonical_slash_path(path: &str) -> Result<String, DbusServiceError> {
        if path.is_empty() {
            return Err(DbusServiceError::InvalidPath);
        }
        if let Some(rest) = path.strip_prefix("disk:/") {
            let suffix = rest.trim_start_matches('/');
            return Ok(if suffix.is_empty() {
                "/".to_string()
            } else {
                format!("/{suffix}")
            });
        }
        if path.starts_with('/') {
            return Ok(path.to_string());
        }
        Err(DbusServiceError::InvalidPath)
    }

    fn canonical_disk_path(path: &str) -> Result<String, DbusServiceError> {
        let slash = Self::canonical_slash_path(path)?;
        let suffix = slash.trim_start_matches('/');
        Ok(if suffix.is_empty() {
            "disk:/".to_string()
        } else {
            format!("disk:/{suffix}")
        })
    }

    fn path_candidates(path: &str) -> Result<[String; 2], DbusServiceError> {
        let slash = Self::canonical_slash_path(path)?;
        let disk = Self::canonical_disk_path(&slash)?;
        Ok([slash, disk])
    }

    pub(crate) fn from_path_display_state(state: PathDisplayState) -> PathState {
        match state {
            PathDisplayState::CloudOnly => PathState::CloudOnly,
            PathDisplayState::Cached => PathState::Cached,
            PathDisplayState::Syncing => PathState::Syncing,
            PathDisplayState::Error => PathState::Error,
            PathDisplayState::Partial => PathState::Partial,
            PathDisplayState::Temporary => PathState::Temporary,
        }
    }

    async fn full_state_snapshot(&self) -> zbus::fdo::Result<FullStateSnapshot> {
        if let Some(engine) = &self.backend {
            let mut states = HashMap::new();
            for (path, state) in engine.display_states("/").await.map_err(map_engine_error)? {
                let slash = Self::canonical_slash_path(&path).map_err(map_to_fdo)?;
                states.insert(
                    slash,
                    Self::from_path_display_state(state).as_str().to_string(),
                );
            }
            let conflicts = engine.list_conflicts().await.map_err(map_engine_error)?;
            let mut states: Vec<_> = states.into_iter().collect();
            states.sort_by(|a, b| a.0.cmp(&b.0));
            let mut conflicts: Vec<_> = conflicts
                .into_iter()
                .map(|c| (u64::try_from(c.id).unwrap_or(0), c.path, c.renamed_local))
                .collect();
            conflicts.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            return Ok((states, conflicts));
        }

        let states = self.states.read().await;
        let mut snapshot_states: Vec<_> = states
            .iter()
            .map(|(path, state)| (path.clone(), state.as_str().to_string()))
            .collect();
        snapshot_states.sort_by(|a, b| a.0.cmp(&b.0));
        drop(states);

        let conflicts = self.conflicts.read().await;
        let mut snapshot_conflicts: Vec<_> = conflicts
            .iter()
            .map(|c| (c.id, c.path.clone(), c.renamed_local.clone()))
            .collect();
        snapshot_conflicts.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        Ok((snapshot_states, snapshot_conflicts))
    }
}

/// The mount can only pass on an error number.
fn log_mount_error(err: EngineError) -> zbus::fdo::Error {
    eprintln!("[yadiskd] change from the mount failed: {err}");
    map_engine_error(err)
}

fn map_engine_error(err: EngineError) -> zbus::fdo::Error {
    match err {
        EngineError::MissingItem(_) => map_to_fdo(DbusServiceError::NotFound),
        EngineError::UnsyncedChanges { .. } => map_to_fdo(DbusServiceError::Busy),
        _ => map_to_fdo(DbusServiceError::Failed),
    }
}

/// What the daemon runs with, for the settings page.
#[derive(Debug, Clone, Copy, Default)]
pub struct ReportedSettings {
    pub cloud_poll_secs: u64,
    pub worker_loop_ms: u64,
    pub local_watcher_enabled: bool,
}

/// How many problems are reported at once.
const MAX_REPORTED_PROBLEMS: usize = 100;

pub struct ControlDbusService {
    settings: ReportedSettings,
    backend: Option<Arc<SyncEngine>>,
    folder: Arc<SyncFolder>,
    daemon_status: Arc<RwLock<(String, String)>>,
    auth_override: RwLock<Option<(String, String)>>,
    auth_session: RwLock<Option<AuthSession>>,
    integration_override: RwLock<Option<(String, String)>>,
    quit: Option<tokio::sync::mpsc::UnboundedSender<()>>,
}

#[derive(Clone)]
struct AuthSession {
    oauth_client: OAuthClient,
    authorize_url: String,
    redirect_uri: Option<String>,
    code_verifier: String,
}

impl ControlDbusService {
    pub fn daemon_status_handle() -> Arc<RwLock<(String, String)>> {
        Arc::new(RwLock::new(("running".to_string(), "idle".to_string())))
    }

    pub fn with_engine(engine: Arc<SyncEngine>) -> Self {
        Self::with_engine_and_status(engine, Arc::default(), Self::daemon_status_handle())
    }

    pub fn with_engine_and_status(
        engine: Arc<SyncEngine>,
        folder: Arc<SyncFolder>,
        daemon_status: Arc<RwLock<(String, String)>>,
    ) -> Self {
        Self {
            settings: ReportedSettings::default(),
            backend: Some(engine),
            folder,
            daemon_status,
            auth_override: RwLock::new(None),
            auth_session: RwLock::new(None),
            integration_override: RwLock::new(None),
            quit: None,
        }
    }

    pub fn with_quit(mut self, quit: tokio::sync::mpsc::UnboundedSender<()>) -> Self {
        self.quit = Some(quit);
        self
    }

    pub fn with_settings(mut self, settings: ReportedSettings) -> Self {
        self.settings = settings;
        self
    }

    async fn daemon_status_tuple(&self) -> (String, String) {
        if self.backend.is_some() {
            return self.daemon_status.read().await.clone();
        }
        let has_work = if let Some(engine) = &self.backend {
            engine.has_active_or_queued_work().await.unwrap_or(false)
        } else {
            false
        };
        if has_work {
            (
                "busy".to_string(),
                "queued or active operations".to_string(),
            )
        } else {
            ("running".to_string(), "idle".to_string())
        }
    }

    fn auth_status_tuple(status: AuthStatus) -> (String, String) {
        let (state, message) = match status {
            AuthStatus::SignedIn => ("authorized", "saved token found"),
            AuthStatus::SignedOut => ("unauthorized", "token is missing"),
            AuthStatus::Rejected => ("error", "token rejected"),
            AuthStatus::StorageUnavailable => ("error", "token storage unavailable"),
            AuthStatus::OtherAccount => ("error", "another account"),
        };
        (state.to_string(), message.to_string())
    }

    /// Leaves the sign-in dialog state and shows the real status again.
    async fn finish_auth_session(&self, state: &str, message: &str) {
        *self.auth_session.write().await = None;
        if self.backend.is_some() {
            *self.auth_override.write().await = None;
        } else {
            self.set_auth_override(state, message).await;
        }
    }

    async fn set_auth_override(&self, state: &str, message: &str) {
        let mut auth_override = self.auth_override.write().await;
        *auth_override = Some((state.to_string(), message.to_string()));
    }

    fn oauth_client_from_env() -> Result<(OAuthClient, String), zbus::fdo::Error> {
        let app = OAuthApp::configured()
            .ok_or_else(|| zbus::fdo::Error::Failed("YADISK_CLIENT_ID is missing".to_string()))?;
        let oauth_client = app
            .client()
            .map_err(|err| zbus::fdo::Error::Failed(format!("oauth client init failed: {err}")))?;
        Ok((oauth_client, app.client_id))
    }

    fn oauth_redirect_uri_from_env() -> Option<String> {
        let value = std::env::var("YADISK_REDIRECT_URI").ok()?;
        let value = value.trim().to_string();
        if value.is_empty() {
            return None;
        }
        Some(value)
    }

    fn manual_authorize_url(
        client_id: &str,
        redirect_uri: Option<&str>,
        code_challenge: &str,
    ) -> Result<String, zbus::fdo::Error> {
        let mut url = Url::parse("https://oauth.yandex.ru/authorize")
            .map_err(|err| zbus::fdo::Error::Failed(format!("oauth URL build failed: {err}")))?;
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("response_type", "code");
            query.append_pair("client_id", client_id);
            query.append_pair("code_challenge", code_challenge);
            query.append_pair("code_challenge_method", "S256");
            if let Some(redirect_uri) = redirect_uri {
                query.append_pair("redirect_uri", redirect_uri);
            }
        }
        Ok(url.to_string())
    }

    async fn start_auth_session(
        &self,
        oauth_client: OAuthClient,
        client_id: &str,
    ) -> zbus::fdo::Result<String> {
        let redirect_uri = Self::oauth_redirect_uri_from_env();
        // PKCE ties the code to this session. The `state` parameter would not
        // help: the user copies only the code from the browser.
        let code_verifier = URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>());
        let authorize_url = Self::manual_authorize_url(
            client_id,
            redirect_uri.as_deref(),
            &code_challenge(&code_verifier),
        )?;
        {
            let mut auth_session = self.auth_session.write().await;
            *auth_session = Some(AuthSession {
                oauth_client,
                authorize_url: authorize_url.clone(),
                redirect_uri,
                code_verifier,
            });
        }
        self.set_auth_override("pending", "waiting for verification code")
            .await;
        Ok(authorize_url)
    }

    fn detect_integration_status() -> (String, String) {
        let status = IntegrationStatus::detect();
        let missing = status.missing();
        let message = if missing.is_empty() {
            "all integration components are present".to_string()
        } else {
            format!("missing components: {}", missing.join(", "))
        };
        (status.summary_state().to_string(), message)
    }
}

impl Default for ControlDbusService {
    fn default() -> Self {
        Self {
            settings: ReportedSettings::default(),
            backend: None,
            folder: Arc::default(),
            daemon_status: Self::daemon_status_handle(),
            auth_override: RwLock::new(None),
            auth_session: RwLock::new(None),
            integration_override: RwLock::new(None),
            quit: None,
        }
    }
}

fn code_challenge(code_verifier: &str) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(code_verifier))
}

#[interface(name = "me.spaceinbox.yadisk.Sync1")]
impl SyncDbusService {
    async fn download(&self, path: &str) -> zbus::fdo::Result<()> {
        let [slash, disk] = Self::path_candidates(path).map_err(map_to_fdo)?;
        eprintln!("[yadiskd] dbus Download path={path}");
        if let Some(engine) = &self.backend {
            for candidate in [&slash, &disk] {
                match engine.keep_offline(candidate).await {
                    Ok(_) => {
                        eprintln!("[yadiskd] dbus Download queued path={candidate}");
                        return Ok(());
                    }
                    Err(EngineError::MissingItem(_)) => continue,
                    Err(err) => return Err(map_engine_error(err)),
                }
            }
            return Err(map_to_fdo(DbusServiceError::NotFound));
        }
        self.states.write().await.insert(slash, PathState::Syncing);
        Ok(())
    }

    async fn pin(&self, path: &str, pin: bool) -> zbus::fdo::Result<()> {
        let [slash, disk] = Self::path_candidates(path).map_err(map_to_fdo)?;
        eprintln!("[yadiskd] dbus Pin path={path} pin={pin}");
        if let Some(engine) = &self.backend {
            for candidate in [&slash, &disk] {
                match engine.pin_path(candidate, pin).await {
                    Ok(_) => {
                        eprintln!("[yadiskd] dbus Pin updated path={candidate} pin={pin}");
                        return Ok(());
                    }
                    Err(EngineError::MissingItem(_)) => continue,
                    Err(err) => return Err(map_engine_error(err)),
                }
            }
            return Err(map_to_fdo(DbusServiceError::NotFound));
        }
        self.pinned.write().await.insert(slash, pin);
        Ok(())
    }

    async fn evict(&self, path: &str) -> zbus::fdo::Result<()> {
        let [slash, disk] = Self::path_candidates(path).map_err(map_to_fdo)?;
        eprintln!("[yadiskd] dbus Evict path={path}");
        if let Some(engine) = &self.backend {
            for candidate in [&slash, &disk] {
                match engine.evict_path(candidate).await {
                    Ok(_) => {
                        eprintln!("[yadiskd] dbus Evict done path={candidate}");
                        return Ok(());
                    }
                    Err(EngineError::MissingItem(_)) => continue,
                    Err(err) => return Err(map_engine_error(err)),
                }
            }
            return Err(map_to_fdo(DbusServiceError::NotFound));
        }
        self.states
            .write()
            .await
            .insert(slash, PathState::CloudOnly);
        Ok(())
    }

    async fn retry(&self, path: &str) -> zbus::fdo::Result<()> {
        let [slash, disk] = Self::path_candidates(path).map_err(map_to_fdo)?;
        eprintln!("[yadiskd] dbus Retry path={path}");
        if let Some(engine) = &self.backend {
            for candidate in [&slash, &disk] {
                match engine.retry_path(candidate).await {
                    Ok(_) => {
                        eprintln!("[yadiskd] dbus Retry queued path={candidate}");
                        return Ok(());
                    }
                    Err(EngineError::MissingItem(_)) => continue,
                    Err(err) => return Err(map_engine_error(err)),
                }
            }
            return Err(map_to_fdo(DbusServiceError::NotFound));
        }
        self.states.write().await.insert(slash, PathState::Syncing);
        Ok(())
    }

    async fn get_state(&self, path: &str) -> zbus::fdo::Result<String> {
        let [slash, disk] = Self::path_candidates(path).map_err(map_to_fdo)?;
        if let Some(engine) = &self.backend {
            for candidate in [&slash, &disk] {
                if let Some(state) = engine
                    .state_for_path(candidate)
                    .await
                    .map_err(map_engine_error)?
                {
                    return Ok(Self::from_path_display_state(state).as_str().to_string());
                }
            }
            return Err(map_to_fdo(DbusServiceError::NotFound));
        }
        let states = self.states.read().await;
        let state = states
            .get(slash.as_str())
            .ok_or(DbusServiceError::NotFound)
            .map_err(map_to_fdo)?;
        Ok(state.as_str().to_string())
    }

    async fn list_conflicts(&self) -> zbus::fdo::Result<Vec<(u64, String, String)>> {
        if let Some(engine) = &self.backend {
            let conflicts = engine.list_conflicts().await.map_err(map_engine_error)?;
            return Ok(conflicts
                .into_iter()
                .map(|c| (u64::try_from(c.id).unwrap_or(0), c.path, c.renamed_local))
                .collect());
        }
        let conflicts = self.conflicts.read().await;
        Ok(conflicts
            .iter()
            .map(|c| (c.id, c.path.clone(), c.renamed_local.clone()))
            .collect())
    }

    async fn get_sync_root(&self) -> String {
        self.folder.sync_root.to_string_lossy().into_owned()
    }

    /// Sync folder, cache folder and remote root, for the FUSE mount.
    async fn get_storage(&self) -> (String, String, String) {
        (
            self.folder.sync_root.to_string_lossy().into_owned(),
            self.folder.cache_root.to_string_lossy().into_owned(),
            self.folder.remote_root.clone(),
        )
    }

    /// Whether the folder is meant to be a FUSE mount.
    async fn uses_mount(&self) -> bool {
        self.folder.uses_mount
    }

    /// Downloads a file that is being opened. It may be removed again later.
    async fn fetch(&self, path: &str) -> zbus::fdo::Result<()> {
        self.engine()?
            .enqueue_download(Self::index_path(path)?)
            .await
            .map(drop)
            .map_err(log_mount_error)
    }

    /// Hands the sync folder over to a FUSE mount.
    async fn prepare_mount(&self) -> zbus::fdo::Result<()> {
        self.folder
            .prepare_for_mount(self.engine()?)
            .await
            .map_err(|err| zbus::fdo::Error::Failed(format!("{err:#}")))
    }

    async fn commit_file(&self, path: &str, staged: &str, base: &str) -> zbus::fdo::Result<()> {
        let staged = Path::new(staged);
        let staging = self.folder.cache_root.join(FUSE_STAGING_DIR);
        if staged.parent() != Some(staging.as_path()) || !staged.is_file() {
            return Err(map_to_fdo(DbusServiceError::InvalidPath));
        }
        let _access = self.folder.use_files().await;
        self.engine()?
            .commit_file(
                Self::index_path(path)?,
                staged,
                Some(base).filter(|base| !base.is_empty()),
            )
            .await
            .map_err(log_mount_error)
    }

    async fn make_directory(&self, path: &str) -> zbus::fdo::Result<()> {
        let _access = self.folder.use_files().await;
        self.engine()?
            .make_directory(Self::index_path(path)?)
            .await
            .map_err(log_mount_error)
    }

    async fn remove_path(&self, path: &str) -> zbus::fdo::Result<()> {
        let _access = self.folder.use_files().await;
        self.engine()?
            .remove_path(Self::index_path(path)?)
            .await
            .map_err(log_mount_error)
    }

    async fn rename_path(&self, from: &str, to: &str) -> zbus::fdo::Result<()> {
        let _access = self.folder.use_files().await;
        self.engine()?
            .rename_path(Self::index_path(from)?, Self::index_path(to)?)
            .await
            .map_err(log_mount_error)
    }

    async fn get_full_state(&self) -> zbus::fdo::Result<FullStateSnapshot> {
        self.full_state_snapshot().await
    }

    #[zbus(signal)]
    pub async fn state_changed(
        ctxt: &SignalEmitter<'_>,
        path: &str,
        state: &str,
    ) -> zbus::Result<()>;

    #[zbus(signal)]
    pub async fn conflict_added(
        ctxt: &SignalEmitter<'_>,
        id: u64,
        path: &str,
        renamed_local: &str,
    ) -> zbus::Result<()>;
}

#[interface(name = "me.spaceinbox.yadisk.Control1")]
impl ControlDbusService {
    async fn get_daemon_status(&self) -> zbus::fdo::Result<(String, String)> {
        Ok(self.daemon_status_tuple().await)
    }

    async fn get_auth_state(&self) -> zbus::fdo::Result<(String, String)> {
        if let Some(override_state) = self.auth_override.read().await.as_ref() {
            return Ok(override_state.clone());
        }
        let status = self
            .backend
            .as_ref()
            .map_or(AuthStatus::SignedOut, |engine| engine.auth_status());
        Ok(Self::auth_status_tuple(status))
    }

    async fn get_integration_status(&self) -> zbus::fdo::Result<(String, String)> {
        if let Some(override_state) = self.integration_override.read().await.as_ref() {
            return Ok(override_state.clone());
        }
        Ok(Self::detect_integration_status())
    }

    async fn start_auth(&self) -> zbus::fdo::Result<String> {
        let (oauth_client, client_id) = Self::oauth_client_from_env()?;
        self.start_auth_session(oauth_client, &client_id).await
    }

    async fn submit_auth_code(&self, code: &str) -> zbus::fdo::Result<()> {
        let code = code.trim();
        if code.is_empty() {
            return Err(zbus::fdo::Error::Failed(
                "verification code must not be empty".to_string(),
            ));
        }
        let auth_session = self.auth_session.read().await.clone().ok_or_else(|| {
            zbus::fdo::Error::Failed(
                "auth session is not started; call StartAuth first".to_string(),
            )
        })?;
        // The code works only once, so any failure ends the sign-in.
        let token = match auth_session
            .oauth_client
            .exchange_code(
                code,
                auth_session.redirect_uri.as_deref(),
                Some(&auth_session.code_verifier),
            )
            .await
        {
            Ok(token) => token,
            Err(err) => {
                self.finish_auth_session("error", &err.to_string()).await;
                return Err(zbus::fdo::Error::Failed(format!(
                    "authorization failed: {err}"
                )));
            }
        };

        let is_current = |session: &Option<AuthSession>| {
            session
                .as_ref()
                .is_some_and(|session| session.code_verifier == auth_session.code_verifier)
        };
        if !is_current(&*self.auth_session.read().await) {
            return Err(zbus::fdo::Error::Failed(
                "the sign-in was cancelled".to_string(),
            ));
        }

        let state = OAuthState::from_oauth_token(&token);
        let saved = match (TokenStorage::new().await, &self.backend) {
            (Ok(storage), Some(engine)) => engine
                .sign_in(state, Arc::new(storage))
                .await
                .map_err(|err| err.to_string()),
            (Ok(storage), None) => storage
                .save_oauth_state(&state)
                .map_err(|err| err.to_string()),
            (Err(err), _) => Err(err.to_string()),
        };
        match saved {
            Ok(()) => {
                self.finish_auth_session("authorized", "token saved").await;
                Ok(())
            }
            Err(err) => {
                self.finish_auth_session("error", "token was not saved")
                    .await;
                Err(zbus::fdo::Error::Failed(format!(
                    "failed to save token: {err}"
                )))
            }
        }
    }

    /// Sync folder, cache folder, remote root, seconds between listings of the
    /// cloud, milliseconds between passes of a worker, whether local changes are
    /// watched.
    async fn get_settings(&self) -> (String, String, String, u64, u64, bool) {
        (
            self.folder.sync_root.to_string_lossy().into_owned(),
            self.folder.cache_root.to_string_lossy().into_owned(),
            self.folder.remote_root.clone(),
            self.settings.cloud_poll_secs,
            self.settings.worker_loop_ms,
            self.settings.local_watcher_enabled,
        )
    }

    /// The number of files that could not be synchronized, and for the first of
    /// them the path, the error and when it is tried again (0: not by itself).
    async fn list_problems(&self) -> zbus::fdo::Result<(u64, Vec<(String, String, i64)>)> {
        let Some(engine) = &self.backend else {
            return Ok((0, Vec::new()));
        };
        let problems = engine.list_problems().await.map_err(map_engine_error)?;
        let count = problems.len() as u64;
        let first = problems
            .into_iter()
            .take(MAX_REPORTED_PROBLEMS)
            .map(|(path, error, retry_at)| (path, error.unwrap_or_default(), retry_at.unwrap_or(0)))
            .collect();
        Ok((count, first))
    }

    /// Tries all files from `ListProblems` again.
    async fn retry_problems(&self) -> zbus::fdo::Result<()> {
        if let Some(engine) = &self.backend {
            for (path, _, _) in engine.list_problems().await.map_err(map_engine_error)? {
                match engine.retry_path(&path).await {
                    Ok(()) | Err(EngineError::MissingItem(_)) => {}
                    Err(err) => return Err(map_engine_error(err)),
                }
            }
        }
        Ok(())
    }

    /// Stops the daemon. A systemd unit is not started again after this.
    async fn quit(&self) -> zbus::fdo::Result<()> {
        self.quit
            .as_ref()
            .and_then(|quit| quit.send(()).ok())
            .ok_or_else(|| zbus::fdo::Error::Failed("the daemon cannot be stopped".into()))
    }

    async fn cancel_auth(&self) -> zbus::fdo::Result<()> {
        self.finish_auth_session("cancelled", "auth request cancelled")
            .await;
        Ok(())
    }

    async fn logout(&self) -> zbus::fdo::Result<()> {
        // First of all stop using the token, even if the saved copy stays.
        if let Some(engine) = &self.backend {
            engine.sign_out().await;
        }
        self.finish_auth_session("unauthorized", "token removed")
            .await;
        let storage = TokenStorage::new()
            .await
            .map_err(|err| zbus::fdo::Error::Failed(format!("token storage error: {err}")))?;
        storage
            .delete_token()
            .map_err(|err| zbus::fdo::Error::Failed(format!("logout failed: {err}")))
    }

    /// Starts over with the account the user is signed in to and returns the
    /// folder where the files of the previous one are kept.
    async fn use_current_account(&self) -> zbus::fdo::Result<String> {
        let engine = self
            .backend
            .as_ref()
            .ok_or_else(|| zbus::fdo::Error::Failed("sync engine is not available".into()))?;
        self.folder
            .switch_account(engine)
            .await
            .map(|kept| kept.to_string_lossy().into_owned())
            .map_err(|err| zbus::fdo::Error::Failed(format!("{err:#}")))
    }

    async fn get_auth_start_url(&self) -> zbus::fdo::Result<String> {
        if let Some(session) = self.auth_session.read().await.as_ref() {
            return Ok(session.authorize_url.clone());
        }
        Err(zbus::fdo::Error::Failed(
            "auth session is not started".to_string(),
        ))
    }

    async fn run_integration_check(&self) -> zbus::fdo::Result<(String, String)> {
        let status = Self::detect_integration_status();
        {
            let mut integration_override = self.integration_override.write().await;
            *integration_override = Some(status.clone());
        }
        Ok(status)
    }

    #[zbus(signal)]
    pub async fn daemon_status_changed(
        ctxt: &SignalEmitter<'_>,
        state: &str,
        message: &str,
    ) -> zbus::Result<()>;

    #[zbus(signal)]
    pub async fn auth_state_changed(
        ctxt: &SignalEmitter<'_>,
        state: &str,
        message: &str,
    ) -> zbus::Result<()>;

    #[zbus(signal)]
    pub async fn integration_status_changed(
        ctxt: &SignalEmitter<'_>,
        state: &str,
        details: &str,
    ) -> zbus::Result<()>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_errors_to_stable_dbus_names() {
        assert_eq!(
            dbus_error_name(&DbusServiceError::NotFound),
            DBUS_ERROR_NOT_FOUND
        );
        assert_eq!(dbus_error_name(&DbusServiceError::Busy), DBUS_ERROR_BUSY);
        assert_eq!(
            dbus_error_name(&DbusServiceError::InvalidPath),
            DBUS_ERROR_INVALID_PATH
        );
        assert_eq!(
            dbus_error_name(&DbusServiceError::Failed),
            DBUS_ERROR_FAILED
        );
    }

    #[tokio::test]
    async fn download_sets_syncing_state() {
        let service = SyncDbusService::default();
        service.download("/Docs/A.txt").await.unwrap();
        let state = service.get_state("/Docs/A.txt").await.unwrap();
        assert_eq!(state, "syncing");
    }

    #[tokio::test]
    async fn invalid_path_returns_error() {
        let service = SyncDbusService::default();
        let err = service
            .download("bad")
            .await
            .expect_err("expected invalid path error");
        match err {
            zbus::fdo::Error::Failed(msg) => {
                assert!(msg.contains(DBUS_ERROR_INVALID_PATH));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[tokio::test]
    async fn accepts_disk_prefixed_paths() {
        let service = SyncDbusService::default();
        service.download("disk:/Docs/A.txt").await.unwrap();
        let state = service.get_state("disk:/Docs/A.txt").await.unwrap();
        assert_eq!(state, "syncing");
    }

    #[tokio::test]
    async fn get_state_supports_partial_value() {
        let service = SyncDbusService::default();
        service
            .states
            .write()
            .await
            .insert("/Docs".to_string(), PathState::Partial);
        let state = service.get_state("/Docs").await.unwrap();
        assert_eq!(state, "partial");
    }

    #[tokio::test]
    async fn get_full_state_returns_sorted_states_and_conflicts() {
        let service = SyncDbusService::default();
        {
            let mut states = service.states.write().await;
            states.insert("/Docs/B.txt".to_string(), PathState::Cached);
            states.insert("/Docs/A.txt".to_string(), PathState::Partial);
        }
        {
            let mut conflicts = service.conflicts.write().await;
            conflicts.push(ConflictInfo {
                id: 2,
                path: "/Docs/B.txt".to_string(),
                renamed_local: "/Docs/B (conflict).txt".to_string(),
            });
            conflicts.push(ConflictInfo {
                id: 1,
                path: "/Docs/A.txt".to_string(),
                renamed_local: "/Docs/A (conflict).txt".to_string(),
            });
        }

        let (states, conflicts) = service.get_full_state().await.unwrap();
        assert_eq!(
            states,
            vec![
                ("/Docs/A.txt".to_string(), "partial".to_string()),
                ("/Docs/B.txt".to_string(), "cached".to_string()),
            ]
        );
        assert_eq!(
            conflicts,
            vec![
                (
                    1,
                    "/Docs/A.txt".to_string(),
                    "/Docs/A (conflict).txt".to_string(),
                ),
                (
                    2,
                    "/Docs/B.txt".to_string(),
                    "/Docs/B (conflict).txt".to_string(),
                ),
            ]
        );
    }

    #[tokio::test]
    async fn control_service_defaults_to_running_idle() {
        let service = ControlDbusService::default();
        let (state, message) = service.get_daemon_status().await.unwrap();
        assert_eq!(state, "running");
        assert_eq!(message, "idle");
    }

    #[tokio::test]
    async fn control_service_supports_integration_check_override() {
        let service = ControlDbusService::default();
        let (state, message) = service.run_integration_check().await.unwrap();
        assert!(matches!(state.as_str(), "ok" | "needs_setup"));
        assert!(!message.is_empty());
    }

    #[test]
    fn code_challenge_matches_the_rfc_7636_example() {
        assert_eq!(
            code_challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"),
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
        );
    }

    #[test]
    fn manual_auth_url_contains_client_id() {
        let url = ControlDbusService::manual_authorize_url(
            "client-1",
            Some("http://localhost/callback"),
            "c",
        )
        .unwrap();
        assert!(url.contains("oauth.yandex.ru/authorize"));
        assert!(url.contains("client_id=client-1"));
        assert!(url.contains("response_type=code"));
        assert!(url.contains("redirect_uri="));
    }

    #[test]
    fn manual_auth_url_without_redirect_omits_redirect_param() {
        let url = ControlDbusService::manual_authorize_url("client-1", None, "c").unwrap();
        assert!(url.contains("oauth.yandex.ru/authorize"));
        assert!(url.contains("client_id=client-1"));
        assert!(!url.contains("redirect_uri="));
    }

    #[tokio::test]
    async fn start_auth_returns_url_and_sets_pending_state() {
        let service = ControlDbusService::default();
        let oauth_client = OAuthClient::new("test-client-id", "test-client-secret").unwrap();
        let url = service
            .start_auth_session(oauth_client, "test-client-id")
            .await
            .unwrap();
        assert!(url.contains("oauth.yandex.ru/authorize"));
        assert!(url.contains("client_id=test-client-id"));
        assert!(url.contains("code_challenge_method=S256"));
        let (state, message) = service.get_auth_state().await.unwrap();
        assert_eq!(state, "pending");
        assert!(message.contains("verification code"));
        let session_url = service.get_auth_start_url().await.unwrap();
        assert_eq!(session_url, url);
    }

    #[tokio::test]
    async fn submit_auth_code_without_started_session_returns_error() {
        let service = ControlDbusService::default();
        let err = service
            .submit_auth_code("abc")
            .await
            .expect_err("expected missing session error");
        match err {
            zbus::fdo::Error::Failed(msg) => {
                assert!(msg.contains("StartAuth"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[tokio::test]
    async fn cancel_auth_clears_started_session() {
        let service = ControlDbusService::default();
        let oauth_client = OAuthClient::new("test-client-id", "test-client-secret").unwrap();
        let _ = service
            .start_auth_session(oauth_client, "test-client-id")
            .await
            .unwrap();
        service.cancel_auth().await.unwrap();
        let err = service
            .get_auth_start_url()
            .await
            .expect_err("expected cleared auth session");
        match err {
            zbus::fdo::Error::Failed(msg) => assert!(msg.contains("not started")),
            other => panic!("unexpected error: {other:?}"),
        }
        let (state, message) = service.get_auth_state().await.unwrap();
        assert_eq!(state, "cancelled");
        assert!(message.contains("cancelled"));
    }
}
