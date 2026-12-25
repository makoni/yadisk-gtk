#![allow(dead_code)]

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use md5::Context;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tokio::io::AsyncReadExt;
use tokio::sync::{Mutex as AsyncMutex, MutexGuard as AsyncMutexGuard};
use tokio_util::sync::CancellationToken;
use yadisk_core::{DiskInfo, OperationStatus, Resource, ResourceType, YadiskClient};

use crate::storage::{OAuthState, TokenStore};
use crate::token_provider::{TokenProvider, TokenProviderError};

use super::backoff::Backoff;
use super::conflict::{self, ConflictDecision, FileMetadata, conflict_path};
use super::index::{
    ConflictRecord, FileState, IndexError, IndexStore, ItemInput, ItemRecord, ItemType, LocalFile,
    StateMeta, StateRecord, TreeEntry, relocated_path,
};
use super::local_watcher::LocalEvent;
use super::paths::{PARTIAL_COPY_PREFIX, PathError, cache_path_for};
use super::queue::{Operation, OperationKind};
use super::transfer::{TransferClient, TransferError};

#[derive(Debug, Error)]
pub enum EngineError {
    #[error("index error: {0}")]
    Index(#[from] IndexError),
    #[error("api error: {0}")]
    Api(#[from] yadisk_core::YadiskError),
    #[error("transfer error: {0}")]
    Transfer(#[from] TransferError),
    #[error("path error: {0}")]
    Path(#[from] PathError),
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("time parse error: {0}")]
    Time(#[from] time::error::Parse),
    #[error("item not found for path: {0}")]
    MissingItem(String),
    #[error("operation failed")]
    OperationFailed,
    #[error("interrupted by a change of the same files")]
    Interrupted,
    #[error("upload size {size} exceeds server limit {max_size}")]
    UploadTooLarge { size: u64, max_size: u64 },
    #[error("upload size {size} exceeds available cloud space {available}")]
    InsufficientCloudSpace { size: u64, available: u64 },
    #[error("unsupported local entry for sync: {path}")]
    UnsupportedLocalEntry { path: String },
    #[error("{path} has changes that are not uploaded yet")]
    UnsyncedChanges { path: String },
    #[error("the name is already taken in the cloud: {0}")]
    NameTaken(String),
    #[error("signed in to another account")]
    OtherAccount,
    #[error("the server did not tell the account")]
    UnknownAccount,
    #[error("token provider error: {0}")]
    TokenProvider(Box<TokenProviderError>),
}

impl From<TokenProviderError> for EngineError {
    fn from(err: TokenProviderError) -> Self {
        Self::TokenProvider(Box::new(err))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthStatus {
    SignedIn,
    SignedOut,
    /// The server refused the saved token and it could not be refreshed.
    Rejected,
    /// There may be a saved token, but it cannot be read.
    StorageUnavailable,
    /// The index and the files belong to a different account.
    OtherAccount,
}

tokio::task_local! {
    /// Stops the current operation while it waits for the network, but never in
    /// the middle of a change to the index or the cache.
    static INTERRUPT: CancellationToken;
}

fn current_interrupt() -> CancellationToken {
    INTERRUPT.try_with(Clone::clone).unwrap_or_default()
}

pub struct SyncEngine {
    client: YadiskClient,
    token_provider: Option<Arc<AsyncMutex<TokenProvider>>>,
    auth_status: Mutex<AuthStatus>,
    account: Mutex<AccountCheck>,
    /// Held while the token is replaced or its account is checked.
    sign_in_lock: AsyncMutex<()>,
    index: IndexStore,
    transfer: TransferClient,
    cache_root: PathBuf,
    backoff: Backoff,
    active_transfers: Arc<Mutex<HashMap<String, CancellationToken>>>,
    disk_info_cache: Arc<Mutex<DiskInfoCache>>,
    /// Held while paths change in the index, so that starting an operation or
    /// applying a remote listing never sees a half-finished rename.
    structure_lock: AsyncMutex<()>,
    /// Operations being executed.
    running_ops: Mutex<Vec<RunningOp>>,
    next_running_id: AtomicU64,
    /// How many callers of `quiesce_paths` are waiting.
    quiescing: AtomicU64,
    /// When operations on a path ended. A remote listing requested earlier may
    /// describe the path as it was before.
    finished_ops: Mutex<HashMap<String, Instant>>,
    /// Grows whenever a rename changes the index or reaches the server. A remote
    /// listing fetched under an older value describes the old paths.
    structure_epoch: AtomicU64,
    /// Whether content that is not kept offline may be removed again.
    evicts_cache: AtomicBool,
}

struct RunningOp {
    id: u64,
    is_move: bool,
    paths: Vec<String>,
    interrupt: CancellationToken,
}

/// Keeps new operations from starting while somebody waits for running ones.
struct Quiescing<'a>(&'a AtomicU64);

impl Drop for Quiescing<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Removes a running operation even when its worker task is aborted.
struct RunningOpGuard<'a> {
    engine: &'a SyncEngine,
    id: u64,
}

impl Drop for RunningOpGuard<'_> {
    fn drop(&mut self) {
        let mut running = self
            .engine
            .running_ops
            .lock()
            .expect("running ops mutex poisoned");
        let mut finished = self
            .engine
            .finished_ops
            .lock()
            .expect("finished ops mutex poisoned");
        for op in running.extract_if(.., |op| op.id == self.id) {
            for path in op.paths {
                finished.insert(path, Instant::now());
            }
        }
    }
}

/// Attempts for failures that time alone is unlikely to fix. Network and server
/// failures are retried without a limit.
const MAX_RETRY_ATTEMPTS: u32 = 5;
const MAX_RETRY_DELAY_SECS: u64 = 300;
/// The API returns 20 entries by default.
const LISTING_PAGE_SIZE: u32 = 1000;
/// How long the server may take to move or delete a large folder.
const OPERATION_TIMEOUT: Duration = Duration::from_secs(600);
const UPLOAD_LIMIT_CACHE_TTL: Duration = Duration::from_secs(300);
type DiskInfoCache = Option<(DiskInfo, Instant)>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CloudSpaceStatus {
    pub available: u64,
    pub low: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathDisplayState {
    CloudOnly,
    Cached,
    Syncing,
    Error,
    /// Aggregated view for a path that has both cached and cloud-only
    /// descendants. This is not persisted as a `FileState`.
    Partial,
    /// Downloaded because it was opened. The cache may remove it at any time.
    Temporary,
}

impl PathDisplayState {
    fn from_file_state(state: FileState) -> Self {
        match state {
            FileState::CloudOnly => Self::CloudOnly,
            FileState::Cached => Self::Cached,
            FileState::Syncing => Self::Syncing,
            FileState::Error => Self::Error,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SyncDelta {
    /// Everything found in the cloud.
    pub indexed: usize,
    /// New items and those with other metadata than before.
    pub changed: usize,
    pub deleted: usize,
    pub enqueued_downloads: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MovePayload {
    from: String,
    path: String,
    #[serde(default)]
    overwrite: bool,
    #[serde(default = "default_move_action")]
    action: String,
    /// The index already uses the new paths; only the server has to follow.
    #[serde(default)]
    index_relocated: bool,
}

struct LocalFileVersion {
    hash: String,
    modified: i64,
    size: u64,
    meta: FileMetadata,
}

/// A file or folder that has another path in the cloud than here.
struct RemoteMove {
    from: ItemRecord,
    state: Option<StateRecord>,
    /// Where its cached content is now.
    content: PathBuf,
}

fn describes_same_item(known: &ItemRecord, found: &ItemInput) -> bool {
    known.path == found.path
        && known.parent_path == found.parent_path
        && known.name == found.name
        && known.item_type == found.item_type
        && known.size == found.size
        && known.modified == found.modified
        && known.hash == found.hash
        && known.resource_id == found.resource_id
}

fn move_payload(op: &Operation) -> Option<MovePayload> {
    if op.kind != OperationKind::Move {
        return None;
    }
    serde_json::from_str(op.payload.as_deref()?).ok()
}

fn has_api_status(err: &EngineError, expected: reqwest::StatusCode) -> bool {
    matches!(
        err,
        EngineError::Api(yadisk_core::YadiskError::Api { status, .. }) if *status == expected
    )
}

fn is_not_found(err: &EngineError) -> bool {
    has_api_status(err, reqwest::StatusCode::NOT_FOUND)
}

fn default_move_action() -> String {
    "move".to_string()
}

impl SyncEngine {
    pub fn new(client: YadiskClient, index: IndexStore, cache_root: PathBuf) -> Self {
        Self {
            client,
            token_provider: None,
            auth_status: Mutex::new(AuthStatus::SignedIn),
            account: Mutex::new(AccountCheck::Unknown),
            sign_in_lock: AsyncMutex::new(()),
            index,
            transfer: TransferClient::new(),
            cache_root,
            backoff: Backoff::new(
                std::time::Duration::from_millis(250),
                std::time::Duration::from_secs(10),
                true,
            ),
            active_transfers: Arc::new(Mutex::new(HashMap::new())),
            disk_info_cache: Arc::new(Mutex::new(None)),
            structure_lock: AsyncMutex::new(()),
            running_ops: Mutex::new(Vec::new()),
            next_running_id: AtomicU64::new(0),
            quiescing: AtomicU64::new(0),
            finished_ops: Mutex::new(HashMap::new()),
            structure_epoch: AtomicU64::new(0),
            evicts_cache: AtomicBool::new(false),
        }
    }

    pub fn with_transfer(mut self, transfer: TransferClient) -> Self {
        self.transfer = transfer;
        self
    }

    pub fn with_token_provider(mut self, token_provider: Arc<AsyncMutex<TokenProvider>>) -> Self {
        self.token_provider = Some(token_provider);
        self
    }

    pub fn with_auth_status(self, status: AuthStatus) -> Self {
        self.set_auth_status(status);
        self
    }

    pub fn auth_status(&self) -> AuthStatus {
        let status = *self.auth_status.lock().expect("auth status mutex poisoned");
        if status == AuthStatus::SignedIn
            && matches!(self.account_check(), AccountCheck::Other { .. })
        {
            return AuthStatus::OtherAccount;
        }
        status
    }

    fn set_auth_status(&self, status: AuthStatus) {
        *self.auth_status.lock().expect("auth status mutex poisoned") = status;
    }

    /// Whether there is a token to work with. A refused one is still tried, in
    /// case the server was wrong. With the token of another account only local
    /// work goes on.
    pub fn has_token(&self) -> bool {
        matches!(
            self.auth_status(),
            AuthStatus::SignedIn | AuthStatus::Rejected | AuthStatus::OtherAccount
        )
    }

    fn note_token_result(&self, accepted: bool) {
        let mut status = self.auth_status.lock().expect("auth status mutex poisoned");
        match (*status, accepted) {
            (AuthStatus::SignedIn, false) => {
                eprintln!("[yadiskd] the server rejected the token, sign in again");
                *status = AuthStatus::Rejected;
            }
            (AuthStatus::Rejected, true) => *status = AuthStatus::SignedIn,
            _ => {}
        }
    }

    /// Saves a new token and continues the work with it.
    pub async fn sign_in(
        &self,
        state: OAuthState,
        store: Arc<dyn TokenStore>,
    ) -> Result<(), EngineError> {
        if let Some(provider) = &self.token_provider {
            let _signing_in = self.sign_in_lock.lock().await;
            // First of all: a request that gets the new token checks this after.
            self.set_account_check(AccountCheck::Unknown);
            let mut provider = provider.lock().await;
            provider.sign_in(state, store).await?;
            self.set_auth_status(AuthStatus::SignedIn);
        }
        self.resume_after_sign_in().await;
        Ok(())
    }

    /// Uses a saved token that could not be read before, or notes that there is
    /// none. Does nothing if the user signed in or out in the meantime.
    pub async fn restore_sign_in(&self, saved: Option<(OAuthState, Arc<dyn TokenStore>)>) {
        let Some(provider) = &self.token_provider else {
            return;
        };
        {
            let mut provider = provider.lock().await;
            if self.auth_status() != AuthStatus::StorageUnavailable {
                return;
            }
            let Some((state, store)) = saved else {
                self.set_auth_status(AuthStatus::SignedOut);
                return;
            };
            provider.restore(state, Some(store));
            self.set_auth_status(AuthStatus::SignedIn);
        }
        self.resume_after_sign_in().await;
    }

    async fn resume_after_sign_in(&self) {
        self.refresh_disk_info_cache();
        // Repeated before every listing if it fails now.
        if let Err(err) = self.ensure_account().await {
            eprintln!("[yadiskd] account is not confirmed: {err}");
        }
        for result in [
            self.requeue_orphaned_work().await,
            self.retry_delayed_now().await,
        ] {
            if let Err(err) = result {
                eprintln!("[yadiskd] failed to resume work after sign-in: {err}");
            }
        }
    }

    /// Stops the work and forgets the token. The saved copy is not touched.
    pub async fn sign_out(&self) {
        self.set_auth_status(AuthStatus::SignedOut);
        self.cancel_all_transfers();
        if let Some(provider) = &self.token_provider {
            let mut provider = provider.lock().await;
            provider.sign_out();
            self.set_auth_status(AuthStatus::SignedOut);
        }
        self.refresh_disk_info_cache();
    }

    pub fn cancel_transfer(&self, path: &str) {
        let mut map = self
            .active_transfers
            .lock()
            .expect("transfer mutex poisoned");
        for key in path_variants(path) {
            if let Some(token) = map.remove(&key) {
                token.cancel();
            }
        }
    }

    pub fn cancel_all_transfers(&self) {
        let mut map = self
            .active_transfers
            .lock()
            .expect("transfer mutex poisoned");
        for (_, token) in map.drain() {
            token.cancel();
        }
    }

    pub async fn has_active_or_queued_work(&self) -> Result<bool, EngineError> {
        if !self
            .active_transfers
            .lock()
            .expect("transfer mutex poisoned")
            .is_empty()
        {
            return Ok(true);
        }
        Ok(self.index.has_ready_op().await?)
    }

    fn register_transfer_token(&self, path: &str) -> CancellationToken {
        let token = current_interrupt().child_token();
        let mut map = self
            .active_transfers
            .lock()
            .expect("transfer mutex poisoned");
        for key in path_variants(path) {
            map.insert(key, token.clone());
        }
        token
    }

    fn unregister_transfer_token(&self, path: &str) {
        let mut map = self
            .active_transfers
            .lock()
            .expect("transfer mutex poisoned");
        for key in path_variants(path) {
            map.remove(&key);
        }
    }

    async fn disk_info(&self) -> Option<DiskInfo> {
        let cached_entry = self
            .disk_info_cache
            .lock()
            .expect("disk info mutex poisoned")
            .clone();
        if let Some((cached, fetched_at)) = cached_entry
            && fetched_at.elapsed() < UPLOAD_LIMIT_CACHE_TTL
        {
            return Some(cached);
        }

        match self
            .call_with_fresh_client(|client| async move { client.get_disk_info().await })
            .await
        {
            Ok(info) => {
                self.remember_disk_info(info.clone());
                Some(info)
            }
            Err(_) => self
                .disk_info_cache
                .lock()
                .expect("disk info mutex poisoned")
                .as_ref()
                .map(|(info, _)| info.clone()),
        }
    }

    fn remember_disk_info(&self, info: DiskInfo) {
        *self
            .disk_info_cache
            .lock()
            .expect("disk info mutex poisoned") = Some((info, Instant::now()));
    }

    async fn max_upload_size(&self) -> Option<u64> {
        self.disk_info().await.and_then(|info| info.max_file_size)
    }

    async fn available_cloud_space(&self) -> Option<u64> {
        self.disk_info()
            .await
            .map(|info| info.total_space.saturating_sub(info.used_space))
    }

    pub async fn cloud_space_status(&self) -> Option<CloudSpaceStatus> {
        let info = self.disk_info().await?;
        let available = info.total_space.saturating_sub(info.used_space);
        Some(CloudSpaceStatus {
            available,
            low: is_cloud_space_low(info.total_space, available),
        })
    }

    fn refresh_disk_info_cache(&self) {
        *self
            .disk_info_cache
            .lock()
            .expect("disk info mutex poisoned") = None;
    }

    /// Sends a request on behalf of the account the index belongs to.
    async fn call_with_fresh_client<T, F, Fut>(&self, call: F) -> Result<T, EngineError>
    where
        F: FnMut(YadiskClient) -> Fut,
        Fut: Future<Output = Result<T, yadisk_core::YadiskError>>,
    {
        self.ensure_account().await?;
        self.call(call, true).await
    }

    async fn call_unchecked<T, F, Fut>(&self, call: F) -> Result<T, EngineError>
    where
        F: FnMut(YadiskClient) -> Fut,
        Fut: Future<Output = Result<T, yadisk_core::YadiskError>>,
    {
        self.call(call, false).await
    }

    async fn call<T, F, Fut>(&self, call: F, same_account: bool) -> Result<T, EngineError>
    where
        F: FnMut(YadiskClient) -> Fut,
        Fut: Future<Output = Result<T, yadisk_core::YadiskError>>,
    {
        tokio::select! {
            biased;
            _ = current_interrupt().cancelled_owned() => Err(EngineError::Interrupted),
            result = self.send(call, same_account) => result,
        }
    }

    async fn send<T, F, Fut>(&self, mut call: F, same_account: bool) -> Result<T, EngineError>
    where
        F: FnMut(YadiskClient) -> Fut,
        Fut: Future<Output = Result<T, yadisk_core::YadiskError>>,
    {
        // The user may have signed in again since the account was checked.
        let still_allowed = || {
            if same_account && !self.is_account_confirmed() {
                return Err(EngineError::UnknownAccount);
            }
            Ok(())
        };
        let (client, token) = self.client_for_api(None).await?;
        still_allowed()?;
        // Boxed: requests are large futures, and this one is nested everywhere.
        let mut result = Box::pin(call(client)).await;
        if self.token_provider.is_none() {
            return Ok(result?);
        }
        if is_token_rejected(&result) {
            let (retry_client, _) = self.client_for_api(Some(&token)).await?;
            still_allowed()?;
            result = Box::pin(call(retry_client)).await;
            if is_token_rejected(&result) {
                self.note_token_result(false);
            }
        }
        if result.is_ok() {
            self.note_token_result(true);
        }
        Ok(result?)
    }

    /// Returns a client and its token, which differs from `rejected` if possible.
    async fn client_for_api(
        &self,
        rejected: Option<&str>,
    ) -> Result<(YadiskClient, String), EngineError> {
        let Some(provider) = &self.token_provider else {
            return Ok((self.client.clone(), String::new()));
        };
        let token = {
            // In a task of its own: an interrupted operation must not lose a new
            // refresh token, the previous one is invalid by then.
            let provider = Arc::clone(provider);
            let rejected = rejected.map(str::to_string);
            let token = tokio::spawn(async move {
                let mut provider = provider.lock().await;
                match rejected {
                    Some(used) => provider.replace_rejected(&used).await,
                    None => provider.valid_access_token().await,
                }
            });
            match token.await {
                Ok(token) => token,
                Err(err) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
                Err(_) => return Err(EngineError::OperationFailed),
            }
        };
        if token.as_ref().is_err_and(TokenProviderError::needs_sign_in) {
            self.note_token_result(false);
        }
        let token = token?;
        Ok((self.client.with_token(token.clone()), token))
    }
}

fn is_token_rejected<T>(result: &Result<T, yadisk_core::YadiskError>) -> bool {
    matches!(
        result,
        Err(yadisk_core::YadiskError::Api { status, .. })
            if *status == reqwest::StatusCode::UNAUTHORIZED
    )
}

fn is_cloud_space_low(total_space: u64, available_space: u64) -> bool {
    if total_space == 0 {
        return false;
    }
    available_space <= 512 * 1024 * 1024 || available_space.saturating_mul(20) <= total_space
}

include!("engine_impl_core.rs");
include!("engine_impl_ops.rs");
include!("engine_impl_mount.rs");
include!("engine_impl_account.rs");

fn parse_modified(value: Option<&str>) -> Result<Option<i64>, time::error::Parse> {
    let Some(value) = value else {
        return Ok(None);
    };
    let parsed = OffsetDateTime::parse(value, &Rfc3339)?;
    Ok(Some(parsed.unix_timestamp()))
}

fn parent_path(path: &str) -> Option<String> {
    let trimmed = path.trim_end_matches('/');
    trimmed.rfind('/').map(|idx| {
        if idx == 0 {
            "/".to_string()
        } else {
            trimmed[..idx].to_string()
        }
    })
}

/// All folders above a path, without the root.
fn ancestors(path: &str) -> impl Iterator<Item = String> {
    std::iter::successors(parent_path(path), |path| parent_path(path))
        .take_while(|path| !path.ends_with('/') && path != "disk:")
}

fn state_for_path_variant(states: &HashMap<String, FileState>, path: &str) -> Option<FileState> {
    if let Some(state) = states.get(path) {
        return Some(state.clone());
    }
    if let Some(rest) = path.strip_prefix("disk:/") {
        let slash = format!("/{}", rest.trim_start_matches('/'));
        return states.get(&slash).cloned();
    }
    if let Some(rest) = path.strip_prefix('/') {
        let disk = format!("disk:/{}", rest);
        return states.get(&disk).cloned();
    }
    None
}

fn now_unix() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn paths_overlap(left: &str, right: &str) -> bool {
    let contains = |parent: &str, child: &str| {
        child
            .strip_prefix(parent.trim_end_matches('/'))
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    };
    path_variants(left)
        .iter()
        .any(|left| contains(left, right) || contains(right, left))
}

/// Decides what to do after a failure. Giving up is only right when the server
/// definitely refused, or when the same failure keeps repeating.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailureKind {
    RetryUntilDone,
    RetryLimited,
    Rejected,
}

fn classify_failure(err: &EngineError) -> FailureKind {
    match err {
        EngineError::Api(yadisk_core::YadiskError::Api { status, .. }) => match status.as_u16() {
            507 => FailureKind::Rejected,
            // 423 also means that the service is read-only for a while.
            401 | 408 | 423 | 425 | 429 | 500..=599 => FailureKind::RetryUntilDone,
            409 => FailureKind::RetryLimited,
            _ => FailureKind::Rejected,
        },
        EngineError::Api(yadisk_core::YadiskError::Request(err)) => classify_request_failure(err),
        EngineError::Transfer(TransferError::Request(err)) => {
            match err.status().map(|status| status.as_u16()) {
                Some(413 | 507) => FailureKind::Rejected,
                Some(408 | 425 | 429 | 500..=599) => FailureKind::RetryUntilDone,
                // The one-time link may have expired.
                Some(_) => FailureKind::RetryLimited,
                None => classify_request_failure(err),
            }
        }
        // Signing in again makes these work.
        EngineError::TokenProvider(_) | EngineError::OtherAccount | EngineError::UnknownAccount => {
            FailureKind::RetryUntilDone
        }
        EngineError::Transfer(TransferError::Stalled) | EngineError::Index(_) => {
            FailureKind::RetryUntilDone
        }
        EngineError::Transfer(TransferError::Url(_)) => FailureKind::Rejected,
        EngineError::Transfer(_) | EngineError::Io(_) | EngineError::OperationFailed => {
            FailureKind::RetryLimited
        }
        _ => FailureKind::Rejected,
    }
}

fn classify_request_failure(err: &reqwest::Error) -> FailureKind {
    if err.is_builder() {
        FailureKind::Rejected
    } else if err.is_decode() {
        FailureKind::RetryLimited
    } else {
        FailureKind::RetryUntilDone
    }
}

/// When to try again after `attempt` earlier attempts, or `None` to give up.
fn next_retry_at(err: &EngineError, attempt: u32) -> Option<i64> {
    match classify_failure(err) {
        FailureKind::RetryUntilDone => {}
        FailureKind::RetryLimited if attempt.saturating_add(1) < MAX_RETRY_ATTEMPTS => {}
        _ => return None,
    }
    let requested = match err {
        EngineError::Api(api) => api.retry_after_secs(),
        _ => None,
    };
    let delay = requested.unwrap_or_else(|| (1u64 << attempt.min(16)).min(MAX_RETRY_DELAY_SECS));
    Some(now_unix().saturating_add(delay.max(1) as i64))
}

fn path_variants(path: &str) -> [String; 2] {
    if let Some(rest) = path.strip_prefix("disk:/") {
        let slash = format!("/{}", rest.trim_start_matches('/'));
        return [path.to_string(), slash];
    }
    if let Some(rest) = path.strip_prefix('/') {
        let disk = if rest.is_empty() {
            "disk:/".to_string()
        } else {
            format!("disk:/{}", rest)
        };
        return [path.to_string(), disk];
    }
    [path.to_string(), path.to_string()]
}

#[cfg(test)]
#[path = "engine_tests/mod.rs"]
mod tests;
