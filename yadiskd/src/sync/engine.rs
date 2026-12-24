#![allow(dead_code)]

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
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
use yadisk_core::{ApiErrorClass, DiskInfo, OperationStatus, ResourceType, YadiskClient};

use crate::token_provider::{TokenProvider, TokenProviderError};

use super::backoff::Backoff;
use super::conflict::{self, ConflictDecision, FileMetadata};
use super::index::{
    ConflictRecord, FileState, IndexError, IndexStore, ItemInput, ItemRecord, ItemType, LocalFile,
    StateMeta, TreeEntry,
};
use super::local_watcher::LocalEvent;
use super::paths::{PathError, cache_path_for};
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
    #[error("upload size {size} exceeds server limit {max_size}")]
    UploadTooLarge { size: u64, max_size: u64 },
    #[error("upload size {size} exceeds available cloud space {available}")]
    InsufficientCloudSpace { size: u64, available: u64 },
    #[error("unsupported local entry for sync: {path}")]
    UnsupportedLocalEntry { path: String },
    #[error("{path} has changes that are not uploaded yet")]
    UnsyncedChanges { path: String },
    #[error("token provider error: {0}")]
    TokenProvider(#[from] TokenProviderError),
}

pub struct SyncEngine {
    client: YadiskClient,
    token_provider: Option<Arc<AsyncMutex<TokenProvider>>>,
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
    /// When operations on a path ended. A remote listing requested earlier may
    /// describe the path as it was before.
    finished_ops: Mutex<HashMap<String, Instant>>,
    /// Grows whenever a rename changes the index or reaches the server. A remote
    /// listing fetched under an older value describes the old paths.
    structure_epoch: AtomicU64,
}

struct RunningOp {
    id: u64,
    is_move: bool,
    paths: Vec<String>,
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
    pub indexed: usize,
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
            finished_ops: Mutex::new(HashMap::new()),
            structure_epoch: AtomicU64::new(0),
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
        let token = CancellationToken::new();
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
                *self
                    .disk_info_cache
                    .lock()
                    .expect("disk info mutex poisoned") = Some((info.clone(), Instant::now()));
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

    async fn call_with_fresh_client<T, F, Fut>(&self, mut call: F) -> Result<T, EngineError>
    where
        F: FnMut(YadiskClient) -> Fut,
        Fut: Future<Output = Result<T, yadisk_core::YadiskError>>,
    {
        let client = self.client_for_api(false).await?;
        // Boxed: requests are large futures, and this one is nested everywhere.
        match Box::pin(call(client)).await {
            Ok(value) => Ok(value),
            Err(err)
                if matches!(err.classification(), Some(ApiErrorClass::Auth))
                    && self.token_provider.is_some() =>
            {
                let retry_client = self.client_for_api(true).await?;
                Ok(Box::pin(call(retry_client)).await?)
            }
            Err(err) => Err(err.into()),
        }
    }

    async fn client_for_api(&self, force_refresh: bool) -> Result<YadiskClient, EngineError> {
        let Some(provider) = &self.token_provider else {
            return Ok(self.client.clone());
        };
        let token = {
            let mut provider = provider.lock().await;
            if force_refresh {
                provider.refresh_now().await?
            } else {
                provider.valid_access_token().await?
            }
        };
        Ok(self.client.with_token(token))
    }
}

fn is_cloud_space_low(total_space: u64, available_space: u64) -> bool {
    if total_space == 0 {
        return false;
    }
    available_space <= 512 * 1024 * 1024 || available_space.saturating_mul(20) <= total_space
}

include!("engine_impl_core.rs");
include!("engine_impl_ops.rs");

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
            401 | 408 | 425 | 429 | 500..=599 => FailureKind::RetryUntilDone,
            409 | 423 => FailureKind::RetryLimited,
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
        EngineError::TokenProvider(_) => FailureKind::RetryUntilDone,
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
