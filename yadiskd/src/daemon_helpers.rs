use std::os::unix::fs::MetadataExt;

fn tray_state_from_states(
    states: &HashMap<String, &'static str>,
    has_active_work: bool,
) -> TraySyncState {
    for state in states.values() {
        if *state == "error" {
            return TraySyncState::Error;
        }
    }
    if has_active_work {
        return TraySyncState::Syncing;
    }
    TraySyncState::Normal
}

fn effective_tray_state(
    states: &HashMap<String, &'static str>,
    has_active_work: bool,
    sync_root_available: bool,
    network_available: bool,
    cloud_sync_error: bool,
) -> TraySyncState {
    if !sync_root_available || !network_available || cloud_sync_error {
        return TraySyncState::Error;
    }
    tray_state_from_states(states, has_active_work)
}

fn next_network_availability(result: Result<(), &EngineError>) -> bool {
    match result {
        Ok(()) => true,
        Err(err) => !is_network_unavailable_error(err),
    }
}

fn is_network_unavailable_error(err: &EngineError) -> bool {
    match err {
        EngineError::Api(yadisk_core::YadiskError::Request(req)) => {
            req.is_connect() || req.is_timeout()
        }
        EngineError::Api(yadisk_core::YadiskError::Api { status, .. }) => matches!(
            *status,
            reqwest::StatusCode::REQUEST_TIMEOUT
                | reqwest::StatusCode::BAD_GATEWAY
                | reqwest::StatusCode::SERVICE_UNAVAILABLE
                | reqwest::StatusCode::GATEWAY_TIMEOUT
        ),
        EngineError::Transfer(crate::sync::transfer::TransferError::Request(req)) => {
            req.is_connect() || req.is_timeout()
        }
        _ => false,
    }
}

fn should_force_signal_snapshot(
    previous_snapshot_complete: bool,
    known_states: &HashMap<String, &'static str>,
    current_states: &HashMap<String, &'static str>,
) -> bool {
    !previous_snapshot_complete
        || known_states.len() != current_states.len()
        || known_states
            .iter()
            .any(|(path, state)| current_states.get(path) != Some(state))
}

async fn resolve_oauth_state() -> anyhow::Result<crate::storage::OAuthState> {
    match std::env::var("YADISK_TOKEN") {
        Ok(token) => Ok(crate::storage::OAuthState::from_access_token(token)),
        Err(_) => {
            let storage = match tokio::time::timeout(Duration::from_secs(3), TokenStorage::new())
                .await
            {
                Ok(Ok(storage)) => storage,
                Ok(Err(err)) => {
                    eprintln!("[yadiskd] warning: token storage unavailable at startup: {err}");
                    return Ok(crate::storage::OAuthState::from_access_token(String::new()));
                }
                Err(_) => {
                    eprintln!("[yadiskd] warning: token storage init timed out at startup");
                    return Ok(crate::storage::OAuthState::from_access_token(String::new()));
                }
            };
            Ok(match storage.get_oauth_state() {
                Ok(state) => state,
                Err(err) => {
                    eprintln!("[yadiskd] warning: saved token is unavailable at startup: {err}");
                    crate::storage::OAuthState::from_access_token(String::new())
                }
            })
        }
    }
}

fn oauth_client_from_env() -> Option<yadisk_core::OAuthClient> {
    let client_id = std::env::var("YADISK_CLIENT_ID").ok()?;
    let client_secret = std::env::var("YADISK_CLIENT_SECRET").ok()?;
    yadisk_core::OAuthClient::new(client_id, client_secret).ok()
}

#[cfg(test)]
async fn fetch_disk_info_with_retry(
    provider: &mut TokenProvider,
    base_url: Option<&str>,
) -> anyhow::Result<DiskInfo> {
    let token = provider
        .valid_access_token()
        .await
        .context("failed to resolve valid access token")?;
    let client = build_client(base_url, &token)?;
    match client.get_disk_info().await {
        Ok(info) => Ok(info),
        Err(err) if matches!(err.classification(), Some(ApiErrorClass::Auth)) => {
            let refreshed = provider
                .refresh_now()
                .await
                .context("failed to refresh token after 401")?;
            let retry_client = build_client(base_url, &refreshed)?;
            Ok(retry_client.get_disk_info().await?)
        }
        Err(err) => Err(err.into()),
    }
}

#[cfg(test)]
fn build_client(
    base_url: Option<&str>,
    token: &str,
) -> Result<YadiskClient, yadisk_core::YadiskError> {
    match base_url {
        Some(url) => YadiskClient::with_base_url(url, token.to_string()),
        None => YadiskClient::new(token.to_string()),
    }
}

fn expand_with_home(value: &str, home: &Path) -> PathBuf {
    if value == "~" {
        return home.to_path_buf();
    }
    if let Some(rest) = value.strip_prefix("~/") {
        return home.join(rest);
    }
    PathBuf::from(value)
}

fn default_cache_root() -> PathBuf {
    dirs::cache_dir()
        .unwrap_or_else(std::env::temp_dir)
        .join("yadisk-gtk")
}

fn read_u64_env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

fn read_bool_env(name: &str, default: bool) -> bool {
    std::env::var(name)
        .ok()
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(default)
}

async fn handle_local_event(
    engine: &SyncEngine,
    sync_root: &Path,
    cache_root: &Path,
    remote_root: &str,
    seen_uploads: &mut HashMap<String, (u64, u128)>,
    event: LocalEvent,
) {
    let event = normalize_local_event_for_remote_root(event, remote_root);
    if should_ignore_local_event(&event) {
        return;
    }
    match &event {
        LocalEvent::Upload { path } => {
            if should_skip_local_upload_event(engine, sync_root, cache_root, path).await {
                return;
            }
            let Some(fp) = upload_fingerprint(sync_root, path).await else {
                return;
            };
            if !should_process_upload_event(seen_uploads, path, fp) {
                return;
            }
        }
        LocalEvent::Delete { path } => {
            if engine.state_for_path(path).await.ok().flatten().is_none() {
                return;
            }
            seen_uploads.remove(path);
        }
        LocalEvent::Move { from, to } => {
            if let Some(fp) = seen_uploads.remove(from) {
                seen_uploads.insert(to.clone(), fp);
            }
        }
        LocalEvent::Mkdir { path } => {
            // The daemon itself creates local folders for remote ones.
            if engine.is_known_remote_dir(path).await.unwrap_or(false) {
                return;
            }
        }
    }
    eprintln!("[yadiskd] local event: {:?}", event);
    if let LocalEvent::Upload { path } = &event {
        // A running transfer must not read or replace a half-copied cache file.
        let _paused = engine.quiesce_paths(&[path]).await;
        if let Err(err) = mirror_local_event_to_cache(sync_root, cache_root, &event).await {
            eprintln!("[yadiskd] local cache mirror error: {err}");
        }
        if let Err(err) = engine.enqueue_upload(path).await {
            eprintln!("[yadiskd] local ingest error: {err}");
        }
        return;
    }
    if let Err(err) = mirror_local_event_to_cache(sync_root, cache_root, &event).await {
        eprintln!("[yadiskd] local cache mirror error: {err}");
    }
    if let Err(err) = engine.ingest_local_event(event).await {
        eprintln!("[yadiskd] local ingest error: {err}");
    }
}

async fn mirror_local_event_to_cache(
    sync_root: &Path,
    cache_root: &Path,
    event: &LocalEvent,
) -> anyhow::Result<()> {
    match event {
        LocalEvent::Upload { path } => {
            let source = sync_path_for(sync_root, path)?;
            let Ok(meta) = tokio::fs::metadata(&source).await else {
                return Ok(());
            };
            if meta.is_dir() {
                return Ok(());
            }
            let target = crate::sync::paths::cache_path_for(cache_root, path)?;
            if let Some(parent) = target.parent() {
                tokio::fs::create_dir_all(parent).await?;
            }
            let _ = tokio::fs::copy(&source, &target).await?;
        }
        LocalEvent::Mkdir { path } => {
            let target = crate::sync::paths::cache_path_for(cache_root, path)?;
            tokio::fs::create_dir_all(&target).await?;
        }
        LocalEvent::Delete { path } => {
            let target = crate::sync::paths::cache_path_for(cache_root, path)?;
            if let Ok(meta) = tokio::fs::metadata(&target).await {
                if meta.is_dir() {
                    let _ = tokio::fs::remove_dir_all(&target).await;
                } else {
                    let _ = tokio::fs::remove_file(&target).await;
                }
            }
        }
        LocalEvent::Move { from, to } => {
            let from_cache = crate::sync::paths::cache_path_for(cache_root, from)?;
            let to_cache = crate::sync::paths::cache_path_for(cache_root, to)?;
            if let Some(parent) = to_cache.parent() {
                tokio::fs::create_dir_all(parent).await?;
            }
            if tokio::fs::metadata(&from_cache).await.is_ok() {
                match tokio::fs::rename(&from_cache, &to_cache).await {
                    Ok(_) => {}
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(err) => return Err(err.into()),
                }
            }
            let local_target = sync_path_for(sync_root, to)?;
            if let Ok(meta) = tokio::fs::metadata(&local_target).await {
                if meta.is_dir() {
                    tokio::fs::create_dir_all(&to_cache).await?;
                } else {
                    if let Some(parent) = to_cache.parent() {
                        tokio::fs::create_dir_all(parent).await?;
                    }
                    let _ = tokio::fs::copy(&local_target, &to_cache).await?;
                }
            }
        }
    }
    Ok(())
}

async fn should_skip_local_upload_event(
    engine: &SyncEngine,
    sync_root: &Path,
    cache_root: &Path,
    path: &str,
) -> bool {
    let Ok(local_path) = sync_path_for(sync_root, path) else {
        return false;
    };
    let Ok(meta) = tokio::fs::metadata(&local_path).await else {
        return false;
    };
    let Ok(Some(state)) = engine.state_for_path(path).await else {
        return false;
    };
    match state {
        crate::sync::engine::PathDisplayState::CloudOnly => meta.len() == 0,
        crate::sync::engine::PathDisplayState::Cached => {
            let Ok(cache_path) = crate::sync::paths::cache_path_for(cache_root, path) else {
                return false;
            };
            let Ok(cache_meta) = tokio::fs::metadata(&cache_path).await else {
                return false;
            };
            if cache_meta.is_dir() || meta.is_dir() || cache_meta.len() != meta.len() {
                return false;
            }
            let Ok(local_md5) = file_md5_hex(&local_path).await else {
                return false;
            };
            let Ok(cache_md5) = file_md5_hex(&cache_path).await else {
                return false;
            };
            local_md5 == cache_md5
        }
        // An empty placeholder whose download is pending or has failed.
        crate::sync::engine::PathDisplayState::Syncing
        | crate::sync::engine::PathDisplayState::Error => {
            meta.is_file()
                && meta.len() == 0
                && engine.is_unmodified_remote_file(path).await.unwrap_or(false)
        }
        _ => false,
    }
}

async fn file_md5_hex(path: &Path) -> anyhow::Result<String> {
    let mut file = tokio::fs::File::open(path).await?;
    let mut hasher = Md5Context::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buf).await?;
        if read == 0 {
            break;
        }
        hasher.consume(&buf[..read]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

async fn upload_fingerprint(sync_root: &Path, path: &str) -> Option<(u64, u128)> {
    let local_path = sync_path_for(sync_root, path).ok()?;
    let meta = tokio::fs::metadata(local_path).await.ok()?;
    if meta.is_dir() {
        return None;
    }
    let modified_ns = meta
        .modified()
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_nanos();
    Some((meta.len(), modified_ns))
}

fn should_process_upload_event(
    seen_uploads: &mut HashMap<String, (u64, u128)>,
    path: &str,
    fingerprint: (u64, u128),
) -> bool {
    if seen_uploads.get(path) == Some(&fingerprint) {
        return false;
    }
    seen_uploads.insert(path.to_string(), fingerprint);
    true
}

fn normalize_local_event_for_remote_root(event: LocalEvent, remote_root: &str) -> LocalEvent {
    fn normalize_path(path: String, remote_root: &str) -> String {
        if remote_root.starts_with("disk:/") {
            if path.starts_with("disk:/") {
                return path;
            }
            let slash = if let Some(rest) = path.strip_prefix("disk:/") {
                format!("/{}", rest.trim_start_matches('/'))
            } else if path.starts_with('/') {
                path
            } else {
                format!("/{}", path)
            };
            let rest = slash.trim_start_matches('/');
            if rest.is_empty() {
                "disk:/".to_string()
            } else {
                format!("disk:/{}", rest)
            }
        } else if let Some(rest) = path.strip_prefix("disk:/") {
            format!("/{}", rest.trim_start_matches('/'))
        } else if path.starts_with('/') {
            path
        } else {
            format!("/{}", path)
        }
    }

    match event {
        LocalEvent::Upload { path } => LocalEvent::Upload {
            path: normalize_path(path, remote_root),
        },
        LocalEvent::Mkdir { path } => LocalEvent::Mkdir {
            path: normalize_path(path, remote_root),
        },
        LocalEvent::Delete { path } => LocalEvent::Delete {
            path: normalize_path(path, remote_root),
        },
        LocalEvent::Move { from, to } => LocalEvent::Move {
            from: normalize_path(from, remote_root),
            to: normalize_path(to, remote_root),
        },
    }
}

use crate::sync::paths::is_ignored_temporary_name;

fn is_ignored_temporary_path(path: &str) -> bool {
    let normalized = path
        .strip_prefix("disk:/")
        .unwrap_or(path)
        .trim_start_matches('/');
    normalized
        .rsplit('/')
        .next()
        .map(is_ignored_temporary_name)
        .unwrap_or(false)
}

fn should_ignore_local_event(event: &LocalEvent) -> bool {
    match event {
        LocalEvent::Upload { path } | LocalEvent::Delete { path } | LocalEvent::Mkdir { path } => {
            is_ignored_temporary_path(path)
        }
        LocalEvent::Move { from, to } => {
            is_ignored_temporary_path(from) || is_ignored_temporary_path(to)
        }
    }
}

/// Remembers what the previous passes put on disk. Local events arrive with a
/// delay, so a path that has just disappeared or just became stale is left alone
/// for one pass: the user may have renamed, deleted or recreated it.
#[derive(Default)]
struct MaterializeHistory {
    materialized: HashSet<PathBuf>,
    missing: HashSet<PathBuf>,
    stale: HashSet<PathBuf>,
}

impl MaterializeHistory {
    fn begin_pass(&mut self) -> HashSet<PathBuf> {
        std::mem::take(&mut self.missing)
    }

    fn just_disappeared(&mut self, path: &Path, missing_before: &HashSet<PathBuf>) -> bool {
        if !self.materialized.contains(path) || missing_before.contains(path) {
            return false;
        }
        self.missing.insert(path.to_path_buf());
        true
    }

    /// Records the paths of a finished pass and returns those that have been
    /// stale for two passes in a row and can be removed.
    fn finish_pass(&mut self, current: HashSet<PathBuf>) -> HashSet<PathBuf> {
        let newly_stale = self.materialized.difference(&current).cloned().collect();
        let mut removable = std::mem::replace(&mut self.stale, newly_stale);
        removable.retain(|path| !current.contains(path));
        self.materialized = current;
        removable
    }
}

async fn materialize_sync_tree(
    engine: &SyncEngine,
    sync_root: &Path,
    cache_root: &Path,
    remote_root: &str,
    history: &mut MaterializeHistory,
) -> anyhow::Result<usize> {
    let missing_before = history.begin_pass();
    let items = engine.list_items_by_prefix(remote_root).await?;
    let states: HashMap<_, _> = engine
        .list_states_by_prefix(remote_root)
        .await?
        .into_iter()
        .collect();
    let mut touched_dirs = HashSet::new();
    touched_dirs.insert(sync_root.to_path_buf());

    for item in &items {
        let local_path = sync_path_for(sync_root, &item.path)?;
        if !tokio::fs::try_exists(&local_path).await?
            && history.just_disappeared(&local_path, &missing_before)
        {
            continue;
        }
        if item.item_type == crate::sync::index::ItemType::Dir {
            tokio::fs::create_dir_all(&local_path).await?;
            touched_dirs.insert(local_path);
            continue;
        }

        if let Some(parent) = local_path.parent()
            && !touched_dirs.contains(parent)
        {
            tokio::fs::create_dir_all(parent).await?;
            touched_dirs.insert(parent.to_path_buf());
        }
        let state = state_for_path(&states, &item.path);
        if tokio::fs::try_exists(&local_path).await? {
            match state {
                Some(FileState::CloudOnly) => {
                    let local_meta = tokio::fs::metadata(&local_path).await?;
                    if local_meta.len() > 0 {
                        let file = tokio::fs::OpenOptions::new()
                            .write(true)
                            .open(&local_path)
                            .await?;
                        file.set_len(0).await?;
                    }
                }
                Some(FileState::Cached) => {
                    let local_meta = tokio::fs::metadata(&local_path).await?;
                    if local_meta.len() == 0 {
                        let cache_path = crate::sync::paths::cache_path_for(cache_root, &item.path)?;
                        if tokio::fs::try_exists(&cache_path).await? {
                            let _ = tokio::fs::copy(&cache_path, &local_path).await?;
                        }
                    }
                }
                _ => {}
            }
            continue;
        }

        // A failed upload has its only copy in the cache; an empty placeholder
        // would be uploaded in its place.
        if matches!(state, Some(FileState::Cached | FileState::Error)) {
            let cache_path = crate::sync::paths::cache_path_for(cache_root, &item.path)?;
            if tokio::fs::try_exists(&cache_path).await? {
                match tokio::fs::copy(&cache_path, &local_path).await {
                    Ok(_) => continue,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(err) => return Err(err.into()),
                }
            }
        }
        if matches!(state, Some(FileState::Syncing)) {
            continue;
        }

        match tokio::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&local_path)
            .await
        {
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(err) => return Err(err.into()),
        }
    }

    Ok(items.len())
}

async fn collect_materialized_local_paths(
    engine: &SyncEngine,
    sync_root: &Path,
    remote_root: &str,
) -> anyhow::Result<HashSet<PathBuf>> {
    let items = engine.list_items_by_prefix(remote_root).await?;
    let mut paths = HashSet::with_capacity(items.len() * 2 + 1);
    paths.insert(sync_root.to_path_buf());
    for item in items {
        let local_path = sync_path_for(sync_root, &item.path)?;
        paths.insert(local_path.clone());
        let mut parent = local_path.parent();
        while let Some(dir) = parent {
            if !dir.starts_with(sync_root) {
                break;
            }
            paths.insert(dir.to_path_buf());
            if dir == sync_root {
                break;
            }
            parent = dir.parent();
        }
    }
    Ok(paths)
}

#[cfg(test)]
static TEST_TRASH_DIR: std::sync::OnceLock<std::sync::Mutex<Option<PathBuf>>> =
    std::sync::OnceLock::new();

#[cfg(test)]
fn test_trash_dir() -> &'static std::sync::Mutex<Option<PathBuf>> {
    TEST_TRASH_DIR.get_or_init(|| std::sync::Mutex::new(None))
}

#[cfg(test)]
struct TestTrashDirGuard;

#[cfg(test)]
fn install_test_trash_dir(path: PathBuf) -> TestTrashDirGuard {
    let mut guard = test_trash_dir()
        .lock()
        .expect("test trash dir mutex should be available");
    *guard = Some(path);
    TestTrashDirGuard
}

#[cfg(test)]
impl Drop for TestTrashDirGuard {
    fn drop(&mut self) {
        let mut guard = test_trash_dir()
            .lock()
            .expect("test trash dir mutex should be available");
        *guard = None;
    }
}

#[cfg(test)]
fn unique_trash_target(trash_dir: &Path, original_path: &Path) -> PathBuf {
    let name = original_path
        .file_name()
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| std::ffi::OsStr::new("item"));
    let candidate = trash_dir.join(name);
    if !candidate.exists() {
        return candidate;
    }

    let stem = original_path
        .file_stem()
        .filter(|stem| !stem.is_empty())
        .unwrap_or_else(|| std::ffi::OsStr::new("item"))
        .to_string_lossy()
        .to_string();
    let ext = original_path
        .extension()
        .map(|ext| ext.to_string_lossy().to_string());
    for idx in 1.. {
        let file_name = match &ext {
            Some(ext) if !ext.is_empty() => format!("{stem}-{idx}.{ext}"),
            _ => format!("{stem}-{idx}"),
        };
        let candidate = trash_dir.join(file_name);
        if !candidate.exists() {
            return candidate;
        }
    }
    unreachable!("trash target generation should always find a free name")
}

async fn move_materialized_path_to_trash(path: &Path) -> anyhow::Result<()> {
    #[cfg(test)]
    let test_trash_dir = {
        test_trash_dir()
            .lock()
            .expect("test trash dir mutex should be available")
            .clone()
    };
    #[cfg(test)]
    if let Some(trash_dir) = test_trash_dir {
        tokio::fs::create_dir_all(&trash_dir).await?;
        let target = unique_trash_target(&trash_dir, path);
        tokio::fs::rename(path, target).await?;
        return Ok(());
    }

    let owned = path.to_path_buf();
    let display = owned.display().to_string();
    tokio::task::spawn_blocking(move || trash::delete(&owned))
        .await
        .map_err(|err| anyhow::anyhow!("failed to join trash task for {display}: {err}"))??;
    Ok(())
}

async fn prune_removed_materialized_paths(
    previous: &HashSet<PathBuf>,
    current: &HashSet<PathBuf>,
    sync_root: &Path,
    cache_root: &Path,
) -> anyhow::Result<()> {
    let mut stale: Vec<PathBuf> = previous
        .iter()
        .filter(|path| !current.contains(*path) && path.as_path() != sync_root)
        .cloned()
        .collect();
    stale.sort_by_key(|path| std::cmp::Reverse(path.components().count()));

    for path in stale {
        if !path.starts_with(sync_root) {
            continue;
        }
        match tokio::fs::symlink_metadata(&path).await {
            Ok(meta) if meta.is_file() || meta.file_type().is_symlink() => {
                move_materialized_path_to_trash(&path).await?;
            }
            Ok(meta) if meta.is_dir() => {
                move_materialized_path_to_trash(&path).await?;
            }
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }

        if let Ok(relative) = path.strip_prefix(sync_root) {
            let cache_path = cache_root.join(relative);
            match tokio::fs::symlink_metadata(&cache_path).await {
                Ok(meta) if meta.is_file() || meta.file_type().is_symlink() => {
                    let _ = tokio::fs::remove_file(&cache_path).await;
                }
                Ok(meta) if meta.is_dir() => {
                    let _ = tokio::fs::remove_dir_all(&cache_path).await;
                }
                Ok(_) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(err.into()),
            }
        }
    }

    Ok(())
}

fn state_for_path(states: &HashMap<String, FileState>, path: &str) -> Option<FileState> {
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

fn error_contains_enosys(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::raw_os_error)
            == Some(38)
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SyncRootIdentity {
    dev: u64,
    ino: u64,
    /// File systems such as ext4 may give a recreated folder the same inode.
    created: Option<std::time::SystemTime>,
}

async fn is_sync_root_available(sync_root: &Path) -> bool {
    tokio::fs::metadata(sync_root)
        .await
        .map(|meta| meta.is_dir())
        .unwrap_or(false)
}

async fn sync_root_identity(sync_root: &Path) -> Option<SyncRootIdentity> {
    let meta = tokio::fs::metadata(sync_root).await.ok()?;
    if !meta.is_dir() {
        return None;
    }
    Some(SyncRootIdentity {
        dev: meta.dev(),
        ino: meta.ino(),
        created: meta.created().ok(),
    })
}

fn should_refresh_materialized_sync_root(
    previous: Option<SyncRootIdentity>,
    current: Option<SyncRootIdentity>,
) -> bool {
    match (previous, current) {
        (None, Some(_)) => true,
        (Some(previous), Some(current)) => previous != current,
        _ => false,
    }
}

fn sync_path_for(sync_root: &Path, remote_path: &str) -> anyhow::Result<PathBuf> {
    let normalized = if let Some(rest) = remote_path.strip_prefix("disk:/") {
        format!("/{}", rest.trim_start_matches('/'))
    } else {
        remote_path.to_string()
    };

    if !normalized.starts_with('/') {
        anyhow::bail!("remote path must be absolute: {remote_path}");
    }

    let mut local = PathBuf::from(sync_root);
    for component in Path::new(&normalized).components() {
        match component {
            Component::RootDir | Component::CurDir => {}
            Component::Normal(part) => local.push(part),
            Component::ParentDir => anyhow::bail!("parent path is not allowed: {remote_path}"),
            Component::Prefix(_) => anyhow::bail!("unsupported prefix in path: {remote_path}"),
        }
    }
    Ok(local)
}

async fn run_cache_eviction_once(
    engine: &SyncEngine,
    cache_root: &Path,
    remote_root: &str,
    max_bytes: u64,
) -> anyhow::Result<()> {
    let mut candidates = Vec::new();
    let mut total_bytes = 0u64;

    for (path, state, pinned, last_accessed) in engine
        .list_path_states_with_pin_by_prefix(remote_root)
        .await?
    {
        if pinned || !matches!(state, crate::sync::index::FileState::Cached) {
            continue;
        }
        let local_path = crate::sync::paths::cache_path_for(cache_root, &path)?;
        let Ok(metadata) = tokio::fs::metadata(&local_path).await else {
            continue;
        };
        let size = metadata.len();
        total_bytes = total_bytes.saturating_add(size);
        let modified = metadata
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        candidates.push((path, local_path, size, last_accessed.unwrap_or(modified)));
    }

    if total_bytes <= max_bytes {
        return Ok(());
    }

    candidates.sort_by_key(|entry| entry.3);
    for (path, local_path, size, _) in candidates {
        if total_bytes <= max_bytes {
            break;
        }
        if tokio::fs::remove_file(&local_path).await.is_ok() {
            total_bytes = total_bytes.saturating_sub(size);
            let _ = engine.evict_path(&path).await;
        }
    }

    Ok(())
}
