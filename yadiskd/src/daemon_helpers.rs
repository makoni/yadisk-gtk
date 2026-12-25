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
        EngineError::TokenProvider(err) => match &**err {
            TokenProviderError::OAuth(yadisk_core::OAuthError::Request(req)) => {
                req.is_connect() || req.is_timeout()
            }
            _ => false,
        },
        _ => false,
    }
}

/// State changes since the last report. Paths that are gone become "unknown".
fn changed_states(
    reported: &HashMap<String, &'static str>,
    current: &HashMap<String, &'static str>,
) -> Vec<(String, &'static str)> {
    let removed = reported
        .keys()
        .filter(|path| !current.contains_key(*path))
        .map(|path| (path.clone(), "unknown"));
    let changed = current
        .iter()
        .filter(|(path, state)| reported.get(*path) != Some(state))
        .map(|(path, state)| (path.clone(), *state));
    removed.chain(changed).collect()
}

async fn notify_about_conflict(connection: &zbus::Connection, path: &str, renamed_local: &str) {
    yadisk_integrations::i18n::sync_with_saved_language();
    let body = format!(
        "{}\n{}",
        path.trim_start_matches("disk:/"),
        tr("Your version was saved as {name}").replace(
            "{name}",
            renamed_local.rsplit('/').next().unwrap_or(renamed_local)
        ),
    );
    let sent = connection
        .call_method(
            Some("org.freedesktop.Notifications"),
            "/org/freedesktop/Notifications",
            Some("org.freedesktop.Notifications"),
            "Notify",
            &(
                yadisk_integrations::i18n::product_name(),
                0u32,
                yadisk_integrations::ids::APP_ID_GTK,
                tr("The file was changed both here and in the cloud"),
                body,
                Vec::<&str>::new(),
                HashMap::<&str, zbus::zvariant::Value>::new(),
                -1i32,
            ),
        )
        .await;
    if let Err(err) = sent {
        eprintln!("[yadiskd] failed to show a notification: {err}");
    }
}

enum SavedToken {
    Found(OAuthState, Option<Arc<dyn TokenStore>>),
    Missing,
    Unavailable,
}

async fn load_saved_token() -> SavedToken {
    let fixed = std::env::var("YADISK_TOKEN").unwrap_or_default();
    if !fixed.trim().is_empty() {
        return SavedToken::Found(OAuthState::from_access_token(fixed.trim()), None);
    }
    let storage = match tokio::time::timeout(Duration::from_secs(3), TokenStorage::new()).await {
        Ok(Ok(storage)) => Arc::new(storage),
        Ok(Err(err)) => {
            eprintln!("[yadiskd] warning: token storage unavailable: {err}");
            return SavedToken::Unavailable;
        }
        Err(_) => {
            eprintln!("[yadiskd] warning: token storage init timed out");
            return SavedToken::Unavailable;
        }
    };
    let reader = Arc::clone(&storage);
    match tokio::task::spawn_blocking(move || reader.get_oauth_state()).await {
        Ok(Ok(state)) if state.access_token.trim().is_empty() => SavedToken::Missing,
        Ok(Ok(state)) => SavedToken::Found(state, Some(storage)),
        Ok(Err(StorageError::TokenNotFound)) => SavedToken::Missing,
        Ok(Err(err)) => {
            eprintln!("[yadiskd] warning: saved token is unavailable: {err}");
            SavedToken::Unavailable
        }
        Err(err) => {
            eprintln!("[yadiskd] warning: reading the saved token failed: {err}");
            SavedToken::Unavailable
        }
    }
}

/// Keeps trying to read the saved token while the storage is unavailable. The
/// growing delay is there because every attempt may ask to unlock the keyring.
async fn wait_for_token_storage(engine: Arc<SyncEngine>, shutdown: CancellationToken) {
    let mut delay = Duration::from_secs(30);
    while engine.auth_status() == AuthStatus::StorageUnavailable {
        if sleep_or_shutdown(&shutdown, delay).await {
            return;
        }
        if engine.auth_status() != AuthStatus::StorageUnavailable {
            return;
        }
        match load_saved_token().await {
            SavedToken::Found(state, Some(store)) => {
                engine.restore_sign_in(Some((state, store))).await;
            }
            SavedToken::Missing => engine.restore_sign_in(None).await,
            _ => {}
        }
        delay = (delay * 2).min(Duration::from_secs(1800));
    }
}

fn oauth_client_from_env() -> Option<yadisk_core::OAuthClient> {
    crate::oauth_app::OAuthApp::configured()?.client().ok()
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

/// Files and folders that can be synchronized. Links, pipes and the like are left
/// alone: what is behind them is not a part of the folder, or cannot be read.
async fn local_metadata(path: &Path) -> Option<std::fs::Metadata> {
    tokio::fs::symlink_metadata(path)
        .await
        .ok()
        .filter(|meta| meta.is_file() || meta.is_dir())
}

/// Whether the path was removed to make place for what is in the cloud now.
async fn is_replaced_by_daemon(engine: &SyncEngine, sync_root: &Path, path: &str) -> bool {
    let Ok(Some(entry)) = engine.tree_entry(path).await else {
        return false;
    };
    let (Some(record), Ok(local)) = (entry.local, sync_path_for(sync_root, path)) else {
        return false;
    };
    let current = local_metadata(&local).await;
    record == being_replaced()
        || current.is_some_and(|meta| {
            let meta = local_file_record(&meta, None);
            meta.inode == record.inode && meta.created_ns == record.created_ns
        })
}

async fn handle_local_event(
    engine: &SyncEngine,
    sync_root: &Path,
    cache_root: &Path,
    remote_root: &str,
    seen_uploads: &mut HashMap<String, (u64, u128)>,
    event: LocalEvent,
) {
    let mut event = normalize_local_event_for_remote_root(event, remote_root);
    if should_ignore_local_event(&event) {
        return;
    }
    if let LocalEvent::Move { from, to } = &event
        && matches!(engine.tree_entry(from).await, Ok(None))
    {
        // A scan has found the change already, or the file is still unknown.
        // Then only what is there now matters.
        seen_uploads.remove(from);
        let Ok(local) = sync_path_for(sync_root, to) else {
            return;
        };
        event = match local_metadata(&local).await {
            Some(meta) if meta.is_file() => LocalEvent::Upload { path: to.clone() },
            Some(_) if matches!(engine.tree_entry(to).await, Ok(None)) => {
                LocalEvent::Mkdir { path: to.clone() }
            }
            _ => return,
        };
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
            if is_replaced_by_daemon(engine, sync_root, path).await {
                return;
            }
            seen_uploads.remove(path);
        }
        LocalEvent::Move { from, to } => {
            if let Some(fp) = seen_uploads.remove(from) {
                seen_uploads.insert(to.clone(), fp);
            }
        }
        LocalEvent::Rescan => return,
        LocalEvent::Mkdir { path } => {
            // The daemon itself creates local folders for remote ones.
            if engine.is_known_remote_dir(path).await.unwrap_or(false) {
                return;
            }
        }
    }
    eprintln!("[yadiskd] local event: {:?}", event);
    if let LocalEvent::Upload { path } = &event {
        if let Err(err) = Box::pin(ingest_local_edit(engine, sync_root, cache_root, path)).await {
            // Report the file again when its next event arrives.
            seen_uploads.remove(path);
            eprintln!("[yadiskd] local ingest error: {err}");
        }
        return;
    }
    if let Err(err) = Box::pin(mirror_local_event_to_cache(sync_root, cache_root, &event)).await {
        eprintln!("[yadiskd] local cache mirror error: {err}");
    }
    let folder = match &event {
        LocalEvent::Mkdir { path } | LocalEvent::Move { to: path, .. } => Some(path.clone()),
        _ => None,
    };
    if let Err(err) = Box::pin(engine.ingest_local_event(event)).await {
        eprintln!("[yadiskd] local ingest error: {err}");
    }
    if let Some(folder) = folder
        && let Err(err) = Box::pin(ingest_untracked_below(
            engine,
            sync_root,
            cache_root,
            remote_root,
            &folder,
        ))
        .await
    {
        eprintln!("[yadiskd] local scan error: {err}");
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
            if !local_metadata(&source).await.is_some_and(|meta| meta.is_file()) {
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
            if let Some(meta) = local_metadata(&local_target).await {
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
        LocalEvent::Rescan => {}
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
    let Some(meta) = local_metadata(&local_path).await else {
        return true;
    };
    let Ok(Some(state)) = engine.state_for_path(path).await else {
        return false;
    };
    match state {
        crate::sync::engine::PathDisplayState::CloudOnly => meta.len() == 0,
        crate::sync::engine::PathDisplayState::Cached
        | crate::sync::engine::PathDisplayState::Temporary => {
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
    let meta = local_metadata(&local_path).await?;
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
        LocalEvent::Rescan => LocalEvent::Rescan,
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
        LocalEvent::Rescan => false,
    }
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
thread_local! {
    /// Every test runs on its own thread, so parallel tests do not share it.
    static TEST_TRASH_DIR: std::cell::RefCell<Option<PathBuf>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
struct TestTrashDirGuard;

#[cfg(test)]
fn install_test_trash_dir(path: PathBuf) -> TestTrashDirGuard {
    TEST_TRASH_DIR.set(Some(path));
    TestTrashDirGuard
}

#[cfg(test)]
impl Drop for TestTrashDirGuard {
    fn drop(&mut self) {
        TEST_TRASH_DIR.set(None);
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
    let test_trash_dir = TEST_TRASH_DIR.with_borrow(Clone::clone);
    #[cfg(test)]
    if let Some(trash_dir) = test_trash_dir {
        tokio::fs::create_dir_all(&trash_dir).await?;
        let target = unique_trash_target(&trash_dir, path);
        tokio::fs::rename(path, target).await?;
        return Ok(());
    }

    if is_flatpak() {
        // The folders inside are removed first. The portal only takes files.
        if path.is_dir() {
            return match tokio::fs::remove_dir(path).await {
                // It still holds something that is not from the cloud.
                Err(err) if err.kind() == std::io::ErrorKind::DirectoryNotEmpty => Ok(()),
                result => Ok(result?),
            };
        }
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)?;
        return ashpd::desktop::trash::trash_file(&file)
            .await
            .with_context(|| format!("failed to move {} to the trash", path.display()));
    }

    let owned = path.to_path_buf();
    let display = owned.display().to_string();
    tokio::task::spawn_blocking(move || trash::delete(&owned))
        .await
        .map_err(|err| anyhow::anyhow!("failed to join trash task for {display}: {err}"))??;
    Ok(())
}

/// Moves local files deleted in the cloud to the trash. Returns those that could
/// not be moved.
async fn prune_removed_materialized_paths(
    previous: &HashSet<PathBuf>,
    current: &HashSet<PathBuf>,
    sync_root: &Path,
    cache_root: &Path,
    remote_root: &str,
) -> HashSet<PathBuf> {
    let mut stale: Vec<PathBuf> = previous
        .iter()
        .filter(|path| !current.contains(*path) && path.as_path() != sync_root)
        .cloned()
        .collect();
    stale.sort_by_key(|path| std::cmp::Reverse(path.components().count()));

    let mut failed = HashSet::new();
    for path in stale {
        let Ok(relative) = path.strip_prefix(sync_root) else {
            continue;
        };
        if local_metadata(&path).await.is_some()
            && let Err(err) = move_materialized_path_to_trash(&path).await
        {
            eprintln!(
                "[yadiskd] cannot move {} to the trash: {err:#}",
                path.display()
            );
            failed.insert(path);
            continue;
        }
        let remote_path = remote_path_for(relative, remote_root);
        if let Ok(cached) = crate::sync::paths::cache_path_for(cache_root, &remote_path) {
            // Whichever it is.
            let _ = tokio::fs::remove_file(&cached).await;
            let _ = tokio::fs::remove_dir_all(&cached).await;
        }
    }
    failed
}

/// Removes copies left unfinished by a crash. Nothing may be copying yet.
fn remove_unfinished_copies(root: &Path) {
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            let name = entry.file_name();
            if kind.is_dir() {
                dirs.push(entry.path());
            } else if kind.is_file()
                && name
                    .to_string_lossy()
                    .starts_with(crate::sync::paths::PARTIAL_COPY_PREFIX)
            {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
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

/// A file that was just downloaded may not have been opened yet.
const EVICTION_MIN_AGE_SECS: i64 = if cfg!(test) { 0 } else { 300 };

/// Removes the longest unused content the user has not asked to keep offline.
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
        candidates.push((path, size, last_accessed.unwrap_or(modified)));
    }

    if total_bytes <= max_bytes {
        return Ok(());
    }

    let now = unix_nanos(Ok(std::time::SystemTime::now())) / 1_000_000_000;
    candidates.retain(|entry| now - entry.2 >= EVICTION_MIN_AGE_SECS);
    candidates.sort_by_key(|entry| entry.2);
    for (path, size, _) in candidates {
        if total_bytes <= max_bytes {
            break;
        }
        if engine.evict_path(&path).await.is_ok() {
            total_bytes = total_bytes.saturating_sub(size);
        }
    }

    Ok(())
}
