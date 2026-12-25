/// Edits are normally reported by the watcher. The check for missed ones leaves
/// files alone that are possibly still being written.
const LOCAL_EDIT_SETTLE: Duration = if cfg!(test) {
    Duration::ZERO
} else {
    Duration::from_secs(3)
};

/// Remembers what the previous passes put on disk. Local events arrive with a
/// delay, so a path that has just disappeared or just became stale is left alone
/// for one pass: the user may have renamed, deleted or recreated it.
#[derive(Default)]
struct MaterializeHistory {
    materialized: HashSet<PathBuf>,
    missing: HashSet<PathBuf>,
    stale: HashSet<PathBuf>,
    /// Files deleted in the cloud that could not be moved to the trash.
    untrashed: HashSet<PathBuf>,
    /// Paths that could not be brought in line with the index by the last pass.
    failed: HashSet<PathBuf>,
    /// Paths that are a file here and a folder in the cloud, or the other way.
    replaced: HashSet<PathBuf>,
    /// Local paths without an index entry found by the last scan.
    untracked: HashSet<String>,
    passes_since_scan: u32,
}

impl MaterializeHistory {
    /// Whether nothing waits for a second look.
    fn is_settled(&self) -> bool {
        self.missing.is_empty()
            && self.stale.is_empty()
            && self.untracked.is_empty()
            && self.replaced.is_empty()
    }

    /// Whether a file without an index entry was put there by the daemon and
    /// deleted in the cloud since then.
    fn awaits_removal(&self, local: &Path) -> bool {
        self.materialized.contains(local)
            || self.stale.contains(local)
            || self.untrashed.contains(local)
    }

    /// Counts a pass that is not needed. Returns whether it is time for the
    /// regular scan, which finds what neither the index nor an event told.
    fn skip_pass(&mut self) -> bool {
        self.passes_since_scan += 1;
        self.passes_since_scan >= RESCAN_PASSES
    }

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
        if self.passes_since_scan == 0 {
            removable.extend(std::mem::take(&mut self.untrashed));
        }
        removable.retain(|path| !current.contains(path));
        self.materialized = current;
        removable
    }
}

fn unix_nanos(time: std::io::Result<std::time::SystemTime>) -> i64 {
    time.ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .and_then(|since| i64::try_from(since.as_nanos()).ok())
        .unwrap_or(0)
}

fn local_file_record(meta: &std::fs::Metadata, hash: Option<String>) -> LocalFile {
    LocalFile {
        size: meta.len() as i64,
        modified_ns: unix_nanos(meta.modified()),
        inode: meta.ino() as i64,
        created_ns: unix_nanos(meta.created()),
        hash,
    }
}

/// Recorded while the daemon replaces a file by a folder or the other way.
fn being_replaced() -> LocalFile {
    LocalFile {
        size: -1,
        modified_ns: 0,
        inode: 0,
        created_ns: 0,
        hash: None,
    }
}

/// Replaces `target` in one step, so that nobody sees or uploads half a file.
/// Returns `false` and leaves the target alone if it is no longer the expected
/// version (`None`: must not exist).
async fn copy_atomically(
    source: &Path,
    target: &Path,
    expected: Option<&std::fs::Metadata>,
) -> std::io::Result<bool> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let partial = target.with_file_name(format!(
        "{}{}-{}",
        crate::sync::paths::PARTIAL_COPY_PREFIX,
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let result = async {
        tokio::fs::copy(source, &partial).await?;
        if let Some(expected) = expected {
            tokio::fs::set_permissions(&partial, expected.permissions()).await?;
        }
        let current = match tokio::fs::symlink_metadata(target).await {
            Ok(meta) => Some(meta),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
            Err(err) => return Err(err),
        };
        let as_expected = match (expected, &current) {
            (None, None) => true,
            (Some(expected), Some(current)) => {
                local_file_record(expected, None) == local_file_record(current, None)
            }
            _ => false,
        };
        if as_expected {
            tokio::fs::rename(&partial, target).await?;
        }
        Ok(as_expected)
    }
    .await;
    if !matches!(result, Ok(true)) {
        let _ = tokio::fs::remove_file(&partial).await;
    }
    result
}

/// Takes over a local edit: stores its content in the cache and queues the upload.
async fn ingest_local_edit(
    engine: &SyncEngine,
    sync_root: &Path,
    cache_root: &Path,
    path: &str,
) -> anyhow::Result<()> {
    // A running transfer must not read or replace the cache file meanwhile.
    let _paused = engine.quiesce_paths(&[path]).await;
    let source = sync_path_for(sync_root, path)?;
    let Some(meta) = local_metadata(&source).await.filter(|meta| meta.is_file()) else {
        return Ok(());
    };
    let cached = crate::sync::paths::cache_path_for(cache_root, path)?;
    if let Some(parent) = cached.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let previous = tokio::fs::symlink_metadata(&cached).await.ok();
    if !copy_atomically(&source, &cached, previous.as_ref()).await? {
        anyhow::bail!("cache file changed unexpectedly: {}", cached.display());
    }
    let hash = file_md5_hex(&cached).await?;
    engine.enqueue_upload(path).await?;
    engine
        .set_local_file(path, &local_file_record(&meta, Some(hash)))
        .await?;
    Ok(())
}

async fn materialize_sync_tree(
    engine: &SyncEngine,
    sync_root: &Path,
    cache_root: &Path,
    remote_root: &str,
    history: &mut MaterializeHistory,
) -> anyhow::Result<usize> {
    let missing_before = history.begin_pass();
    let failed_before = std::mem::take(&mut history.failed);
    let replaced_before = std::mem::take(&mut history.replaced);
    let entries = engine.list_tree(remote_root).await?;
    let total = entries.len();
    tokio::fs::create_dir_all(sync_root).await?;
    // Folders that are not there, so nothing can be put into them.
    let mut closed_dirs = HashSet::new();

    for entry in entries {
        let local_path = sync_path_for(sync_root, &entry.item.path)?;
        let is_dir = entry.item.item_type == ItemType::Dir;
        if local_path
            .parent()
            .is_some_and(|parent| closed_dirs.contains(parent))
        {
            if is_dir {
                closed_dirs.insert(local_path);
            }
            continue;
        }
        let result = Box::pin(materialize_entry(
            engine,
            (sync_root, cache_root),
            &local_path,
            entry,
            (&missing_before, &replaced_before),
            history,
        ))
        .await;
        match result {
            Ok(true) => {}
            Ok(false) if is_dir => {
                closed_dirs.insert(local_path);
            }
            Ok(false) => {}
            // One bad path must not keep the others from appearing.
            Err(err) => {
                if tokio::fs::metadata(sync_root).await.is_err() {
                    return Err(err);
                }
                if !failed_before.contains(&local_path) {
                    eprintln!(
                        "[yadiskd] cannot update {}: {err:#}",
                        local_path.display()
                    );
                }
                if is_dir {
                    closed_dirs.insert(local_path.clone());
                }
                history.failed.insert(local_path);
            }
        }
    }

    Ok(total)
}

/// Returns whether the path is there now, or for a file, was taken care of.
async fn materialize_entry(
    engine: &SyncEngine,
    (sync_root, cache_root): (&Path, &Path),
    local_path: &Path,
    entry: TreeEntry,
    (missing_before, replaced_before): (&HashSet<PathBuf>, &HashSet<PathBuf>),
    history: &mut MaterializeHistory,
) -> anyhow::Result<bool> {
    let is_dir = entry.item.item_type == ItemType::Dir;
    let current = match tokio::fs::symlink_metadata(local_path).await {
        Ok(meta) => Some(meta),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => return Err(err.into()),
    };
    if let Some(meta) = &current
        && local_path != sync_root
        && meta.is_dir() != is_dir
    {
        if !meta.is_dir() && !meta.is_file() {
            // A link or a pipe the user put in place of it.
            return Ok(false);
        }
        // Replaced in the cloud. Or here a moment ago, then an event will tell.
        if !replaced_before.contains(local_path) {
            history.replaced.insert(local_path.to_path_buf());
            return Ok(false);
        }
        if meta.is_dir() {
            let is_empty = std::fs::read_dir(local_path)?.next().is_none();
            if !is_empty && !history.stale.is_empty() {
                // Files of the previous folder go to the trash first.
                history.replaced.insert(local_path.to_path_buf());
                return Ok(false);
            }
            engine
                .set_local_file(&entry.item.path, &being_replaced())
                .await?;
            tokio::fs::remove_dir(local_path).await?;
        } else {
            engine
                .set_local_file(&entry.item.path, &being_replaced())
                .await?;
            move_materialized_path_to_trash(local_path).await?;
        }
    } else if current.is_none()
        // A missing path in this state is being deleted, downloaded for the
        // first time or uploaded and removed right away.
        && (history.just_disappeared(local_path, missing_before)
            || matches!(entry.state, Some(FileState::Syncing)))
    {
        return Ok(false);
    } else if current.is_some() && !is_dir {
        Box::pin(update_local_file(engine, sync_root, cache_root, local_path, entry)).await?;
        return Ok(true);
    }

    if let Some(parent) = local_path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    if !is_dir {
        Box::pin(create_local_file(engine, cache_root, local_path, entry)).await?;
        return Ok(true);
    }
    tokio::fs::create_dir_all(local_path).await?;
    let record = local_file_record(&tokio::fs::metadata(local_path).await?, None);
    let is_recorded = entry.local.as_ref().is_some_and(|recorded| {
        recorded.inode == record.inode && recorded.created_ns == record.created_ns
    });
    if !is_recorded {
        engine.set_local_file(&entry.item.path, &record).await?;
    }
    Ok(true)
}

/// Puts a missing file into the sync folder: with content if there is any,
/// otherwise as an empty placeholder.
async fn create_local_file(
    engine: &SyncEngine,
    cache_root: &Path,
    local_path: &Path,
    entry: TreeEntry,
) -> anyhow::Result<()> {
    let path = &entry.item.path;
    // A failed upload has its only copy in the cache; an empty placeholder
    // would be uploaded in its place.
    if matches!(entry.state, Some(FileState::Cached | FileState::Error)) {
        let cache_path = crate::sync::paths::cache_path_for(cache_root, path)?;
        if tokio::fs::try_exists(&cache_path).await? {
            fill_local_file(engine, &cache_path, local_path, None, &entry).await?;
            return Ok(());
        }
        if !entry.dirty && matches!(entry.state, Some(FileState::Cached)) {
            engine.mark_content_lost(path).await?;
        }
    }
    match tokio::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(local_path)
        .await
    {
        Ok(file) => {
            let meta = file.metadata().await?;
            engine
                .set_local_file(path, &local_file_record(&meta, None))
                .await?;
        }
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(err) => return Err(err.into()),
    }
    Ok(())
}

/// Copies the cached content over the expected version of a local file.
async fn fill_local_file(
    engine: &SyncEngine,
    cache_path: &Path,
    local_path: &Path,
    expected: Option<&std::fs::Metadata>,
    entry: &TreeEntry,
) -> anyhow::Result<()> {
    if !copy_atomically(cache_path, local_path, expected).await? {
        return Ok(());
    }
    let meta = tokio::fs::metadata(local_path).await?;
    let hash = match &entry.item.last_synced_hash {
        Some(hash) if !entry.dirty => hash.clone(),
        _ => file_md5_hex(cache_path).await?,
    };
    engine
        .set_local_file(&entry.item.path, &local_file_record(&meta, Some(hash)))
        .await?;
    Ok(())
}

fn matches_record(entry: &TreeEntry, meta: &std::fs::Metadata) -> bool {
    entry.local.as_ref().is_some_and(|record| {
        record.size == meta.len() as i64 && record.modified_ns == unix_nanos(meta.modified())
    })
}

/// Whether an unchanged local file already has the content its state asks for.
fn is_local_file_current(entry: &TreeEntry) -> bool {
    let hash = entry.local.as_ref().and_then(|record| record.hash.as_ref());
    match entry.state {
        Some(FileState::Syncing | FileState::Error) => true,
        Some(FileState::Cached) => hash.is_some() && hash == entry.item.last_synced_hash.as_ref(),
        Some(FileState::CloudOnly) | None => hash.is_none(),
    }
}

/// Brings an existing local file in line with the index. Content the daemon did
/// not put there is never overwritten; it is uploaded instead.
async fn update_local_file(
    engine: &SyncEngine,
    sync_root: &Path,
    cache_root: &Path,
    local_path: &Path,
    entry: TreeEntry,
) -> anyhow::Result<()> {
    if entry.dirty {
        return Ok(());
    }
    let meta = tokio::fs::symlink_metadata(local_path).await?;
    if !meta.is_file() || matches_record(&entry, &meta) && is_local_file_current(&entry) {
        return Ok(());
    }
    // The listing may be out of date by now.
    let path = entry.item.path;
    let Some(mut entry) = engine.tree_entry(&path).await? else {
        return Ok(());
    };
    if entry.dirty {
        return Ok(());
    }

    if !matches_record(&entry, &meta) {
        let recorded_hash = entry.local.as_ref().and_then(|record| record.hash.clone());
        let hash = if meta.len() == 0 && recorded_hash.is_none() {
            None
        } else {
            let in_transfer = matches!(entry.state, Some(FileState::Syncing | FileState::Error));
            let age = meta.modified()?.elapsed().unwrap_or(LOCAL_EDIT_SETTLE);
            if entry.local.is_none() && in_transfer || age < LOCAL_EDIT_SETTLE {
                return Ok(());
            }
            let hash = file_md5_hex(local_path).await?;
            let is_cached_version = matches!(entry.state, Some(FileState::Cached))
                && entry.item.last_synced_hash.as_ref() == Some(&hash);
            if recorded_hash.as_ref() != Some(&hash) && !is_cached_version {
                if entry.local.is_none() {
                    // Nobody knows which version this content is based on, so if
                    // it differs from the remote one, both have to be kept.
                    engine.forget_synced_version(&path).await?;
                }
                eprintln!("[yadiskd] found local changes: {path}");
                return Box::pin(ingest_local_edit(engine, sync_root, cache_root, &path)).await;
            }
            Some(hash)
        };
        let record = local_file_record(&meta, hash);
        engine.set_local_file(&path, &record).await?;
        entry.local = Some(record);
        if is_local_file_current(&entry) {
            return Ok(());
        }
    }

    if matches!(entry.state, Some(FileState::Cached)) {
        let cache_path = crate::sync::paths::cache_path_for(cache_root, &path)?;
        if tokio::fs::try_exists(&cache_path).await? {
            fill_local_file(engine, &cache_path, local_path, Some(&meta), &entry).await?;
        } else if entry.local.as_ref().is_some_and(|local| local.hash.is_none()) {
            engine.mark_content_lost(&path).await?;
        }
        return Ok(());
    }

    // The offline copy was removed.
    let file = tokio::fs::OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(local_path)
        .await?;
    if !matches_record(&entry, &file.metadata().await?) {
        return Ok(());
    }
    file.set_len(0).await?;
    let meta = file.metadata().await?;
    engine
        .set_local_file(&path, &local_file_record(&meta, None))
        .await?;
    Ok(())
}
