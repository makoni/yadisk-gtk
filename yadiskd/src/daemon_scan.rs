/// How often the whole sync folder is compared with the index, in passes. This
/// catches files whose events were lost.
const RESCAN_PASSES: u32 = 60;
const SYNC_ROOT_KEY: &str = "sync_root";

struct ScannedPath {
    path: String,
    is_dir: bool,
    record: LocalFile,
}

fn remote_path_for(relative: &Path, remote_root: &str) -> String {
    let prefix = if remote_root.starts_with("disk:") {
        "disk:"
    } else {
        ""
    };
    format!("{prefix}/{}", relative.to_string_lossy())
}

/// Lists everything below `start`, parents first, and separately what is there
/// but cannot be synchronized.
async fn scan_local_paths(
    sync_root: &Path,
    start: &Path,
    remote_root: &str,
) -> anyhow::Result<(Vec<ScannedPath>, Vec<PathBuf>)> {
    let (sync_root, start) = (sync_root.to_path_buf(), start.to_path_buf());
    let remote_root = remote_root.to_string();
    let found = tokio::task::spawn_blocking(move || {
        let mut found = Vec::new();
        let mut skipped = Vec::new();
        let mut dirs = vec![start];
        while let Some(dir) = dirs.pop() {
            let entries = match std::fs::read_dir(&dir) {
                Ok(entries) => entries,
                // The folder may disappear or be unreadable; the rest still counts.
                Err(err) => {
                    eprintln!("[yadiskd] cannot scan {}: {err}", dir.display());
                    skipped.push(dir);
                    continue;
                }
            };
            for entry in entries {
                let Ok(entry) = entry else {
                    skipped.push(dir.clone());
                    continue;
                };
                let name = entry.file_name();
                match name.to_str() {
                    Some(name) if is_ignored_temporary_name(name) => continue,
                    Some(_) => {}
                    None => {
                        skipped.push(entry.path());
                        continue;
                    }
                }
                // Does not follow symbolic links, which are left alone.
                let Some(meta) = entry
                    .metadata()
                    .ok()
                    .filter(|meta| meta.is_dir() || meta.is_file())
                else {
                    skipped.push(entry.path());
                    continue;
                };
                let local = entry.path();
                let Ok(relative) = local.strip_prefix(&sync_root) else {
                    continue;
                };
                found.push(ScannedPath {
                    path: remote_path_for(relative, &remote_root),
                    is_dir: meta.is_dir(),
                    record: local_file_record(&meta, None),
                });
                if meta.is_dir() {
                    dirs.push(local);
                }
            }
        }
        found.sort_by(|a, b| a.path.cmp(&b.path));
        (found, skipped)
    })
    .await?;
    Ok(found)
}

async fn indexed_tree(
    engine: &SyncEngine,
    prefix: &str,
    remote_root: &str,
) -> anyhow::Result<HashMap<String, TreeEntry>> {
    let mut tree = HashMap::new();
    for entry in engine.list_tree(prefix).await? {
        let relative = sync_path_for(Path::new(""), &entry.item.path)?;
        tree.insert(remote_path_for(&relative, remote_root), entry);
    }
    Ok(tree)
}

async fn ingest_untracked_path(
    engine: &SyncEngine,
    sync_root: &Path,
    cache_root: &Path,
    found: &ScannedPath,
) -> anyhow::Result<()> {
    if !found.is_dir {
        return ingest_local_edit(engine, sync_root, cache_root, &found.path).await;
    }
    let event = LocalEvent::Mkdir {
        path: found.path.clone(),
    };
    mirror_local_event_to_cache(sync_root, cache_root, &event).await?;
    engine.ingest_local_event(event).await?;
    Ok(())
}

/// Picks up the content of a folder that appeared in one piece, for example by
/// being moved into the sync folder: only the folder itself has an event.
async fn ingest_untracked_below(
    engine: &SyncEngine,
    sync_root: &Path,
    cache_root: &Path,
    remote_root: &str,
    dir: &str,
) -> anyhow::Result<()> {
    let local_dir = sync_path_for(sync_root, dir)?;
    if !local_dir.is_dir() {
        return Ok(());
    }
    let (found, _) = scan_local_paths(sync_root, &local_dir, remote_root).await?;
    if found.is_empty() {
        return Ok(());
    }
    let tree = indexed_tree(engine, dir, remote_root).await?;
    for path in found.iter().filter(|found| !tree.contains_key(&found.path)) {
        if let Err(err) = ingest_untracked_path(engine, sync_root, cache_root, path).await {
            eprintln!("[yadiskd] local ingest error: {}: {err}", path.path);
        }
    }
    Ok(())
}

/// Whether two records describe the same file or folder under different names.
fn is_same_inode(recorded: &LocalFile, found: &LocalFile, is_dir: bool) -> bool {
    if recorded.inode != found.inode || recorded.created_ns != found.created_ns {
        return false;
    }
    // Without a creation time a reused inode can only be told by the content.
    recorded.created_ns != 0
        || !is_dir && recorded.size == found.size && recorded.modified_ns == found.modified_ns
}

/// Whether there is certainly nothing at the path.
async fn is_gone(local: &Path) -> bool {
    use std::io::ErrorKind::{NotADirectory, NotFound};
    tokio::fs::symlink_metadata(local)
        .await
        .is_err_and(|err| matches!(err.kind(), NotFound | NotADirectory))
}

/// Applies what happened to the folder while the daemon was not watching it:
/// renames, deletions and new files. Edits are found by `materialize_sync_tree`.
async fn apply_offline_changes(
    engine: &SyncEngine,
    sync_root: &Path,
    cache_root: &Path,
    remote_root: &str,
    history: &MaterializeHistory,
) -> anyhow::Result<()> {
    let identity = match sync_root_identity(sync_root).await {
        Some(identity) => format!("{}|{identity:?}", sync_root.display()),
        None => return Ok(()),
    };
    // In a new or replaced folder missing files were not deleted by the user.
    let same_folder = engine.sync_meta(SYNC_ROOT_KEY).await?.as_ref() == Some(&identity);

    loop {
        let (found, _) = scan_local_paths(sync_root, sync_root, remote_root).await?;
        let present: HashSet<&str> = found.iter().map(|found| found.path.as_str()).collect();
        let tree = indexed_tree(engine, remote_root, remote_root).await?;
        let mut missing: Vec<(&String, &TreeEntry, &LocalFile)> = Vec::new();
        for (path, entry) in &tree {
            let Some(local) = entry
                .local
                .as_ref()
                .filter(|local| **local != being_replaced())
            else {
                continue;
            };
            // The scan also leaves out what it cannot read or synchronize.
            if !present.contains(path.as_str()) && is_gone(&sync_path_for(sync_root, path)?).await {
                missing.push((path, entry, local));
            }
        }
        missing.sort_by_key(|(path, _, _)| path.as_str());

        let renamed = found
            .iter()
            .filter(|found| same_folder && !tree.contains_key(&found.path))
            .find_map(|found| {
                let (from, _, _) = missing.iter().find(|(_, entry, recorded)| {
                    (entry.item.item_type == ItemType::Dir) == found.is_dir
                        && is_same_inode(recorded, &found.record, found.is_dir)
                })?;
                Some(LocalEvent::Move {
                    from: from.to_string(),
                    to: found.path.clone(),
                })
            });
        if let Some(event) = renamed {
            // A renamed folder takes its content along, so look again.
            eprintln!("[yadiskd] found offline change: {event:?}");
            mirror_local_event_to_cache(sync_root, cache_root, &event).await?;
            engine.ingest_local_event(event).await?;
            continue;
        }

        let some_files_left = tree
            .iter()
            .any(|(path, entry)| entry.local.is_some() && present.contains(path.as_str()));
        if same_folder && some_files_left {
            for (path, _, _) in missing.iter().rev() {
                let event = LocalEvent::Delete {
                    path: path.to_string(),
                };
                eprintln!("[yadiskd] found offline change: {event:?}");
                mirror_local_event_to_cache(sync_root, cache_root, &event).await?;
                engine.ingest_local_event(event).await?;
            }
        }
        for path in found.iter().filter(|found| !tree.contains_key(&found.path)) {
            if history.awaits_removal(&sync_path_for(sync_root, &path.path)?) {
                continue;
            }
            eprintln!("[yadiskd] found offline change: new {}", path.path);
            if let Err(err) = ingest_untracked_path(engine, sync_root, cache_root, path).await {
                eprintln!("[yadiskd] local ingest error: {}: {err}", path.path);
            }
        }
        break;
    }
    engine.set_sync_meta(SYNC_ROOT_KEY, &identity).await?;
    Ok(())
}

/// Looks for files the watcher did not report. A path is taken over only if two
/// passes in a row find it, because its event may still be on the way.
async fn ingest_missed_paths(
    engine: &SyncEngine,
    sync_root: &Path,
    cache_root: &Path,
    remote_root: &str,
    history: &mut MaterializeHistory,
) -> anyhow::Result<()> {
    history.passes_since_scan += 1;
    let seen_before = std::mem::take(&mut history.untracked);
    if seen_before.is_empty() && history.passes_since_scan < RESCAN_PASSES {
        return Ok(());
    }
    history.passes_since_scan = 0;
    let (found, _) = scan_local_paths(sync_root, sync_root, remote_root).await?;
    let tree = indexed_tree(engine, remote_root, remote_root).await?;
    for path in found.iter().filter(|found| !tree.contains_key(&found.path)) {
        // Files deleted in the cloud wait here to be moved to the trash.
        let local = sync_path_for(sync_root, &path.path)?;
        if history.awaits_removal(&local) {
            continue;
        }
        let age = unix_nanos(Ok(std::time::SystemTime::now())) - path.record.modified_ns;
        if !path.is_dir && (0..LOCAL_EDIT_SETTLE.as_nanos() as i64).contains(&age) {
            // Possibly still being written.
            continue;
        }
        if !seen_before.contains(&path.path) {
            history.untracked.insert(path.path.clone());
            continue;
        }
        eprintln!("[yadiskd] found unreported local file: {}", path.path);
        if let Err(err) = ingest_untracked_path(engine, sync_root, cache_root, path).await {
            eprintln!("[yadiskd] local ingest error: {}: {err}", path.path);
        }
    }
    Ok(())
}
