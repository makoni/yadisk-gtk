/// How long the daemon waits for a FUSE mount that is expected but not there
/// before it fills the folder itself.
const MOUNT_GRACE: Duration = Duration::from_secs(30);
const MOUNT_KEY: &str = "sync_root_mounted";

/// The sync folder is filled either by the daemon or by a FUSE mount on top of
/// it, never by both: the mount shows the same index the daemon writes.
pub struct SyncFolder {
    pub sync_root: PathBuf,
    pub cache_root: PathBuf,
    pub remote_root: String,
    /// Held shared while the daemon works with files in the folder.
    access: tokio::sync::RwLock<()>,
    /// Whether the folder matches the index apart from reported changes.
    in_sync: AtomicBool,
    events_enabled: AtomicBool,
    mount_seen: std::sync::Mutex<std::time::Instant>,
    /// Grows when another folder takes the place of the watched one.
    generation: AtomicU64,
}

impl Default for SyncFolder {
    fn default() -> Self {
        Self::new(PathBuf::new(), PathBuf::new(), String::new())
    }
}

impl SyncFolder {
    pub fn new(sync_root: PathBuf, cache_root: PathBuf, remote_root: String) -> Self {
        Self {
            sync_root,
            cache_root,
            remote_root,
            access: tokio::sync::RwLock::new(()),
            in_sync: AtomicBool::new(false),
            events_enabled: AtomicBool::new(false),
            mount_seen: std::sync::Mutex::new(std::time::Instant::now()),
            generation: AtomicU64::new(0),
        }
    }

    /// Makes the next pass start with a full scan.
    fn reset(&self) {
        self.events_enabled.store(false, Ordering::SeqCst);
        self.in_sync.store(false, Ordering::SeqCst);
    }

    /// Whether a mount serves the folder or is about to.
    async fn belongs_to_mount(&self, engine: &SyncEngine) -> Result<bool, EngineError> {
        if is_fuse_mounted(&self.sync_root) {
            *self.mount_seen.lock().expect("mount mutex poisoned") = std::time::Instant::now();
            return Ok(true);
        }
        if engine.sync_meta(MOUNT_KEY).await?.as_deref() != Some("1") {
            return Ok(false);
        }
        let seen = *self.mount_seen.lock().expect("mount mutex poisoned");
        if seen.elapsed() < MOUNT_GRACE {
            return Ok(true);
        }
        eprintln!("[yadiskd] the FUSE mount is gone, using a plain folder again");
        engine.set_sync_meta(MOUNT_KEY, "0").await?;
        Ok(false)
    }

    /// Empties the folder for a mount. Refuses if anything in it is not in the
    /// cloud yet: a mount would hide it.
    pub async fn prepare_for_mount(&self, engine: &SyncEngine) -> anyhow::Result<()> {
        let _access = self.access.write().await;
        if is_fuse_mounted(&self.sync_root) {
            anyhow::bail!("already mounted");
        }
        let expected = engine.sync_meta(MOUNT_KEY).await?.as_deref() == Some("1");
        // Without a token nothing changes here before the check below.
        if !expected && engine.has_token() && !self.in_sync.load(Ordering::SeqCst) {
            anyhow::bail!("the folder is still being synchronized");
        }
        let found = scan_local_paths(&self.sync_root, &self.sync_root, &self.remote_root).await?;
        let tree = indexed_tree(engine, &self.remote_root, &self.remote_root).await?;
        let mut synced = Vec::with_capacity(found.len());
        for found in found {
            match tree.get(&found.path) {
                Some(entry) if is_in_cloud(entry, &found) => synced.push((entry.item.id, found)),
                _ => anyhow::bail!("not uploaded yet: {}", found.path),
            }
        }

        // From here on a missing file must not be taken for a deleted one.
        self.reset();
        engine.set_sync_meta(MOUNT_KEY, "1").await?;
        engine.flush_index().await?;
        *self.mount_seen.lock().expect("mount mutex poisoned") = std::time::Instant::now();
        for (item_id, found) in synced.iter().rev() {
            let local = sync_path_for(&self.sync_root, &found.path)?;
            if found.is_dir {
                engine.forget_local_file(*item_id).await?;
                // Fails if the user keeps temporary files there.
                let _ = tokio::fs::remove_dir(&local).await;
                continue;
            }
            let meta = tokio::fs::symlink_metadata(&local).await?;
            if local_file_record(&meta, None) != found.record {
                anyhow::bail!("changed meanwhile: {}", found.path);
            }
            engine.forget_local_file(*item_id).await?;
            tokio::fs::remove_file(&local).await?;
        }
        Ok(())
    }

    /// Starts over with the account the user is signed in to. The files of the
    /// previous one stay on the computer in a folder next to the synced one,
    /// whose path is returned.
    pub async fn switch_account(&self, engine: &SyncEngine) -> anyhow::Result<PathBuf> {
        let _access = self.access.write().await;
        if engine.auth_status() != AuthStatus::OtherAccount {
            anyhow::bail!("the account has not changed");
        }
        if self.belongs_to_mount(engine).await? {
            anyhow::bail!("stop yadisk-fuse.service first and wait half a minute");
        }
        if engine.is_working() || !self.in_sync.load(Ordering::SeqCst) {
            anyhow::bail!("the folder is being synchronized, try again later");
        }
        let tree = indexed_tree(engine, &self.remote_root, &self.remote_root).await?;
        for (path, entry) in &tree {
            // Otherwise the only copy of the change may be in the cache.
            if entry.dirty
                && entry.item.item_type == ItemType::File
                && !sync_path_for(&self.sync_root, path)?.exists()
            {
                anyhow::bail!("{path} is not in the folder yet, try again later");
            }
        }

        let kept = free_name_next_to(&self.sync_root)?;
        self.reset();
        tokio::fs::rename(&self.sync_root, &kept)
            .await
            .context("failed to move the folder of the previous account")?;
        tokio::fs::create_dir(&self.sync_root).await?;
        self.generation.fetch_add(1, Ordering::SeqCst);
        for (path, entry) in &tree {
            // Empty placeholders would look like lost files.
            let local = sync_path_for(&kept, path)?;
            if entry.item.item_type == ItemType::File
                && entry.state == Some(FileState::CloudOnly)
                && !entry.dirty
                && entry.item.size != Some(0)
                && tokio::fs::symlink_metadata(&local)
                    .await
                    .is_ok_and(|meta| meta.is_file() && meta.len() == 0)
            {
                let _ = tokio::fs::remove_file(&local).await;
            }
        }
        // Only copies: everything not uploaded is in the folder.
        match tokio::fs::remove_dir_all(self.cache_root.join("disk:")).await {
            Err(err) if err.kind() != std::io::ErrorKind::NotFound => {
                return Err(err).context("failed to clear the cache");
            }
            _ => {}
        }
        engine.start_over_with_current_account().await?;
        Ok(kept)
    }
}

fn free_name_next_to(folder: &Path) -> anyhow::Result<PathBuf> {
    let name = folder
        .file_name()
        .context("the sync folder has no name")?
        .to_string_lossy();
    (1..1000)
        .map(|number| match number {
            1 => format!("{name} (previous account)"),
            _ => format!("{name} (previous account {number})"),
        })
        .map(|name| folder.with_file_name(name))
        .find(|path| path.symlink_metadata().is_err())
        .context("no free name for the folder of the previous account")
}

/// Whether nothing is lost by removing the local copy.
fn is_in_cloud(entry: &TreeEntry, found: &ScannedPath) -> bool {
    if entry.dirty || (entry.item.item_type == ItemType::Dir) != found.is_dir {
        return false;
    }
    let Some(record) = &entry.local else {
        return false;
    };
    found.is_dir
        || record.size == found.record.size
            && record.modified_ns == found.record.modified_ns
            && match &record.hash {
                Some(hash) => entry.item.last_synced_hash.as_ref() == Some(hash),
                None => record.size == 0,
            }
}

pub(crate) fn is_fuse_mounted(path: &Path) -> bool {
    std::fs::read_to_string("/proc/self/mountinfo")
        .is_ok_and(|mounts| is_mounted_in(&mounts, path))
}

fn is_mounted_in(mountinfo: &str, path: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let on_top = mountinfo.lines().rev().find_map(|line| {
        let mountpoint = line.split(' ').nth(4)?;
        (unescape_mount_path(mountpoint) == path.as_os_str().as_bytes()).then_some(line)
    });
    on_top
        .and_then(|line| line.split_once(" - "))
        .is_some_and(|(_, source)| source.split(' ').nth(1) == Some(FUSE_MOUNT_NAME))
}

/// The kernel writes spaces and some other characters as `\040`.
fn unescape_mount_path(value: &str) -> Vec<u8> {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        let code = (bytes[at] == b'\\')
            .then(|| value.get(at + 1..at + 4))
            .flatten()
            .and_then(|digits| u8::from_str_radix(digits, 8).ok());
        out.push(code.unwrap_or(bytes[at]));
        at += if code.is_some() { 4 } else { 1 };
    }
    out
}
