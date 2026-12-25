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
    /// Whether the folder is meant to be a mount. A plain one is then only kept
    /// until everything in it is in the cloud.
    pub uses_mount: bool,
    /// Held shared while the daemon works with files in the folder.
    access: tokio::sync::RwLock<()>,
    /// Whether the folder matches the index apart from reported changes.
    in_sync: AtomicBool,
    events_enabled: AtomicBool,
    /// Events that are received but not handled yet.
    events_waiting: std::sync::atomic::AtomicUsize,
    /// Local changes are only found by scans.
    is_unwatched: AtomicBool,
    /// Some files of the cloud cannot be put into the folder.
    is_incomplete: AtomicBool,
    /// Whether the cloud was read completely since the start or the sign-in.
    is_listed: AtomicBool,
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
            uses_mount: false,
            access: tokio::sync::RwLock::new(()),
            in_sync: AtomicBool::new(false),
            events_enabled: AtomicBool::new(false),
            events_waiting: std::sync::atomic::AtomicUsize::new(0),
            is_unwatched: AtomicBool::new(false),
            is_incomplete: AtomicBool::new(false),
            is_listed: AtomicBool::new(false),
            mount_seen: std::sync::Mutex::new(std::time::Instant::now()),
            generation: AtomicU64::new(0),
        }
    }

    pub fn with_mount(mut self, uses_mount: bool) -> Self {
        self.uses_mount = uses_mount;
        self
    }

    /// Must be held while files of the current account change.
    pub async fn use_files(&self) -> tokio::sync::RwLockReadGuard<'_, ()> {
        self.access.read().await
    }

    /// Whether the user sees an empty folder although there should be a mount.
    pub fn misses_mount(&self) -> bool {
        self.uses_mount
            && !is_fuse_mounted(&self.sync_root)
            && !has_files(&self.sync_root)
            && self.mount_seen.lock().expect("mount mutex poisoned").elapsed() >= MOUNT_GRACE
    }

    /// Makes the next pass start with a full scan.
    fn reset(&self) {
        self.events_enabled.store(false, Ordering::SeqCst);
        self.in_sync.store(false, Ordering::SeqCst);
    }

    /// Makes the next pass start with a full scan, which also finds deleted and
    /// renamed files. Events still count.
    fn rescan(&self) {
        self.in_sync.store(false, Ordering::SeqCst);
    }

    /// Whether a mount serves the folder or is about to.
    async fn belongs_to_mount(&self, engine: &SyncEngine) -> Result<bool, EngineError> {
        if is_fuse_mounted(&self.sync_root) {
            *self.mount_seen.lock().expect("mount mutex poisoned") = std::time::Instant::now();
            return Ok(true);
        }
        // Files are there from the time before the mount, or somebody put them
        // there while it was missing. They have to be uploaded first.
        if self.uses_mount && !has_files(&self.sync_root) {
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
        let is_empty = !has_files(&self.sync_root);
        let expected = engine.sync_meta(MOUNT_KEY).await?.as_deref() == Some("1");
        // Without a token nothing changes here before the check below.
        let nothing_to_check = expected || self.uses_mount && is_empty;
        if !nothing_to_check && engine.has_token() && !self.in_sync.load(Ordering::SeqCst) {
            anyhow::bail!("the folder is still being synchronized");
        }
        let (found, skipped) =
            scan_local_paths(&self.sync_root, &self.sync_root, &self.remote_root).await?;
        if let Some(path) = skipped.first() {
            anyhow::bail!("cannot be synchronized: {}", path.display());
        }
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
        let present: HashSet<i64> = synced.iter().map(|(id, _)| *id).collect();
        for entry in tree.values() {
            if entry.local.is_some() && !present.contains(&entry.item.id) {
                engine.forget_local_file(entry.item.id).await?;
            }
        }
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
            return self.switch_account_of_mount(engine).await;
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

    /// With a mount the files are only in the cache.
    async fn switch_account_of_mount(&self, engine: &SyncEngine) -> anyhow::Result<PathBuf> {
        if engine.is_working() {
            anyhow::bail!("the folder is being synchronized, try again later");
        }
        let staging = self.cache_root.join(FUSE_STAGING_DIR);
        // Backup files of editors never leave the computer anyway.
        let has_unsaved = leftovers(&staging).iter().any(|left| {
            left.path.as_deref().is_none_or(|path| {
                let name = path.rsplit('/').next().unwrap_or(path);
                !name.is_empty() && !is_ignored_temporary_name(name)
            })
        });
        if has_unsaved {
            anyhow::bail!(
                "close the files you are editing, unsaved changes are in {}",
                staging.display()
            );
        }
        let kept = free_name_next_to(&self.sync_root)?;
        let cached = self.cache_root.join("disk:");
        if cached.is_dir() {
            move_folder(&cached, &kept)
                .await
                .context("failed to move the files of the previous account")?;
        } else {
            tokio::fs::create_dir(&kept).await?;
        }
        engine.start_over_with_current_account().await?;
        Ok(kept)
    }
}

/// Whether there is anything in the folder that belongs to the user.
fn has_files(folder: &Path) -> bool {
    std::fs::read_dir(folder).is_ok_and(|mut entries| {
        entries.any(|entry| {
            entry.is_ok_and(|entry| {
                entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| !is_ignored_temporary_name(name))
            })
        })
    })
}

/// Moves a folder, also to another file system.
async fn move_folder(from: &Path, to: &Path) -> anyhow::Result<()> {
    match tokio::fs::rename(from, to).await {
        Err(err) if err.kind() == std::io::ErrorKind::CrossesDevices => {}
        result => return Ok(result?),
    }
    let copied = tokio::process::Command::new("cp")
        .arg("-a")
        .args(["--", "."])
        .arg(to)
        .current_dir(from)
        .status();
    tokio::fs::create_dir(to).await?;
    anyhow::ensure!(copied.await?.success(), "failed to copy {}", from.display());
    Ok(tokio::fs::remove_dir_all(from).await?)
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
        .is_ok_and(|mounts| is_mounted_in(&mounts, &real_mount_path(path)))
}

/// The path as the kernel spells it. Does not look at the last folder itself:
/// that fails if its mount has crashed.
fn real_mount_path(path: &Path) -> PathBuf {
    let mut path = path.to_path_buf();
    for _ in 0..40 {
        let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
            break;
        };
        let real = parent
            .canonicalize()
            .unwrap_or_else(|_| parent.to_path_buf())
            .join(name);
        match std::fs::read_link(&real) {
            Ok(target) => path = real.with_file_name("").join(target),
            Err(_) => return real,
        }
    }
    path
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
