use std::collections::{BTreeMap, HashMap};
use std::ffi::OsStr;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fuser::{
    BsdFileFlags, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags, Generation,
    INodeNo, LockOwner, OpenFlags, RenameFlags, ReplyAttr, ReplyCreate, ReplyData, ReplyDirectory,
    ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite, ReplyXattr, Request, TimeOrNow,
};
use tokio::runtime::Runtime;
use yadisk_integrations::ids::FUSE_STAGING_DIR;
use yadiskd::sync::index::{FileState, IndexStore, ItemType, TreeEntry};
use yadiskd::sync::paths::{MAX_NAME_BYTES, cache_path_for, is_ignored_temporary_name};
use yadiskd::sync::staging;

use crate::inodes::{InodeMap, ROOT_INODE};

pub const XATTR_STATE: &str = "user.yadisk.state";

const TTL: Duration = Duration::from_secs(1);
const STATE_POLL: Duration = Duration::from_secs(1);
const RETRY_INTERVAL: Duration = Duration::from_secs(10);
/// A download may take this long plus the time a slow connection needs.
const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(30);
const SLOW_BYTES_PER_SEC: u64 = 100 * 1024;
const DOWNLOAD_REQUESTS: u32 = 3;

type Result<T> = std::result::Result<T, Errno>;

/// The daemon as seen from the mount. Paths are spelled as in the index.
pub trait Daemon: Send + Sync + 'static {
    fn download(&self, path: &str) -> anyhow::Result<()>;
    fn commit_file(&self, path: &str, staged: &Path, base: Option<&str>) -> anyhow::Result<()>;
    fn make_directory(&self, path: &str) -> anyhow::Result<()>;
    fn remove(&self, path: &str) -> anyhow::Result<()>;
    fn rename(&self, from: &str, to: &str) -> anyhow::Result<()>;
}

/// Wakes readers that wait for a download.
#[derive(Default)]
pub struct StateChanges {
    lock: Mutex<()>,
    changed: Condvar,
}

impl StateChanges {
    pub fn notify(&self) {
        self.changed.notify_all();
    }

    fn wait(&self) {
        let _ = self.changed.wait_timeout(lock(&self.lock), STATE_POLL);
    }
}

/// New content on its way to the daemon.
struct Staged {
    path: PathBuf,
    /// The daemon did not take it, so this is the only copy.
    keep: bool,
}

impl Drop for Staged {
    fn drop(&mut self) {
        if !self.keep {
            staging::remove_note(&self.path);
        }
        if self.keep {
            eprintln!(
                "[yadisk-fuse] unsaved changes are kept in {}",
                self.path.display()
            );
        } else {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Content of a file in use. Readers keep the version they started with.
#[derive(Default)]
struct Content {
    file: Option<Arc<File>>,
    staged: Option<Staged>,
    dirty: bool,
    /// Hash of the version the content is based on. Not known while
    /// that version is being uploaded, then found out by the next change.
    base: Option<String>,
}

/// What can be told about a file without waiting for whoever changes or saves it.
#[derive(Clone, Default)]
struct View {
    file: Option<Arc<File>>,
    staged: Option<PathBuf>,
}

#[derive(Default)]
struct OpenContent {
    content: Mutex<Content>,
    view: Mutex<View>,
}

impl OpenContent {
    fn lock(&self) -> ContentGuard<'_> {
        ContentGuard {
            content: lock(&self.content),
            view: &self.view,
        }
    }

    fn view(&self) -> View {
        lock(&self.view).clone()
    }
}

/// Publishes the view when the changes are done.
struct ContentGuard<'a> {
    content: MutexGuard<'a, Content>,
    view: &'a Mutex<View>,
}

impl ContentGuard<'_> {
    fn publish(&self) {
        *lock(self.view) = View {
            file: self.content.file.clone(),
            staged: self
                .content
                .staged
                .as_ref()
                .map(|staged| staged.path.clone()),
        };
    }
}

impl std::ops::Deref for ContentGuard<'_> {
    type Target = Content;

    fn deref(&self) -> &Content {
        &self.content
    }
}

impl std::ops::DerefMut for ContentGuard<'_> {
    fn deref_mut(&mut self) -> &mut Content {
        &mut self.content
    }
}

impl Drop for ContentGuard<'_> {
    fn drop(&mut self) {
        self.publish();
    }
}

struct OpenFile {
    opens: u32,
    /// How many of them may change the file.
    writers: u32,
    content: Arc<OpenContent>,
}

type Listing = Vec<(u64, FileType, String)>;

struct Mounted {
    index: IndexStore,
    runtime: tokio::runtime::Handle,
    cache_root: PathBuf,
    daemon: Box<dyn Daemon>,
    changes: Arc<StateChanges>,
    next_id: AtomicU64,
    inodes: Mutex<InodeMap>,
    /// By inode. Every entry holds a reference to its inode. An entry nobody has
    /// open holds content that is not handed over yet.
    files: Mutex<HashMap<u64, OpenFile>>,
    listings: Mutex<HashMap<u64, Arc<Listing>>>,
    /// Paths change only under the write lock.
    structure: RwLock<()>,
}

pub struct YadiskFs {
    mounted: Arc<Mounted>,
    runtime: Option<Runtime>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // A panic in one request must not break all later ones.
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn io_error(err: std::io::Error) -> Errno {
    Errno::from_i32(err.raw_os_error().unwrap_or(libc::EIO))
}

/// The path of something that is about to get this name.
fn new_child_path(parent: &str, name: &OsStr) -> Result<String> {
    if name.len() > MAX_NAME_BYTES {
        return Err(Errno::ENAMETOOLONG);
    }
    child_path(parent, name)
}

fn child_path(parent: &str, name: &OsStr) -> Result<String> {
    // The cloud stores names as text.
    let name = name.to_str().ok_or(Errno::EILSEQ)?;
    Ok(format!("{parent}/{name}"))
}

fn leaf_name(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

fn unix_time(seconds: Option<i64>) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(seconds.unwrap_or(0).max(0) as u64)
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs() as i64)
}

fn attributes(ino: u64, kind: FileType, size: u64, modified: SystemTime) -> FileAttr {
    let is_dir = kind == FileType::Directory;
    FileAttr {
        ino: INodeNo(ino),
        size,
        blocks: size.div_ceil(512),
        atime: modified,
        mtime: modified,
        ctime: modified,
        crtime: modified,
        kind,
        perm: if is_dir { 0o755 } else { 0o644 },
        nlink: if is_dir { 2 } else { 1 },
        // SAFETY: these calls have no preconditions.
        uid: unsafe { libc::geteuid() },
        gid: unsafe { libc::getegid() },
        rdev: 0,
        flags: 0,
        blksize: 4096,
    }
}

fn is_dir(entry: &TreeEntry) -> bool {
    entry.item.item_type == ItemType::Dir
}

fn state_name(entry: &TreeEntry) -> &'static str {
    match entry.state {
        Some(FileState::Cached) => "cached",
        Some(FileState::Syncing) => "syncing",
        Some(FileState::Error) => "error",
        Some(FileState::CloudOnly) | None => "cloud_only",
    }
}

/// Returns the hash the cloud has for the same content.
fn copy_and_hash(mut source: &File, target: &mut impl Write) -> std::io::Result<String> {
    source.seek(SeekFrom::Start(0))?;
    let mut hash = md5::Context::new();
    let mut buffer = vec![0; 256 * 1024];
    loop {
        match source.read(&mut buffer) {
            Ok(0) => return Ok(format!("{:x}", hash.finalize())),
            Ok(read) => {
                hash.consume(&buffer[..read]);
                target.write_all(&buffer[..read])?;
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
}

/// The version a change to the current content is based on. While an earlier
/// change is still being uploaded, its version is not known yet.
fn base_version(entry: &TreeEntry) -> Option<String> {
    entry.item.last_synced_hash.clone().filter(|_| !entry.dirty)
}

impl Mounted {
    fn path(&self, ino: u64) -> Result<String> {
        lock(&self.inodes).path(ino).ok_or(Errno::ENOENT)
    }

    fn entry(&self, path: &str) -> Result<Option<TreeEntry>> {
        self.runtime
            .block_on(self.index.get_visible_entry(path))
            .map_err(|_| Errno::EIO)
    }

    fn cached(&self, entry: &TreeEntry) -> Option<PathBuf> {
        if !entry.dirty && entry.state != Some(FileState::Cached) {
            return None;
        }
        cache_path_for(&self.cache_root, &entry.item.path)
            .ok()
            .filter(|path| path.is_file())
    }

    /// The version the user replaces without having opened it.
    fn current_version(&self, entry: &TreeEntry) -> Option<String> {
        if entry.dirty {
            let file = File::open(self.cached(entry)?).ok()?;
            return copy_and_hash(&file, &mut std::io::sink()).ok();
        }
        let item = &entry.item;
        item.last_synced_hash.clone().or_else(|| item.hash.clone())
    }

    fn content(&self, ino: u64) -> Option<Arc<OpenContent>> {
        lock(&self.files)
            .get(&ino)
            .map(|file| Arc::clone(&file.content))
    }

    /// Attributes of content that is newer than the index.
    fn staged_attributes(&self, ino: u64) -> Option<FileAttr> {
        let view = self.content(ino)?.view();
        view.staged?;
        let meta = view.file?.metadata().ok()?;
        let modified = meta.modified().unwrap_or(UNIX_EPOCH);
        Some(attributes(ino, FileType::RegularFile, meta.len(), modified))
    }

    /// Attributes that fit to what a reader gets, which may be an older version.
    fn attributes_in_use(&self, ino: u64, entry: &TreeEntry) -> FileAttr {
        let mut attr = self.entry_attributes(ino, entry);
        let file = self.content(ino).and_then(|content| content.view().file);
        if let Some(meta) = file.and_then(|file| file.metadata().ok()) {
            attr.size = meta.len();
            attr.blocks = attr.size.div_ceil(512);
        }
        attr
    }

    /// Lets files that are opened from now on have the current version, while
    /// whoever reads an older one can finish. A file open for writing stays as it
    /// is: saving it finds out that there is another version.
    fn leave_old_version(&self, path: &str, entry: &TreeEntry) {
        let Some(ino) = lock(&self.inodes).find(path) else {
            return;
        };
        let content = match lock(&self.files).get(&ino) {
            Some(file) if file.writers == 0 => Arc::clone(&file.content),
            _ => return,
        };
        let view = content.view();
        let (Some(file), None) = (view.file, view.staged) else {
            return;
        };
        let is_current = match self.cached(entry) {
            Some(cached) => match (std::fs::metadata(cached), file.metadata()) {
                (Ok(cached), Ok(used)) => cached.ino() == used.ino() && cached.dev() == used.dev(),
                _ => true,
            },
            None => match content.content.try_lock() {
                Ok(content) => content.base.is_some() && content.base == entry.item.hash,
                Err(_) => true,
            },
        };
        if !is_current {
            self.detach(path);
        }
    }

    fn entry_attributes(&self, ino: u64, entry: &TreeEntry) -> FileAttr {
        if is_dir(entry) {
            return attributes(ino, FileType::Directory, 0, unix_time(entry.item.modified));
        }
        let mut size = entry.item.size.unwrap_or(0).max(0) as u64;
        let mut modified = unix_time(entry.item.modified);
        if let Some(meta) = self
            .cached(entry)
            .and_then(|path| std::fs::metadata(path).ok())
        {
            size = meta.len();
            if entry.dirty || entry.item.modified.is_none() {
                modified = meta.modified().unwrap_or(modified);
            }
        }
        attributes(ino, FileType::RegularFile, size, modified)
    }

    fn attributes_of(&self, ino: u64) -> Result<FileAttr> {
        if let Some(attr) = self.staged_attributes(ino) {
            return Ok(attr);
        }
        if ino == ROOT_INODE {
            return Ok(attributes(ino, FileType::Directory, 0, UNIX_EPOCH));
        }
        if let Some(entry) = self.path(ino).ok().and_then(|path| self.entry(&path).ok()?) {
            return Ok(self.attributes_in_use(ino, &entry));
        }
        // Deleted, but still open.
        let content = self.content(ino).ok_or(Errno::ENOENT)?;
        let meta = content.view().file.ok_or(Errno::ENOENT)?.metadata();
        let meta = meta.map_err(io_error)?;
        let modified = meta.modified().unwrap_or(UNIX_EPOCH);
        Ok(attributes(ino, FileType::RegularFile, meta.len(), modified))
    }

    /// Finds a path and keeps its inode for the kernel.
    fn lookup(&self, path: &str) -> Result<FileAttr> {
        let staged = lock(&self.inodes).find(path);
        let attr = match staged.and_then(|ino| self.staged_attributes(ino)) {
            Some(attr) => attr,
            None => {
                let entry = self.entry(path)?.ok_or(Errno::ENOENT)?;
                self.leave_old_version(path, &entry);
                let ino = lock(&self.inodes).number_for(path);
                self.attributes_in_use(ino, &entry)
            }
        };
        lock(&self.inodes).acquire(path);
        Ok(attr)
    }

    /// Files with staged content that the index does not know, below a folder.
    fn unknown_files(&self, dir: &str) -> Vec<(u64, String)> {
        let candidates: Vec<(u64, Arc<OpenContent>)> = lock(&self.files)
            .iter()
            .map(|(ino, file)| (*ino, Arc::clone(&file.content)))
            .collect();
        candidates
            .into_iter()
            .filter(|(_, content)| content.view().staged.is_some())
            .filter_map(|(ino, _)| {
                let path = self.path(ino).ok()?;
                let (parent, name) = path.rsplit_once('/')?;
                (parent == dir).then(|| (ino, name.to_string()))
            })
            .collect()
    }

    fn children(&self, dir: &str) -> Result<BTreeMap<String, (u64, FileType)>> {
        let entries = self
            .runtime
            .block_on(self.index.list_children(dir))
            .map_err(|_| Errno::EIO)?;
        let mut children = BTreeMap::new();
        let mut inodes = lock(&self.inodes);
        for entry in entries {
            let kind = if is_dir(&entry) {
                FileType::Directory
            } else {
                FileType::RegularFile
            };
            let ino = inodes.number_for(&entry.item.path);
            children.insert(leaf_name(&entry.item.path).to_string(), (ino, kind));
        }
        drop(inodes);
        for (ino, name) in self.unknown_files(dir) {
            children.insert(name, (ino, FileType::RegularFile));
        }
        Ok(children)
    }

    fn list(&self, ino: u64) -> Result<Listing> {
        let path = self.path(ino)?;
        let parent = match path.rsplit_once('/') {
            Some((parent, _)) if ino != ROOT_INODE => lock(&self.inodes).number_for(parent),
            _ => ROOT_INODE,
        };
        let mut listing = vec![
            (ino, FileType::Directory, ".".to_string()),
            (parent, FileType::Directory, "..".to_string()),
        ];
        let children = self.children(&path)?;
        listing.extend(
            children
                .into_iter()
                .map(|(name, (ino, kind))| (ino, kind, name)),
        );
        Ok(listing)
    }

    /// Waits until the current version is in the cache.
    fn fetch(&self, path: &str) -> Result<(PathBuf, Option<String>)> {
        let mut requests = 0;
        let mut deadline = None;
        loop {
            let entry = self.entry(path)?.ok_or(Errno::ENOENT)?;
            if is_dir(&entry) {
                return Err(Errno::EISDIR);
            }
            if let Some(cached) = self.cached(&entry) {
                return Ok((cached, base_version(&entry)));
            }
            let in_transfer = entry.state == Some(FileState::Syncing) && !entry.dirty;
            if !in_transfer {
                if requests > 0 && entry.state == Some(FileState::Error)
                    || requests == DOWNLOAD_REQUESTS
                {
                    eprintln!("[yadisk-fuse] cannot download {path}");
                    return Err(Errno::EIO);
                }
                requests += 1;
                self.daemon.download(path).map_err(|err| {
                    eprintln!("[yadisk-fuse] cannot request {path}: {err:#}");
                    Errno::EIO
                })?;
                continue;
            }
            let size = entry.item.size.unwrap_or(0).max(0) as u64;
            let deadline = *deadline.get_or_insert_with(|| {
                Instant::now() + DOWNLOAD_TIMEOUT + Duration::from_secs(size / SLOW_BYTES_PER_SEC)
            });
            if Instant::now() >= deadline {
                eprintln!("[yadisk-fuse] download takes too long: {path}");
                return Err(Errno::ETIMEDOUT);
            }
            self.changes.wait();
        }
    }

    /// Opens the content for reading if that has not happened yet. The lock is
    /// not held while waiting for a download.
    fn load(&self, ino: u64, content: &OpenContent) -> Result<()> {
        if content.lock().file.is_some() {
            return Ok(());
        }
        let path = self.path(ino)?;
        let (file, base) = loop {
            let (cached, base) = self.fetch(&path)?;
            match File::open(cached) {
                // Removed from the cache or replaced a moment ago.
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                result => break (result.map_err(io_error)?, base),
            }
        };
        let _ = self
            .runtime
            .block_on(self.index.touch_accessed_by_path(&path, now_unix()));
        let mut content = content.lock();
        if content.file.is_none() {
            content.file = Some(Arc::new(file));
            content.base = base;
        }
        Ok(())
    }

    /// Gives the file a private copy that can be changed.
    fn stage(&self, ino: u64, content: &mut ContentGuard<'_>) -> Result<()> {
        if let Some(staged) = &content.staged {
            if !staged.keep || staged.path.exists() {
                return Ok(());
            }
            // The daemon has taken the file although its answer did not arrive,
            // so the open file is in the cache now and must not be changed.
            content.staged = None;
            content.base = None;
        }
        let staging = self.cache_root.join(FUSE_STAGING_DIR);
        std::fs::create_dir_all(&staging).map_err(io_error)?;
        // Names may be taken by what an earlier process with this number left.
        let (path, mut copy) = loop {
            let path = staging.join(format!(
                "{}-{}",
                std::process::id(),
                self.next_id.fetch_add(1, Ordering::Relaxed)
            ));
            match OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&path)
            {
                Ok(copy) => break (path, copy),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(err) => return Err(io_error(err)),
            }
        };
        let staged = Staged { path, keep: false };
        if let Some(source) = content.file.clone() {
            if content.base.is_some() {
                let mut source = &*source;
                source.seek(SeekFrom::Start(0)).map_err(io_error)?;
                std::io::copy(&mut source, &mut copy).map_err(io_error)?;
            } else {
                content.base = Some(copy_and_hash(&source, &mut copy).map_err(io_error)?);
            }
        }
        staging::write_note(&staged.path, self.path(ino).ok().as_deref()).map_err(io_error)?;
        content.file = Some(Arc::new(copy));
        content.staged = Some(staged);
        // Before the caller goes on, and maybe waits for the daemon.
        content.publish();
        Ok(())
    }

    fn open(&self, ino: u64, writable: bool) -> Arc<OpenContent> {
        let mut files = lock(&self.files);
        let file = files.entry(ino).or_insert_with(|| {
            lock(&self.inodes).acquire_number(ino);
            OpenFile {
                opens: 0,
                writers: 0,
                content: Arc::default(),
            }
        });
        file.opens += 1;
        file.writers += u32::from(writable);
        Arc::clone(&file.content)
    }

    fn close(&self, ino: u64, writable: bool) -> Result<()> {
        let committed = self.commit(ino);
        self.close_unused(ino, writable);
        committed
    }

    fn forget_if_done(&self, ino: u64) {
        let Some(content) = self.content(ino) else {
            return;
        };
        if self.path(ino).is_ok() && content.view().staged.is_some() {
            return;
        }
        let mut files = lock(&self.files);
        if files.get(&ino).is_some_and(|file| file.opens == 0) {
            files.remove(&ino);
            drop(files);
            lock(&self.inodes).release(ino, 1);
        }
    }

    fn close_unused(&self, ino: u64, writable: bool) {
        if let Some(file) = lock(&self.files).get_mut(&ino) {
            file.opens = file.opens.saturating_sub(1);
            file.writers = file.writers.saturating_sub(u32::from(writable));
        }
        self.forget_if_done(ino);
    }

    fn commit(&self, ino: u64) -> Result<()> {
        let _structure = self.structure.read();
        self.commit_locked(ino)
    }

    /// Hands changed content over to the daemon.
    fn commit_locked(&self, ino: u64) -> Result<()> {
        let (Some(content), Ok(path)) = (self.content(ino), self.path(ino)) else {
            return Ok(());
        };
        let mut content = content.lock();
        if !content.dirty {
            return Ok(());
        }
        // Temporary files of editors stay local. Often one of them is renamed to
        // the real name a moment later.
        if is_ignored_temporary_name(leaf_name(&path)) && self.entry(&path)?.is_none() {
            return Ok(());
        }
        let base = content.base.clone();
        let Some(staged) = &mut content.staged else {
            return Ok(());
        };
        // It may have arrived although the answer to an earlier attempt did not.
        let has_arrived = |staged: &Staged| staged.keep && !staged.path.exists();
        if !has_arrived(staged)
            && let Err(err) = self
                .daemon
                .commit_file(&path, &staged.path, base.as_deref())
        {
            eprintln!("[yadisk-fuse] cannot save {path}: {err:#}");
            staged.keep = true;
            if !has_arrived(staged) {
                return Err(Errno::EIO);
            }
        }
        // The daemon has moved the file away, only the note is left.
        staged.keep = false;
        content.staged = None;
        content.dirty = false;
        content.base = None;
        Ok(())
    }

    /// Tries again to hand over what could not be saved on close.
    fn retry_unsaved(&self) {
        let closed: Vec<u64> = lock(&self.files)
            .iter()
            .filter(|(_, file)| file.opens == 0)
            .map(|(ino, _)| *ino)
            .collect();
        for ino in closed {
            if self.commit(ino).is_ok() {
                self.forget_if_done(ino);
            }
        }
    }

    fn read(&self, ino: u64, offset: u64, size: u32) -> Result<Vec<u8>> {
        let content = self.content(ino).ok_or(Errno::EBADF)?;
        self.load(ino, &content)?;
        let content = content.lock();
        let file = content.file.as_ref().ok_or(Errno::EIO)?;
        let mut data = vec![0; size as usize];
        let mut filled = 0;
        // Only the end of the file may be shorter than asked for.
        while filled < data.len() {
            match file.read_at(&mut data[filled..], offset + filled as u64) {
                Ok(0) => break,
                Ok(read) => filled += read,
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
                Err(err) => return Err(io_error(err)),
            }
        }
        data.truncate(filled);
        Ok(data)
    }

    fn write(&self, ino: u64, offset: u64, data: &[u8]) -> Result<()> {
        let content = self.content(ino).ok_or(Errno::EBADF)?;
        self.load(ino, &content)?;
        let mut content = content.lock();
        self.stage(ino, &mut content)?;
        content.dirty = true;
        let file = content.file.as_ref().ok_or(Errno::EIO)?;
        file.write_all_at(data, offset).map_err(io_error)
    }

    fn truncate(&self, ino: u64, content: &OpenContent, size: u64) -> Result<()> {
        if size == 0 {
            // The old content is not needed, so do not download it.
            let current = match self.path(ino) {
                Ok(path) => self.entry(&path)?,
                Err(_) => None,
            };
            let mut content = content.lock();
            if content.staged.is_none() {
                if content.base.is_none() {
                    content.base = match (&content.file, &current) {
                        (Some(file), _) => copy_and_hash(file, &mut std::io::sink()).ok(),
                        (None, Some(entry)) => self.current_version(entry),
                        (None, None) => None,
                    };
                }
                content.file = None;
                self.stage(ino, &mut content)?;
            }
        } else {
            self.load(ino, content)?;
        }
        let mut content = content.lock();
        self.stage(ino, &mut content)?;
        content.dirty = true;
        let file = content.file.as_ref().ok_or(Errno::EIO)?;
        file.set_len(size).map_err(io_error)
    }

    fn set_size(&self, ino: u64, size: u64) -> Result<()> {
        let content = self.open(ino, false);
        let result = self.truncate(ino, &content, size);
        let has_writers = lock(&self.files)
            .get(&ino)
            .is_some_and(|file| file.writers > 0);
        if has_writers {
            // They will write more and hand it over on close.
            self.close_unused(ino, false);
            return result;
        }
        result.and(self.close(ino, false))
    }

    fn set_modified(&self, ino: u64, time: TimeOrNow) {
        // The cloud sets the time of uploaded files itself, so this lasts only
        // until the upload.
        let time = match time {
            TimeOrNow::SpecificTime(time) => time,
            TimeOrNow::Now => SystemTime::now(),
        };
        if let Some(content) = self.content(ino) {
            let content = content.lock();
            if content.staged.is_some()
                && let Some(file) = &content.file
            {
                let _ = file.set_modified(time);
            }
        }
    }

    fn exists(&self, path: &str) -> Result<bool> {
        let ino = lock(&self.inodes).find(path);
        Ok(ino.is_some_and(|ino| self.staged_attributes(ino).is_some())
            || self.entry(path)?.is_some())
    }

    fn create(&self, path: &str, exclusive: bool) -> Result<FileAttr> {
        let _structure = self.structure.write();
        if self.exists(path)? {
            if exclusive {
                return Err(Errno::EEXIST);
            }
            let attr = self.lookup(path)?;
            self.open(attr.ino.into(), true);
            return Ok(attr);
        }
        let ino = lock(&self.inodes).number_for(path);
        let content = self.open(ino, true);
        {
            let mut content = content.lock();
            if let Err(err) = self.stage(ino, &mut content) {
                drop(content);
                self.close_unused(ino, true);
                return Err(err);
            }
            content.dirty = true;
        }
        self.lookup(path)
    }

    fn make_directory(&self, path: &str) -> Result<FileAttr> {
        let _structure = self.structure.write();
        if self.exists(path)? {
            return Err(Errno::EEXIST);
        }
        self.daemon
            .make_directory(path)
            .map_err(|err| daemon_error("create folder", path, &err))?;
        self.lookup(path)
    }

    /// Keeps the notes next to staged files up to date after a rename or deletion.
    fn note_targets(&self) {
        let staged: Vec<(u64, PathBuf)> = lock(&self.files)
            .iter()
            .filter_map(|(ino, file)| Some((*ino, file.content.view().staged?)))
            .collect();
        for (ino, file) in staged {
            if let Err(err) = staging::write_note(&file, self.path(ino).ok().as_deref()) {
                eprintln!(
                    "[yadisk-fuse] cannot update the note for {}: {err}",
                    file.display()
                );
            }
        }
    }

    /// Hands over everything that is changed, also files that are still open.
    /// The mount is about to stop.
    fn save_all(&self) {
        let changed: Vec<u64> = lock(&self.files)
            .iter()
            .filter(|(_, file)| file.content.view().staged.is_some())
            .map(|(ino, _)| *ino)
            .collect();
        for ino in changed {
            let _ = self.commit(ino);
            // What the daemon did not take is found again after the start.
            if let Some(staged) = self.content(ino).and_then(|content| {
                let mut content = content.lock();
                content.staged.as_mut().map(|staged| {
                    staged.keep = true;
                    staged.path.clone()
                })
            }) {
                eprintln!("[yadisk-fuse] not saved yet: {}", staged.display());
            }
        }
    }

    /// Brings back content left by a mount that has stopped. It may be
    /// incomplete, so it does not replace the file it was meant for.
    fn restore_leftovers(&self, root: &str) {
        for left in staging::leftovers(&self.cache_root.join(FUSE_STAGING_DIR)) {
            let id = left
                .file
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned();
            let is_in_use = id.split('-').next().is_some_and(|pid| {
                pid != std::process::id().to_string()
                    && std::fs::read_to_string(format!("/proc/{pid}/comm"))
                        .is_ok_and(|name| name.trim() == "yadisk-fuse")
            });
            let len = std::fs::metadata(&left.file).map_or(0, |meta| meta.len());
            let path = match left.path {
                _ if is_in_use => continue,
                Some(path) if is_ignored_temporary_name(leaf_name(&path)) => {
                    // A lock would tell that somebody still edits the file.
                    let name = leaf_name(&path);
                    let is_backup = name.ends_with('~') || name.starts_with(".goutputstream-");
                    if is_backup || name.contains(".sw") {
                        path
                    } else {
                        String::new()
                    }
                }
                Some(path) if !path.is_empty() => recovered_name(&path, &id),
                Some(_) => String::new(),
                None => format!("{root}/Recovered file {id}"),
            };
            let file = OpenOptions::new().read(true).write(true).open(&left.file);
            let (Ok(file), false) = (file, path.is_empty() || len == 0) else {
                let _ = std::fs::remove_file(&left.file);
                staging::remove_note(&left.file);
                continue;
            };
            eprintln!("[yadisk-fuse] unsaved changes are back as {path}");
            let ino = lock(&self.inodes).number_for(&path);
            let content = self.open(ino, false);
            {
                let mut content = content.lock();
                content.file = Some(Arc::new(file));
                content.staged = Some(Staged {
                    path: left.file,
                    keep: true,
                });
                content.dirty = true;
            }
            self.close_unused(ino, false);
        }
        self.note_targets();
    }

    /// The path does not name a file any more. Its content lives on while open.
    fn detach(&self, path: &str) {
        let ino = lock(&self.inodes).find(path);
        lock(&self.inodes).unlink(path);
        if let Some(ino) = ino {
            self.note_targets();
            self.forget_if_done(ino);
        }
    }

    fn remove(&self, path: &str, directory: bool) -> Result<()> {
        let _structure = self.structure.write();
        if !self.exists(path)? {
            return Err(Errno::ENOENT);
        }
        let entry = self.entry(path)?;
        match (entry.as_ref().is_some_and(is_dir), directory) {
            (true, false) => return Err(Errno::EISDIR),
            (false, true) => return Err(Errno::ENOTDIR),
            (true, true) if !self.children(path)?.is_empty() => return Err(Errno::ENOTEMPTY),
            _ => {}
        }
        // Whoever has it open can go on reading.
        let ino = lock(&self.inodes).find(path);
        if let Some(cached) = entry.as_ref().and_then(|entry| self.cached(entry))
            && let Some(content) = ino.and_then(|ino| self.content(ino))
        {
            let mut content = content.lock();
            if content.file.is_none() {
                content.file = File::open(cached).ok().map(Arc::new);
            }
        }
        if entry.is_some() {
            self.daemon
                .remove(path)
                .map_err(|err| daemon_error("delete", path, &err))?;
        }
        self.detach(path);
        Ok(())
    }

    fn rename(&self, from: &str, to: &str, flags: RenameFlags) -> Result<()> {
        if !(flags - RenameFlags::RENAME_NOREPLACE).is_empty() {
            return Err(Errno::EINVAL);
        }
        let _structure = self.structure.write();
        if !self.exists(from)? {
            return Err(Errno::ENOENT);
        }
        if from == to {
            return Ok(());
        }
        let source = self.entry(from)?;
        let source_is_dir = source.as_ref().is_some_and(is_dir);
        let replaced = match (&source, self.entry(to)?) {
            (None, Some(target)) if !is_dir(&target) => self.current_version(&target),
            _ => None,
        };
        if source_is_dir && to.starts_with(&format!("{from}/")) {
            return Err(Errno::EINVAL);
        }
        if self.exists(to)? {
            if flags.contains(RenameFlags::RENAME_NOREPLACE) {
                return Err(Errno::EEXIST);
            }
            let target_is_dir = self.entry(to)?.as_ref().is_some_and(is_dir);
            match (source_is_dir, target_is_dir) {
                (true, false) => return Err(Errno::ENOTDIR),
                (false, true) => return Err(Errno::EISDIR),
                (true, true) if !self.children(to)?.is_empty() => return Err(Errno::ENOTEMPTY),
                _ => {}
            }
        }
        if source.is_some() {
            self.daemon
                .rename(from, to)
                .map_err(|err| daemon_error("rename", from, &err))?;
        }
        self.detach(to);
        lock(&self.inodes).rename(from, to);
        self.note_targets();
        // A file the index does not know yet appears there under its new name.
        let ino = lock(&self.inodes).find(to);
        if source.is_none()
            && let Some(ino) = ino
        {
            if let Some(content) = self.content(ino) {
                content.lock().base = replaced;
            }
            if let Err(err) = self.commit_locked(ino) {
                lock(&self.inodes).rename(to, from);
                self.note_targets();
                return Err(err);
            }
            self.forget_if_done(ino);
        }
        Ok(())
    }

    fn state(&self, ino: u64) -> Result<&'static str> {
        if ino == ROOT_INODE {
            return Err(Errno::NO_XATTR);
        }
        let entry = self.entry(&self.path(ino)?)?;
        Ok(entry.as_ref().map_or("syncing", state_name))
    }
}

fn recovered_name(path: &str, id: &str) -> String {
    let (folder, name) = path.rsplit_once('/').unwrap_or(("", path));
    match name.rsplit_once('.') {
        Some((stem, extension)) if !stem.is_empty() => {
            format!("{folder}/{stem} (recovered {id}).{extension}")
        }
        _ => format!("{folder}/{name} (recovered {id})"),
    }
}

fn daemon_error(action: &str, path: &str, err: &anyhow::Error) -> Errno {
    eprintln!("[yadisk-fuse] cannot {action} {path}: {err:#}");
    Errno::EIO
}

impl YadiskFs {
    /// `remote_root` is the path in the index shown as the root of the mount.
    pub fn new(
        runtime: Runtime,
        index: IndexStore,
        cache_root: PathBuf,
        remote_root: &str,
        daemon: Box<dyn Daemon>,
        changes: Arc<StateChanges>,
    ) -> Self {
        let mounted = Arc::new(Mounted {
            index,
            runtime: runtime.handle().clone(),
            cache_root,
            daemon,
            changes,
            next_id: AtomicU64::new(1),
            inodes: Mutex::new(InodeMap::new(remote_root.trim_end_matches('/'))),
            files: Mutex::default(),
            listings: Mutex::default(),
            structure: RwLock::new(()),
        });
        mounted.restore_leftovers(remote_root.trim_end_matches('/'));
        let retrying = Arc::downgrade(&mounted);
        runtime.spawn(async move {
            loop {
                tokio::time::sleep(RETRY_INTERVAL).await;
                let Some(mounted) = retrying.upgrade() else {
                    return;
                };
                let _ = tokio::task::spawn_blocking(move || mounted.retry_unsaved()).await;
            }
        });
        Self {
            mounted,
            runtime: Some(runtime),
        }
    }

    /// Call the result before unmounting.
    pub fn saver(&self) -> impl Fn() + Send + Sync + 'static {
        let mounted = Arc::downgrade(&self.mounted);
        move || {
            if let Some(mounted) = mounted.upgrade() {
                mounted.save_all();
            }
        }
    }

    /// Answers a request on another thread, so that one waiting for a download
    /// does not hold up the rest.
    fn spawn(&self, answer: impl FnOnce(&Mounted) + Send + 'static) {
        if let Some(runtime) = &self.runtime {
            let mounted = Arc::clone(&self.mounted);
            runtime.spawn_blocking(move || answer(&mounted));
        }
    }
}

fn is_writable(flags: OpenFlags) -> bool {
    flags.0 & libc::O_ACCMODE != libc::O_RDONLY
}

macro_rules! finish {
    ($reply:ident, $result:expr, $value:ident => $ok:expr) => {
        match $result {
            Ok($value) => $ok,
            Err(err) => $reply.error(err),
        }
    };
}

impl Filesystem for YadiskFs {
    fn destroy(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_timeout(Duration::from_secs(5));
        }
    }

    fn lookup(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let name = name.to_os_string();
        self.spawn(move |fs| {
            let found = fs
                .path(parent.into())
                .and_then(|parent| child_path(&parent, &name))
                .and_then(|path| fs.lookup(&path));
            finish!(reply, found, attr => reply.entry(&TTL, &attr, Generation(0)));
        });
    }

    fn forget(&self, _req: &Request, ino: INodeNo, nlookup: u64) {
        lock(&self.mounted.inodes).release(ino.into(), nlookup);
    }

    fn getattr(&self, _req: &Request, ino: INodeNo, _fh: Option<FileHandle>, reply: ReplyAttr) {
        self.spawn(move |fs| {
            finish!(reply, fs.attributes_of(ino.into()), attr => reply.attr(&TTL, &attr));
        });
    }

    fn setattr(
        &self,
        _req: &Request,
        ino: INodeNo,
        _mode: Option<u32>,
        _uid: Option<u32>,
        _gid: Option<u32>,
        size: Option<u64>,
        _atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        _fh: Option<FileHandle>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<BsdFileFlags>,
        reply: ReplyAttr,
    ) {
        // The cloud has no owners and modes. They are accepted and ignored,
        // otherwise copying with `cp -p` and saving in many editors would fail.
        self.spawn(move |fs| {
            let ino = u64::from(ino);
            let result = size.map_or(Ok(()), |size| fs.set_size(ino, size));
            if let Some(time) = mtime {
                fs.set_modified(ino, time);
            }
            let result = result.and_then(|()| fs.attributes_of(ino));
            finish!(reply, result, attr => reply.attr(&TTL, &attr));
        });
    }

    fn mkdir(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        reply: ReplyEntry,
    ) {
        let name = name.to_os_string();
        self.spawn(move |fs| {
            let created = fs
                .path(parent.into())
                .and_then(|parent| new_child_path(&parent, &name))
                .and_then(|path| match u64::from(parent) {
                    // Files would put deleted files there, and they would stay in
                    // the cloud. Without it, they go to the trash of the cloud.
                    ROOT_INODE if leaf_name(&path).starts_with(".Trash") => Err(Errno::EPERM),
                    _ => fs.make_directory(&path),
                });
            finish!(reply, created, attr => reply.entry(&TTL, &attr, Generation(0)));
        });
    }

    fn unlink(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let name = name.to_os_string();
        self.spawn(move |fs| {
            let removed = fs
                .path(parent.into())
                .and_then(|parent| child_path(&parent, &name))
                .and_then(|path| fs.remove(&path, false));
            finish!(reply, removed, _done => reply.ok());
        });
    }

    fn rmdir(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let name = name.to_os_string();
        self.spawn(move |fs| {
            let removed = fs
                .path(parent.into())
                .and_then(|parent| child_path(&parent, &name))
                .and_then(|path| fs.remove(&path, true));
            finish!(reply, removed, _done => reply.ok());
        });
    }

    fn rename(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        newparent: INodeNo,
        newname: &OsStr,
        flags: RenameFlags,
        reply: ReplyEmpty,
    ) {
        let (name, newname) = (name.to_os_string(), newname.to_os_string());
        self.spawn(move |fs| {
            let renamed = (|| {
                let from = child_path(&fs.path(parent.into())?, &name)?;
                let to = new_child_path(&fs.path(newparent.into())?, &newname)?;
                fs.rename(&from, &to, flags)
            })();
            finish!(reply, renamed, _done => reply.ok());
        });
    }

    fn open(&self, _req: &Request, ino: INodeNo, flags: OpenFlags, reply: ReplyOpen) {
        self.spawn(move |fs| {
            let ino = u64::from(ino);
            let writable = is_writable(flags);
            let content = fs.open(ino, writable);
            if flags.0 & libc::O_TRUNC != 0
                && let Err(err) = fs.truncate(ino, &content, 0)
            {
                let _ = fs.close(ino, writable);
                reply.error(err);
                return;
            }
            reply.opened(FileHandle(0), FopenFlags::empty());
        });
    }

    fn create(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        flags: i32,
        reply: ReplyCreate,
    ) {
        let name = name.to_os_string();
        self.spawn(move |fs| {
            let created = fs
                .path(parent.into())
                .and_then(|parent| new_child_path(&parent, &name))
                .and_then(|path| fs.create(&path, flags & libc::O_EXCL != 0));
            finish!(reply, created, attr => reply.created(
                &TTL,
                &attr,
                Generation(0),
                FileHandle(0),
                FopenFlags::empty(),
            ));
        });
    }

    fn read(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        size: u32,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyData,
    ) {
        self.spawn(move |fs| {
            finish!(reply, fs.read(ino.into(), offset, size), data => reply.data(&data));
        });
    }

    fn write(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        data: &[u8],
        _write_flags: fuser::WriteFlags,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyWrite,
    ) {
        let data = data.to_vec();
        self.spawn(move |fs| {
            let written = fs.write(ino.into(), offset, &data);
            finish!(reply, written, _done => reply.written(data.len() as u32));
        });
    }

    fn flush(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        _lock_owner: LockOwner,
        reply: ReplyEmpty,
    ) {
        self.spawn(move |fs| finish!(reply, fs.commit(ino.into()), _done => reply.ok()));
    }

    fn fsync(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        self.spawn(move |fs| {
            let file = fs
                .content(ino.into())
                .and_then(|content| content.view().file);
            let synced = file.map_or(Ok(()), |file| file.sync_all().map_err(io_error));
            finish!(reply, synced, _done => reply.ok());
        });
    }

    fn release(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        self.spawn(
            move |fs| finish!(reply, fs.close(ino.into(), is_writable(flags)), _done => reply.ok()),
        );
    }

    fn opendir(&self, _req: &Request, ino: INodeNo, _flags: OpenFlags, reply: ReplyOpen) {
        // The listing must not change between the parts it is read in.
        self.spawn(move |fs| {
            finish!(reply, fs.list(ino.into()), listing => {
                let id = fs.next_id.fetch_add(1, Ordering::Relaxed);
                lock(&fs.listings).insert(id, Arc::new(listing));
                reply.opened(FileHandle(id), FopenFlags::empty());
            });
        });
    }

    fn readdir(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectory,
    ) {
        let listing = lock(&self.mounted.listings).get(&u64::from(fh)).cloned();
        let Some(listing) = listing else {
            reply.error(Errno::EBADF);
            return;
        };
        for (at, (ino, kind, name)) in listing.iter().enumerate().skip(offset as usize) {
            if reply.add(INodeNo(*ino), at as u64 + 1, *kind, name) {
                break;
            }
        }
        reply.ok();
    }

    fn releasedir(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        _flags: OpenFlags,
        reply: ReplyEmpty,
    ) {
        lock(&self.mounted.listings).remove(&u64::from(fh));
        reply.ok();
    }

    /// Reports the disk with the cache, which limits what can be written.
    fn statfs(&self, _req: &Request, _ino: INodeNo, reply: ReplyStatfs) {
        use std::os::unix::ffi::OsStrExt;
        let path = std::ffi::CString::new(self.mounted.cache_root.as_os_str().as_bytes());
        // SAFETY: `statvfs` is plain data for which all zeros are valid.
        let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
        // SAFETY: the path ends with a zero byte and `stat` outlives the call.
        let known = path.is_ok_and(|path| unsafe { libc::statvfs(path.as_ptr(), &mut stat) } == 0);
        if !known {
            reply.error(Errno::EIO);
            return;
        }
        reply.statfs(
            stat.f_blocks,
            stat.f_bfree,
            stat.f_bavail,
            stat.f_files,
            stat.f_ffree,
            stat.f_bsize as u32,
            255,
            stat.f_frsize as u32,
        );
    }

    fn getxattr(&self, _req: &Request, ino: INodeNo, name: &OsStr, size: u32, reply: ReplyXattr) {
        if name != XATTR_STATE {
            reply.error(Errno::NO_XATTR);
            return;
        }
        self.spawn(move |fs| {
            finish!(reply, fs.state(ino.into()), state => reply_xattr(reply, size, state.as_bytes()));
        });
    }

    fn listxattr(&self, _req: &Request, ino: INodeNo, size: u32, reply: ReplyXattr) {
        let names = if u64::from(ino) == ROOT_INODE {
            String::new()
        } else {
            format!("{XATTR_STATE}\0")
        };
        reply_xattr(reply, size, names.as_bytes());
    }
}

fn reply_xattr(reply: ReplyXattr, size: u32, value: &[u8]) {
    if size == 0 {
        reply.size(value.len() as u32);
    } else if value.len() > size as usize {
        reply.error(Errno::ERANGE);
    } else {
        reply.data(value);
    }
}
