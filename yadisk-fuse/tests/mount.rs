//! Works with a real mount backed by the real engine and a fake cloud disk.
//! Needs `/dev/fuse` and `fusermount3`.

use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use fake_disk::FakeDisk;
use tempfile::TempDir;
use tokio::runtime::Runtime;
use wiremock::{Mock, MockServer, matchers::any};
use yadisk_core::YadiskClient;
use yadisk_fuse::fs::{Daemon, StateChanges, YadiskFs};
use yadiskd::sync::engine::SyncEngine;
use yadiskd::sync::index::IndexStore;

#[path = "../../yadiskd/src/fake_disk.rs"]
mod fake_disk;

struct Direct {
    engine: Arc<SyncEngine>,
    runtime: tokio::runtime::Handle,
}

impl Daemon for Direct {
    fn download(&self, path: &str) -> anyhow::Result<()> {
        self.runtime.block_on(self.engine.enqueue_download(path))?;
        Ok(())
    }

    fn commit_file(&self, path: &str, staged: &Path, base: Option<&str>) -> anyhow::Result<()> {
        Ok(self
            .runtime
            .block_on(self.engine.commit_file(path, staged, base))?)
    }

    fn make_directory(&self, path: &str) -> anyhow::Result<()> {
        Ok(self.runtime.block_on(self.engine.make_directory(path))?)
    }

    fn remove(&self, path: &str) -> anyhow::Result<()> {
        Ok(self.runtime.block_on(self.engine.remove_path(path))?)
    }

    fn rename(&self, from: &str, to: &str) -> anyhow::Result<()> {
        Ok(self.runtime.block_on(self.engine.rename_path(from, to))?)
    }
}

struct Mounted {
    disk: FakeDisk,
    engine: Arc<SyncEngine>,
    cache: TempDir,
    root: TempDir,
    session: Option<fuser::BackgroundSession>,
    runtime: Runtime,
    _server: MockServer,
}

impl Mounted {
    fn new(remote: &[(&str, Option<&[u8]>)]) -> Self {
        let runtime = Runtime::new().unwrap();
        let disk = FakeDisk::default();
        for (path, content) in remote {
            disk.0.lock().unwrap().put(path, *content);
        }
        let cache = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let (server, index) = runtime.block_on(async {
            let server = MockServer::start().await;
            disk.0.lock().unwrap().origin = server.uri();
            Mock::given(any())
                .respond_with(disk.clone())
                .mount(&server)
                .await;
            let pool = sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .unwrap();
            let index = IndexStore::from_pool(pool);
            index.init().await.unwrap();
            (server, index)
        });
        let client = YadiskClient::with_base_url(&server.uri(), "token").unwrap();
        let engine = Arc::new(SyncEngine::new(
            client,
            index.clone(),
            cache.path().to_path_buf(),
        ));
        let daemon = Direct {
            engine: Arc::clone(&engine),
            runtime: runtime.handle().clone(),
        };
        let fs = YadiskFs::new(
            Runtime::new().unwrap(),
            index,
            cache.path().to_path_buf(),
            "disk:/",
            Box::new(daemon),
            Arc::new(StateChanges::default()),
        );
        let session = fuser::spawn_mount2(fs, root.path(), &fuser::Config::default()).unwrap();
        let mounted = Self {
            disk,
            engine,
            cache,
            root,
            session: Some(session),
            runtime,
            _server: server,
        };
        mounted.poll();
        mounted
    }

    fn path(&self, path: &str) -> PathBuf {
        self.root.path().join(path)
    }

    fn poll(&self) {
        self.runtime
            .block_on(self.engine.sync_directory_incremental("disk:/"))
            .unwrap();
    }

    fn work(&self) {
        self.runtime
            .block_on(async { while !matches!(self.engine.run_once().await, Ok(false)) {} });
    }

    /// Runs the queue in the background, as the daemon does.
    fn start_worker(&self) {
        let engine = Arc::clone(&self.engine);
        self.runtime.spawn(async move {
            loop {
                if !matches!(engine.run_once().await, Ok(true)) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        });
    }

    fn remote(&self) -> Vec<(String, Option<Vec<u8>>)> {
        self.disk
            .0
            .lock()
            .unwrap()
            .entries
            .iter()
            .map(|(path, entry)| (path.clone(), entry.content.clone()))
            .collect()
    }

    fn trash(&self) -> Vec<String> {
        self.disk.0.lock().unwrap().trash.clone()
    }

    fn fail(&self, route: &'static str, status: Option<u16>) {
        let mut disk = self.disk.0.lock().unwrap();
        match status {
            Some(status) => disk.failures.insert(route, status),
            None => disk.failures.remove(route),
        };
    }

    fn names(&self, dir: &str) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(self.path(dir))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    fn staged(&self) -> usize {
        fs::read_dir(self.cache.path().join("mount-staging")).map_or(0, |dir| dir.count())
    }
}

impl Drop for Mounted {
    fn drop(&mut self) {
        if let Some(session) = self.session.take() {
            let _ = session.umount_and_join();
        }
    }
}

fn file(path: &str, content: &[u8]) -> (String, Option<Vec<u8>>) {
    (path.to_string(), Some(content.to_vec()))
}

fn dir(path: &str) -> (String, Option<Vec<u8>>) {
    (path.to_string(), None)
}

fn os_error<T: std::fmt::Debug>(result: std::io::Result<T>) -> i32 {
    result.unwrap_err().raw_os_error().unwrap()
}

/// `close` answers before the last `release`, so wait for its result.
#[track_caller]
fn eventually(condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !condition() {
        assert!(Instant::now() < deadline, "condition not reached");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn shows_the_cloud_tree_with_exact_names() {
    let m = Mounted::new(&[
        ("disk:/2024", None),
        ("disk:/2024/2024-report.pdf", Some(b"report")),
        ("disk:/2024/Sub", None),
        ("disk:/2024/Sub/deep.txt", Some(b"deep")),
        ("disk:/a", None),
        ("disk:/a/a.txt", Some(b"a")),
        ("disk:/50% off_.txt", Some(b"x")),
    ]);
    assert_eq!(m.names(""), ["2024", "50% off_.txt", "a"]);
    assert_eq!(m.names("2024"), ["2024-report.pdf", "Sub"]);
    assert_eq!(m.names("a"), ["a.txt"]);
    let meta = fs::metadata(m.path("2024/2024-report.pdf")).unwrap();
    assert!(meta.is_file());
    assert_eq!(meta.len(), 6);
    assert_eq!(os_error(fs::metadata(m.path("2024/missing"))), libc::ENOENT);

    m.start_worker();
    assert_eq!(fs::read(m.path("2024/Sub/deep.txt")).unwrap(), b"deep");
}

#[test]
fn slow_download_does_not_block_other_requests() {
    let m = Mounted::new(&[
        ("disk:/slow.txt", Some(b"slow")),
        ("disk:/other.txt", Some(b"o")),
    ]);
    let slow = m.path("slow.txt");
    let (done, finished) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        let content = fs::read(slow);
        done.send(()).unwrap();
        content
    });
    // Nothing downloads yet, so the reader waits.
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(m.names(""), ["other.txt", "slow.txt"]);
    fs::write(m.path("new.txt"), b"new").unwrap();
    assert!(finished.try_recv().is_err());
    m.start_worker();
    assert_eq!(reader.join().unwrap().unwrap(), b"slow");
}

#[test]
fn failed_download_is_an_error_and_never_empties_the_file() {
    let m = Mounted::new(&[("disk:/log.txt", Some(b"history"))]);
    m.fail("GET /content", Some(403));
    m.start_worker();
    assert_eq!(os_error(fs::read(m.path("log.txt"))), libc::EIO);
    let mut log = fs::OpenOptions::new()
        .append(true)
        .open(m.path("log.txt"))
        .unwrap();
    assert_eq!(os_error(log.write_all(b"+line")), libc::EIO);
    drop(log);
    assert_eq!(m.remote(), [file("disk:/log.txt", b"history")]);

    m.fail("GET /content", None);
    let mut log = fs::OpenOptions::new()
        .append(true)
        .open(m.path("log.txt"))
        .unwrap();
    log.write_all(b"+line").unwrap();
    drop(log);
    eventually(|| m.remote() == [file("disk:/log.txt", b"history+line")]);
}

#[test]
fn new_files_and_folders_reach_the_cloud() {
    let m = Mounted::new(&[]);
    fs::create_dir_all(m.path("Docs/Sub")).unwrap();
    fs::write(m.path("Docs/Sub/a.txt"), b"content").unwrap();
    fs::File::create(m.path("empty")).unwrap();
    assert_eq!(os_error(fs::create_dir(m.path("Docs"))), libc::EEXIST);
    let again = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(m.path("empty"));
    assert_eq!(os_error(again), libc::EEXIST);
    assert_eq!(fs::read(m.path("Docs/Sub/a.txt")).unwrap(), b"content");
    m.work();
    assert_eq!(
        m.remote(),
        [
            dir("disk:/Docs"),
            dir("disk:/Docs/Sub"),
            file("disk:/Docs/Sub/a.txt", b"content"),
            file("disk:/empty", b""),
        ]
    );
    eventually(|| m.staged() == 0);
}

#[test]
fn only_empty_folders_can_be_removed() {
    let m = Mounted::new(&[("disk:/Docs", None), ("disk:/Docs/a.txt", Some(b"a"))]);
    assert_eq!(os_error(fs::remove_dir(m.path("Docs"))), libc::ENOTEMPTY);
    assert_eq!(
        os_error(fs::remove_dir(m.path("Docs/a.txt"))),
        libc::ENOTDIR
    );
    m.work();
    assert_eq!(m.remote().len(), 2);

    fs::remove_dir_all(m.path("Docs")).unwrap();
    // Gone at once, also after a poll that still sees it in the cloud.
    assert!(m.names("").is_empty());
    m.poll();
    assert!(m.names("").is_empty());
    m.work();
    assert!(m.remote().is_empty());
    assert_eq!(m.trash().len(), 2);
}

#[test]
fn deleted_file_can_be_created_again_at_once() {
    let m = Mounted::new(&[("disk:/a.txt", Some(b"old"))]);
    fs::remove_file(m.path("a.txt")).unwrap();
    fs::write(m.path("a.txt"), b"new").unwrap();
    assert_eq!(m.names(""), ["a.txt"]);
    m.work();
    assert_eq!(m.remote(), [file("disk:/a.txt", b"new")]);
}

#[test]
fn renaming_moves_files_and_folders_in_the_cloud() {
    let m = Mounted::new(&[
        ("disk:/Docs", None),
        ("disk:/Docs/Sub", None),
        ("disk:/Docs/Sub/a.txt", Some(b"cloud")),
        ("disk:/b.txt", Some(b"b")),
        ("disk:/c.txt", Some(b"c")),
        ("disk:/Full", None),
        ("disk:/Full/x", Some(b"x")),
    ]);
    fs::rename(m.path("Docs"), m.path("Docs2")).unwrap();
    fs::rename(m.path("b.txt"), m.path("c.txt")).unwrap();
    let onto_full = fs::rename(m.path("Docs2"), m.path("Full"));
    assert_eq!(os_error(onto_full), libc::ENOTEMPTY);
    assert_eq!(m.names(""), ["Docs2", "Full", "c.txt"]);
    assert_eq!(m.names("Docs2/Sub"), ["a.txt"]);
    m.work();
    m.poll();
    assert_eq!(m.names(""), ["Docs2", "Full", "c.txt"]);
    assert_eq!(
        m.remote(),
        [
            dir("disk:/Docs2"),
            dir("disk:/Docs2/Sub"),
            file("disk:/Docs2/Sub/a.txt", b"cloud"),
            dir("disk:/Full"),
            file("disk:/Full/x", b"x"),
            file("disk:/c.txt", b"b"),
        ]
    );
    assert!(m.trash().is_empty());
}

#[test]
fn saving_through_a_temporary_file_updates_the_target() {
    let m = Mounted::new(&[("disk:/doc.txt", Some(b"v1"))]);
    m.start_worker();
    for (round, temporary) in [".goutputstream-X1", "lu123.tmp", "unclosed.tmp"]
        .into_iter()
        .enumerate()
    {
        assert!(fs::read(m.path("doc.txt")).is_ok());
        let content = format!("saved {round}");
        let mut file = fs::File::create(m.path(temporary)).unwrap();
        file.write_all(content.as_bytes()).unwrap();
        if temporary.starts_with("unclosed") {
            fs::rename(m.path(temporary), m.path("doc.txt")).unwrap();
            drop(file);
        } else {
            drop(file);
            fs::rename(m.path(temporary), m.path("doc.txt")).unwrap();
        }
        assert_eq!(fs::read(m.path("doc.txt")).unwrap(), content.as_bytes());
        // One file, so there was no conflict.
        eventually(|| m.remote() == [("disk:/doc.txt".into(), Some(content.clone().into()))]);
    }
    let log = m.disk.0.lock().unwrap().log.join("\n");
    assert!(!log.contains("goutputstream"));
}

#[test]
fn temporary_files_of_editors_stay_local() {
    let m = Mounted::new(&[]);
    fs::write(m.path(".doc.txt.swp"), b"swap").unwrap();
    assert_eq!(m.names(""), [".doc.txt.swp"]);
    assert_eq!(fs::read(m.path(".doc.txt.swp")).unwrap(), b"swap");
    m.work();
    assert!(m.remote().is_empty());
    fs::remove_file(m.path(".doc.txt.swp")).unwrap();
    assert!(m.names("").is_empty());
    eventually(|| m.staged() == 0);
}

#[test]
fn edits_in_place_keep_the_rest_of_the_file() {
    let m = Mounted::new(&[("disk:/a.txt", Some(b"0123456789"))]);
    m.start_worker();
    let mut file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(m.path("a.txt"))
        .unwrap();
    file.seek(SeekFrom::Start(3)).unwrap();
    file.write_all(b"abc").unwrap();
    // Everybody sees the change before it is saved.
    assert_eq!(fs::read(m.path("a.txt")).unwrap(), b"012abc6789");
    file.set_len(8).unwrap();
    assert_eq!(fs::metadata(m.path("a.txt")).unwrap().len(), 8);
    drop(file);
    eventually(|| m.remote() == [file_entry(b"012abc67")]);

    fs::OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(m.path("a.txt"))
        .unwrap();
    eventually(|| m.remote() == [file_entry(b"")]);
}

fn file_entry(content: &[u8]) -> (String, Option<Vec<u8>>) {
    file("disk:/a.txt", content)
}

#[test]
fn edit_based_on_an_old_version_keeps_both() {
    let m = Mounted::new(&[("disk:/a.txt", Some(b"v1"))]);
    let path = m.path("a.txt");
    let opened = std::thread::spawn(move || {
        let mut file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        let mut content = String::new();
        file.read_to_string(&mut content).unwrap();
        (file, content)
    });
    while !opened.is_finished() {
        m.work();
        std::thread::sleep(Duration::from_millis(5));
    }
    let (mut opened, content) = opened.join().unwrap();
    assert_eq!(content, "v1");

    m.disk.0.lock().unwrap().put("disk:/a.txt", Some(b"v2"));
    m.poll();
    m.work();
    opened.write_all(b"+mine").unwrap();
    drop(opened);
    m.work();
    let remote = m.remote();
    let contents: Vec<_> = remote.iter().map(|(_, c)| c.clone().unwrap()).collect();
    assert_eq!(remote.len(), 2, "{remote:?}");
    assert!(contents.contains(&b"v2".to_vec()) && contents.contains(&b"v1+mine".to_vec()));
}

#[test]
fn deleted_open_file_stays_readable_and_is_not_uploaded() {
    let m = Mounted::new(&[]);
    let mut file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(m.path("scratch"))
        .unwrap();
    file.write_all(b"data").unwrap();
    fs::remove_file(m.path("scratch")).unwrap();
    file.seek(SeekFrom::Start(0)).unwrap();
    let mut content = String::new();
    file.read_to_string(&mut content).unwrap();
    assert_eq!(content, "data");
    drop(file);
    m.work();
    assert!(m.remote().is_empty() && m.names("").is_empty());
    eventually(|| m.staged() == 0);
}

#[test]
fn reports_state_and_free_space() {
    let m = Mounted::new(&[("disk:/a.txt", Some(b"a"))]);
    let state = |name: &std::ffi::CStr| {
        use std::os::unix::ffi::OsStrExt;
        let path = std::ffi::CString::new(m.path("a.txt").as_os_str().as_bytes()).unwrap();
        let mut value = [0u8; 64];
        // SAFETY: both strings end with a zero byte, the buffer length is right.
        let len = unsafe {
            libc::getxattr(
                path.as_ptr(),
                name.as_ptr(),
                value.as_mut_ptr().cast(),
                value.len(),
            )
        };
        usize::try_from(len)
            .ok()
            .map(|len| String::from_utf8(value[..len].to_vec()).unwrap())
    };
    assert_eq!(state(c"user.yadisk.state").as_deref(), Some("cloud_only"));
    assert_eq!(state(c"user.other"), None);
    m.start_worker();
    fs::read(m.path("a.txt")).unwrap();
    eventually(|| state(c"user.yadisk.state").as_deref() == Some("cached"));

    let output = std::process::Command::new("stat")
        .args(["-f", "-c", "%b"])
        .arg(m.root.path())
        .output()
        .unwrap();
    assert_ne!(String::from_utf8_lossy(&output.stdout).trim(), "0");
}

#[test]
fn many_files_can_be_written_and_removed_in_parallel() {
    let m = Mounted::new(&[]);
    m.start_worker();
    fs::create_dir(m.path("many")).unwrap();
    std::thread::scope(|scope| {
        for thread in 0..4 {
            let m = &m;
            scope.spawn(move || {
                for number in 0..25 {
                    let path = m.path(&format!("many/{thread}-{number}"));
                    fs::write(&path, vec![thread; 10_000]).unwrap();
                    assert_eq!(fs::read(&path).unwrap(), vec![thread; 10_000]);
                    if number % 5 == 0 {
                        fs::remove_file(&path).unwrap();
                    }
                }
            });
        }
    });
    assert_eq!(m.names("many").len(), 80);
    eventually(|| m.remote().len() == 81);
    fs::remove_dir_all(m.path("many")).unwrap();
    eventually(|| m.remote().is_empty());
}

#[test]
fn file_removed_from_the_cache_while_open_can_be_saved() {
    let m = Mounted::new(&[("disk:/a.txt", Some(b"0123"))]);
    m.start_worker();
    let mut file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(m.path("a.txt"))
        .unwrap();
    let mut start = [0; 2];
    std::io::Read::read_exact(&mut file, &mut start).unwrap();
    m.runtime
        .block_on(m.engine.evict_path("disk:/a.txt"))
        .unwrap();
    file.write_all(b"ab").unwrap();
    drop(file);
    eventually(|| m.remote() == [file_entry(b"01ab")]);
}

#[test]
fn second_save_of_an_open_file_does_not_overwrite_a_remote_change() {
    for saves_again in [append as fn(&Path), replace] {
        let mounted = Mounted::new(&[("disk:/a.txt", Some(b"v1"))]);
        mounted.start_worker();
        // A viewer keeps the version it has opened.
        let mut viewer = fs::File::open(mounted.path("a.txt")).unwrap();
        viewer.read_exact(&mut [0; 2]).unwrap();
        fs::write(mounted.path("a.txt"), b"mine").unwrap();
        eventually(|| mounted.remote() == [file("disk:/a.txt", b"mine")]);
        eventually(|| {
            !mounted
                .runtime
                .block_on(mounted.engine.has_active_or_queued_work())
                .unwrap()
        });
        let theirs = b"theirs from another computer";
        {
            let mut disk = mounted.disk.0.lock().unwrap();
            disk.put("disk:/a.txt", Some(theirs));
        }
        let cached = mounted.cache.path().join("disk:/a.txt");
        eventually(|| {
            mounted.poll();
            fs::read(&cached).is_ok_and(|content| content == theirs)
        });
        saves_again(&mounted.path("a.txt"));
        eventually(|| mounted.remote().len() == 2);
        assert!(mounted.remote().contains(&file("disk:/a.txt", theirs)));
    }
}

fn append(path: &Path) {
    let mut file = fs::OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(b" again").unwrap();
}

fn replace(path: &Path) {
    fs::write(path, b"mine again").unwrap();
}

#[test]
fn replacing_a_file_makes_no_conflict() {
    let mounted = Mounted::new(&[("disk:/a.txt", Some(b"cloud only"))]);
    mounted.start_worker();
    for content in [&b"first"[..], b"second", b"third"] {
        // Partly while the one before is still being uploaded.
        fs::write(mounted.path("a.txt"), content).unwrap();
    }
    eventually(|| mounted.remote() == [file("disk:/a.txt", b"third")]);
}
