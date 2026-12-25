//! Regression tests for the whole local path: real file system events, the
//! watcher, the queue and materialization, against a small stateful fake disk.

use super::*;
use crate::sync::index::ItemInput;
use fake_disk::FakeDisk;
use wiremock::{Mock, MockServer, matchers::any};

#[path = "fake_disk.rs"]
mod fake_disk;

struct Harness {
    disk: FakeDisk,
    _server: MockServer,
    engine: SyncEngine,
    index: IndexStore,
    sync: tempfile::TempDir,
    cache: tempfile::TempDir,
    trash: tempfile::TempDir,
    _trash_guard: TestTrashDirGuard,
    history: MaterializeHistory,
    seen: HashMap<String, (u64, u128)>,
    watcher: Option<(
        notify::RecommendedWatcher,
        mpsc::UnboundedReceiver<LocalEvent>,
    )>,
}

impl Harness {
    /// Starts from a disk whose listing is already indexed and materialized.
    async fn start(remote: &[(&str, Option<&[u8]>)]) -> Self {
        let disk = FakeDisk::default();
        for (path, content) in remote {
            disk.0.lock().unwrap().put(path, *content);
        }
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
        let cache = tempfile::tempdir().unwrap();
        let trash = tempfile::tempdir().unwrap();
        let mut harness = Self {
            engine: SyncEngine::new(
                YadiskClient::with_base_url(&server.uri(), "token").unwrap(),
                index.clone(),
                cache.path().to_path_buf(),
            ),
            disk,
            _server: server,
            index,
            sync: tempfile::tempdir().unwrap(),
            cache,
            _trash_guard: install_test_trash_dir(trash.path().to_path_buf()),
            trash,
            history: MaterializeHistory::default(),
            seen: HashMap::new(),
            watcher: None,
        };
        harness.poll().await;
        harness.apply_offline_changes().await;
        harness.materialize().await;
        harness.watcher = Some(start_notify_watcher(harness.sync.path()).unwrap());
        harness
    }

    fn local(&self, path: &str) -> PathBuf {
        self.sync.path().join(path)
    }

    fn rename(&self, from: &str, to: &str) {
        std::fs::rename(self.local(from), self.local(to)).unwrap();
    }

    fn remote(&self) -> Vec<(String, Option<Vec<u8>>)> {
        let disk = self.disk.0.lock().unwrap();
        disk.entries
            .iter()
            .map(|(path, entry)| (path.clone(), entry.content.clone()))
            .collect()
    }

    fn remote_trash(&self) -> Vec<String> {
        self.disk.0.lock().unwrap().trash.clone()
    }

    fn fail(&self, route: &'static str, status: Option<u16>) {
        let mut disk = self.disk.0.lock().unwrap();
        match status {
            Some(status) => disk.failures.insert(route, status),
            None => disk.failures.remove(route),
        };
    }

    async fn poll(&self) {
        self.engine
            .sync_directory_incremental("disk:/")
            .await
            .unwrap();
    }

    async fn materialize(&mut self) {
        let (sync, cache) = (self.sync.path(), self.cache.path());
        // The daemon does this once a minute; here it must never interfere.
        self.history.passes_since_scan = RESCAN_PASSES;
        ingest_missed_paths(&self.engine, sync, cache, "disk:/", &mut self.history)
            .await
            .unwrap();
        materialize_sync_tree(&self.engine, sync, cache, "disk:/", &mut self.history)
            .await
            .unwrap();
        let current = collect_materialized_local_paths(&self.engine, sync, "disk:/")
            .await
            .unwrap();
        let removable = self.history.finish_pass(current);
        let failed = prune_removed_materialized_paths(
            &removable,
            &self.history.materialized,
            sync,
            cache,
            "disk:/",
        )
        .await;
        self.history.untrashed.extend(failed);
    }

    async fn apply_offline_changes(&self) {
        apply_offline_changes(
            &self.engine,
            self.sync.path(),
            self.cache.path(),
            "disk:/",
            &self.history,
        )
        .await
        .unwrap();
    }

    /// Runs `change` as if the daemon were stopped, then starts it again.
    async fn while_stopped(&mut self, change: impl FnOnce(&Self)) {
        self.watcher = None;
        self.history = MaterializeHistory::default();
        self.seen.clear();
        change(self);
        self.engine.recover_after_restart().await.unwrap();
        self.apply_offline_changes().await;
        self.materialize().await;
        self.watcher = Some(start_notify_watcher(self.sync.path()).unwrap());
    }

    async fn events(&mut self) {
        let (_, rx) = self.watcher.as_mut().unwrap();
        while let Ok(Some(event)) =
            tokio::time::timeout(Duration::from_millis(120), rx.recv()).await
        {
            handle_local_event(
                &self.engine,
                self.sync.path(),
                self.cache.path(),
                "disk:/",
                &mut self.seen,
                event,
            )
            .await;
        }
    }

    async fn work(&self) {
        while !matches!(self.engine.run_once().await, Ok(false)) {}
    }

    /// Several full rounds of everything the daemon does in the background.
    async fn settle(&mut self) {
        for _ in 0..3 {
            // Boxed to keep test futures small enough for a test thread's stack.
            Box::pin(self.events()).await;
            Box::pin(self.work()).await;
            Box::pin(self.poll()).await;
            Box::pin(self.materialize()).await;
        }
    }

    async fn download(&mut self, path: &str) {
        self.engine.keep_offline(path).await.unwrap();
        Box::pin(self.work()).await;
        Box::pin(self.materialize()).await;
        Box::pin(self.events()).await;
        Box::pin(self.work()).await;
    }
}

fn file(path: &str, content: &[u8]) -> (String, Option<Vec<u8>>) {
    (path.to_string(), Some(content.to_vec()))
}

fn dir(path: &str) -> (String, Option<Vec<u8>>) {
    (path.to_string(), None)
}

#[tokio::test]
async fn renaming_cloud_only_file_moves_it_remotely() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"cloud"))]).await;
    h.rename("a.txt", "b.txt");
    h.settle().await;
    assert_eq!(h.remote(), [file("disk:/b.txt", b"cloud")]);
    assert!(h.remote_trash().is_empty());
    assert!(h.local("b.txt").exists() && !h.local("a.txt").exists());
}

#[tokio::test]
async fn renaming_folder_keeps_cloud_only_content() {
    let mut h = Harness::start(&[
        ("disk:/Docs", None),
        ("disk:/Docs/Sub", None),
        ("disk:/Docs/Sub/a.txt", Some(b"cloud")),
        ("disk:/Docs2x.txt", Some(b"sibling")),
    ])
    .await;
    h.rename("Docs", "Docs2");
    h.settle().await;
    assert_eq!(
        h.remote(),
        [
            dir("disk:/Docs2"),
            dir("disk:/Docs2/Sub"),
            file("disk:/Docs2/Sub/a.txt", b"cloud"),
            file("disk:/Docs2x.txt", b"sibling"),
        ]
    );
    assert!(h.remote_trash().is_empty());
    assert!(h.local("Docs2/Sub/a.txt").exists() && !h.local("Docs").exists());
}

#[tokio::test]
async fn rename_survives_poll_and_materialize_before_it_reaches_the_server() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"cloud"))]).await;
    h.rename("a.txt", "b.txt");
    // The daemon may look at the folder before it receives the event.
    h.materialize().await;
    assert!(!h.local("a.txt").exists());
    h.events().await;
    for _ in 0..3 {
        h.poll().await;
        h.materialize().await;
    }
    assert!(h.local("b.txt").exists() && !h.local("a.txt").exists());
    h.settle().await;
    assert_eq!(h.remote(), [file("disk:/b.txt", b"cloud")]);
}

#[tokio::test]
async fn chained_and_swapped_renames_reach_the_server_in_order() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"A")), ("disk:/b.txt", Some(b"B"))]).await;
    h.rename("a.txt", "tmp.txt");
    h.rename("b.txt", "a.txt");
    h.rename("tmp.txt", "b.txt");
    h.settle().await;
    assert_eq!(
        h.remote(),
        [file("disk:/a.txt", b"B"), file("disk:/b.txt", b"A")]
    );
}

#[tokio::test]
async fn server_error_delays_rename_without_losing_it() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"cloud"))]).await;
    h.fail("/move", Some(503));
    h.rename("a.txt", "b.txt");
    h.settle().await;
    assert_eq!(h.remote(), [file("disk:/a.txt", b"cloud")]);
    assert!(h.local("b.txt").exists() && !h.local("a.txt").exists());

    h.fail("/move", None);
    tokio::time::sleep(Duration::from_millis(2100)).await;
    h.settle().await;
    assert_eq!(h.remote(), [file("disk:/b.txt", b"cloud")]);
}

#[tokio::test]
async fn rejected_rename_restores_the_old_name_with_content() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"cloud"))]).await;
    h.download("disk:/a.txt").await;
    h.fail("/move", Some(403));
    h.rename("a.txt", "b.txt");
    h.events().await;
    h.materialize().await;
    h.settle().await;
    assert_eq!(h.remote(), [file("disk:/a.txt", b"cloud")]);
    assert_eq!(std::fs::read(h.local("a.txt")).unwrap(), b"cloud");
    assert!(!h.local("b.txt").exists());
}

#[tokio::test]
async fn new_file_renamed_before_upload_is_uploaded_once() {
    let mut h = Harness::start(&[]).await;
    std::fs::write(h.local("draft.txt"), b"text").unwrap();
    h.events().await;
    h.rename("draft.txt", "final.txt");
    h.settle().await;
    assert_eq!(h.remote(), [file("disk:/final.txt", b"text")]);
    assert_eq!(std::fs::read(h.local("final.txt")).unwrap(), b"text");
}

#[tokio::test]
async fn saving_through_temporary_file_updates_the_target() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"old"))]).await;
    h.download("disk:/a.txt").await;
    std::fs::write(h.local("a.txt.new"), b"new").unwrap();
    h.rename("a.txt.new", "a.txt");
    h.settle().await;
    assert_eq!(h.remote(), [file("disk:/a.txt", b"new")]);
    assert!(h.engine.list_conflicts().await.unwrap().is_empty());
}

#[tokio::test]
async fn saving_with_backup_rename_keeps_the_new_content() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"old"))]).await;
    h.download("disk:/a.txt").await;
    h.rename("a.txt", "a.txt~");
    std::fs::write(h.local("a.txt"), b"new").unwrap();
    h.settle().await;
    assert_eq!(h.remote(), [file("disk:/a.txt", b"new")]);
    assert_eq!(std::fs::read(h.local("a.txt")).unwrap(), b"new");
}

#[tokio::test]
async fn moving_file_out_of_the_folder_puts_it_in_the_remote_trash() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"cloud"))]).await;
    let outside = tempfile::tempdir().unwrap();
    std::fs::rename(h.local("a.txt"), outside.path().join("a.txt")).unwrap();
    h.settle().await;
    assert!(h.remote().is_empty());
    assert_eq!(h.remote_trash(), ["disk:/a.txt"]);
    assert!(!h.local("a.txt").exists());
}

#[tokio::test]
async fn remote_rename_keeps_cached_content() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"cloud"))]).await;
    h.download("disk:/a.txt").await;
    {
        let mut disk = h.disk.0.lock().unwrap();
        let entry = disk.entries.remove("disk:/a.txt").unwrap();
        disk.entries.insert("disk:/b.txt".into(), entry);
    }
    h.poll().await;
    h.materialize().await;
    h.settle().await;
    assert_eq!(h.remote(), [file("disk:/b.txt", b"cloud")]);
    assert_eq!(std::fs::read(h.local("b.txt")).unwrap(), b"cloud");
}

#[tokio::test]
async fn placeholder_of_failed_download_does_not_replace_remote_file() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"cloud"))]).await;
    h.fail("/download", Some(500));
    h.engine.enqueue_download("disk:/a.txt").await.unwrap();
    h.work().await;
    h.rename("a.txt", "b.txt");
    h.settle().await;
    // Rewriting the placeholder's metadata also produces an upload event.
    std::fs::File::create(h.local("b.txt")).unwrap();
    h.settle().await;
    assert_eq!(h.remote(), [file("disk:/b.txt", b"cloud")]);
}

async fn assert_new_file_survives_failed_upload(status: u16) {
    let mut h = Harness::start(&[]).await;
    h.fail("/upload", Some(status));
    std::fs::write(h.local("new.txt"), b"precious").unwrap();
    h.events().await;
    let _ = h.engine.run_once().await;
    for _ in 0..3 {
        h.poll().await;
        h.materialize().await;
    }
    assert_eq!(std::fs::read(h.local("new.txt")).unwrap(), b"precious");
    assert_eq!(std::fs::read_dir(h.trash.path()).unwrap().count(), 0);

    h.fail("/upload", None);
    if status == 503 {
        tokio::time::sleep(Duration::from_millis(1100)).await;
    } else {
        // Permanent failures are not retried, but the next edit has to work.
        std::fs::write(h.local("new.txt"), b"precious!").unwrap();
    }
    h.settle().await;
    let expected = std::fs::read(h.local("new.txt")).unwrap();
    assert_eq!(h.remote(), [file("disk:/new.txt", &expected)]);
}

#[tokio::test]
async fn new_file_survives_temporary_upload_failure() {
    assert_new_file_survives_failed_upload(503).await;
}

#[tokio::test]
async fn new_file_survives_permanent_upload_failure() {
    assert_new_file_survives_failed_upload(507).await;
}

#[tokio::test]
async fn edited_file_deleted_remotely_is_not_trashed_before_upload() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"old"))]).await;
    h.download("disk:/a.txt").await;
    std::fs::write(h.local("a.txt"), b"edited").unwrap();
    h.events().await;
    h.disk.0.lock().unwrap().entries.clear();
    for _ in 0..3 {
        h.poll().await;
        h.materialize().await;
    }
    assert_eq!(std::fs::read(h.local("a.txt")).unwrap(), b"edited");
    h.settle().await;
    assert_eq!(h.remote(), [file("disk:/a.txt", b"edited")]);
}

#[tokio::test]
async fn unchanged_file_deleted_remotely_is_still_removed_locally() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"cloud"))]).await;
    h.download("disk:/a.txt").await;
    h.disk.0.lock().unwrap().entries.clear();
    h.settle().await;
    assert!(!h.local("a.txt").exists());
    assert!(h.trash.path().join("a.txt").exists());
}

#[tokio::test]
async fn relocate_tree_moves_queued_work_and_leaves_similar_paths() {
    let h = Harness::start(&[]).await;
    for path in ["disk:/Docs/a", "disk:/docs/b", "disk:/Docs_/c"] {
        h.index
            .upsert_item(&ItemInput {
                path: path.into(),
                parent_path: None,
                name: "x".into(),
                item_type: ItemType::File,
                size: None,
                modified: None,
                hash: None,
                resource_id: None,
                last_synced_hash: None,
                last_synced_modified: None,
            })
            .await
            .unwrap();
        h.engine.enqueue_upload(path).await.unwrap();
    }
    h.index
        .relocate_tree("disk:/Docs", "disk:/New")
        .await
        .unwrap();
    let mut paths = Vec::new();
    while let Some(op) = h.index.dequeue_op().await.unwrap() {
        assert!(h.index.get_item_by_path(&op.path).await.unwrap().is_some());
        paths.push(op.path);
    }
    assert_eq!(paths, ["disk:/New/a", "disk:/docs/b", "disk:/Docs_/c"]);
}

#[tokio::test]
async fn work_queued_offline_is_done_when_the_network_returns() {
    let mut h = Harness::start(&[("disk:/old.txt", Some(b"old"))]).await;
    // Nothing listens on this port.
    let offline = SyncEngine::new(
        YadiskClient::with_base_url("http://127.0.0.1:9", "token").unwrap(),
        h.index.clone(),
        h.cache.path().to_path_buf(),
    );
    std::fs::write(h.local("new.txt"), b"new").unwrap();
    std::fs::create_dir(h.local("Docs")).unwrap();
    std::fs::remove_file(h.local("old.txt")).unwrap();
    h.events().await;
    for _ in 0..7 {
        while offline.run_once().await.unwrap() {}
        sqlx::query("UPDATE ops_queue SET retry_at = NULL")
            .execute(h.index.pool())
            .await
            .unwrap();
    }
    h.settle().await;
    assert_eq!(
        h.remote(),
        [dir("disk:/Docs"), file("disk:/new.txt", b"new")]
    );
    assert_eq!(h.remote_trash(), ["disk:/old.txt"]);
}

#[tokio::test]
async fn failed_delete_is_retried_and_does_not_remove_a_recreated_file() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"old"))]).await;
    h.fail("DELETE", Some(503));
    std::fs::remove_file(h.local("a.txt")).unwrap();
    h.settle().await;
    assert!(!h.local("a.txt").exists(), "a file being deleted came back");

    std::fs::write(h.local("a.txt"), b"new").unwrap();
    h.settle().await;
    h.fail("DELETE", None);
    h.engine.retry_delayed_now().await.unwrap();
    h.settle().await;
    assert_eq!(h.remote_trash(), ["disk:/a.txt"]);
    assert_eq!(h.remote(), [file("disk:/a.txt", b"new")]);
    assert_eq!(std::fs::read(h.local("a.txt")).unwrap(), b"new");
}

#[tokio::test]
async fn created_folder_is_synced_and_remote_folders_are_not_created_again() {
    let mut h = Harness::start(&[]).await;
    h.disk.0.lock().unwrap().put("disk:/Remote", None);
    std::fs::create_dir(h.local("Local")).unwrap();
    h.settle().await;
    assert_eq!(h.remote(), [dir("disk:/Local"), dir("disk:/Remote")]);
    assert!(h.local("Remote").is_dir());
    for path in ["disk:/Local", "disk:/Remote"] {
        let state = h.engine.state_for_path(path).await.unwrap().unwrap();
        assert_ne!(state, crate::sync::engine::PathDisplayState::Error);
    }
    let log = h.disk.0.lock().unwrap().log.clone();
    assert!(!log.contains(&"PUT /v1/disk/resources disk:/Remote".to_string()));

    // Creating a folder that exists on the server is not an error either.
    h.engine.enqueue_mkdir("disk:/Remote").await.unwrap();
    assert!(h.engine.run_once().await.unwrap());
    assert!(!h.engine.has_active_or_queued_work().await.unwrap());
}

#[tokio::test]
async fn interrupted_operation_runs_again_after_restart() {
    let mut h = Harness::start(&[]).await;
    std::fs::write(h.local("a.txt"), b"text").unwrap();
    h.events().await;
    // The process dies while the operation is running.
    assert!(h.index.dequeue_op().await.unwrap().is_some());
    h.work().await;
    assert!(h.remote().is_empty());

    h.engine.recover_after_restart().await.unwrap();
    h.settle().await;
    assert_eq!(h.remote(), [file("disk:/a.txt", b"text")]);
}

#[tokio::test]
async fn upload_cancelled_by_shutdown_is_resumed() {
    let mut h = Harness::start(&[]).await;
    std::fs::write(h.local("a.txt"), b"text").unwrap();
    h.events().await;
    h.index.delete_ops_for_path("disk:/a.txt").await.unwrap();
    h.engine.recover_after_restart().await.unwrap();
    h.settle().await;
    assert_eq!(h.remote(), [file("disk:/a.txt", b"text")]);
}

#[tokio::test]
async fn independent_operations_run_in_parallel_and_related_ones_do_not() {
    let h = Harness::start(&[
        ("disk:/Docs", None),
        ("disk:/Docs/a.txt", Some(b"A")),
        ("disk:/b.txt", Some(b"B")),
    ])
    .await;
    h.disk.0.lock().unwrap().delay = Duration::from_millis(150);
    h.engine.enqueue_download("disk:/Docs/a.txt").await.unwrap();
    h.engine.enqueue_download("disk:/b.txt").await.unwrap();
    h.engine.enqueue_mkdir("disk:/Docs").await.unwrap();
    // The folder goes first, its file has to wait, the other file does not.
    let (first, second, third) = tokio::join!(
        h.engine.run_once(),
        h.engine.run_once(),
        h.engine.run_once()
    );
    assert_eq!(
        (first.unwrap(), second.unwrap(), third.unwrap()),
        (true, true, false)
    );
    let cached = |path: &str| h.cache.path().join(path).exists();
    assert!(cached("disk:/b.txt") && !cached("disk:/Docs/a.txt"));
    assert!(h.engine.run_once().await.unwrap());
    assert!(cached("disk:/Docs/a.txt"));
}

#[tokio::test]
async fn local_event_during_a_rejected_rename_does_not_block() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"cloud"))]).await;
    h.disk.0.lock().unwrap().delay = Duration::from_millis(100);
    h.fail("/move", Some(403));
    h.rename("a.txt", "b.txt");
    h.events().await;
    let both = async {
        tokio::join!(h.engine.run_once(), async {
            tokio::time::sleep(Duration::from_millis(30)).await;
            h.engine.enqueue_delete("disk:/b.txt").await
        })
    };
    let finished = tokio::time::timeout(Duration::from_secs(5), both).await;
    assert!(
        finished.is_ok(),
        "the rename and the local event block each other"
    );
}

/// Splits the local folder into the conflict copy's content and everything else.
fn conflict_copy(h: &Harness) -> Vec<u8> {
    let copies: Vec<_> = std::fs::read_dir(h.sync.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.to_string_lossy().contains("(conflict "))
        .collect();
    assert_eq!(copies.len(), 1, "expected one conflict copy: {copies:?}");
    std::fs::read(&copies[0]).unwrap()
}

fn assert_both_versions_kept(h: &Harness, local: &[u8], remote: &[u8]) {
    assert_eq!(std::fs::read(h.local("a.txt")).unwrap(), remote);
    assert_eq!(conflict_copy(h), local);
    let mut contents: Vec<_> = h.remote().into_iter().map(|(_, c)| c.unwrap()).collect();
    let mut expected = vec![local.to_vec(), remote.to_vec()];
    contents.sort();
    expected.sort();
    assert_eq!(contents, expected);
}

#[tokio::test]
async fn edits_on_both_sides_are_both_kept_even_after_a_poll() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"base"))]).await;
    h.download("disk:/a.txt").await;
    std::fs::write(h.local("a.txt"), b"local edit").unwrap();
    h.events().await;
    h.disk.0.lock().unwrap().put("disk:/a.txt", Some(b"remote"));
    h.poll().await;
    h.settle().await;
    assert_both_versions_kept(&h, b"local edit", b"remote");
    assert_eq!(h.engine.list_conflicts().await.unwrap().len(), 1);
}

#[tokio::test]
async fn remote_update_reaches_the_local_file() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"one"))]).await;
    h.download("disk:/a.txt").await;
    h.disk.0.lock().unwrap().put("disk:/a.txt", Some(b"two"));
    h.settle().await;
    assert_eq!(std::fs::read(h.local("a.txt")).unwrap(), b"two");

    std::fs::write(h.local("a.txt"), b"three").unwrap();
    h.settle().await;
    assert_eq!(h.remote(), [file("disk:/a.txt", b"three")]);
    assert!(h.engine.list_conflicts().await.unwrap().is_empty());
}

#[tokio::test]
async fn edit_made_while_an_update_is_queued_is_not_overwritten() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"base"))]).await;
    h.download("disk:/a.txt").await;
    h.disk.0.lock().unwrap().put("disk:/a.txt", Some(b"remote"));
    h.poll().await;
    std::fs::write(h.local("a.txt"), b"local edit").unwrap();
    h.settle().await;
    assert_both_versions_kept(&h, b"local edit", b"remote");
}

#[tokio::test]
async fn uploaded_file_is_not_downloaded_again() {
    let mut h = Harness::start(&[]).await;
    std::fs::write(h.local("a.txt"), b"text").unwrap();
    h.settle().await;
    assert_eq!(h.remote(), [file("disk:/a.txt", b"text")]);
    let log = h.disk.0.lock().unwrap().log.clone();
    assert!(
        !log.iter().any(|line| line.contains("/download")),
        "{log:?}"
    );
}

#[tokio::test]
async fn retry_after_failed_upload_sends_the_edit() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"old"))]).await;
    h.download("disk:/a.txt").await;
    h.fail("/upload", Some(507));
    std::fs::write(h.local("a.txt"), b"edited").unwrap();
    h.settle().await;
    assert_eq!(h.remote(), [file("disk:/a.txt", b"old")]);

    h.fail("/upload", None);
    h.engine.retry_path("disk:/a.txt").await.unwrap();
    h.settle().await;
    assert_eq!(h.remote(), [file("disk:/a.txt", b"edited")]);
    assert_eq!(std::fs::read(h.local("a.txt")).unwrap(), b"edited");
}

#[tokio::test]
async fn offline_copy_is_removed_only_without_unsynced_changes() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"old"))]).await;
    h.download("disk:/a.txt").await;
    std::fs::write(h.local("a.txt"), b"edited").unwrap();
    h.events().await;
    assert!(matches!(
        h.engine.evict_path("disk:/a.txt").await,
        Err(EngineError::UnsyncedChanges { .. })
    ));
    h.settle().await;
    assert_eq!(h.remote(), [file("disk:/a.txt", b"edited")]);

    h.engine.evict_path("disk:/a.txt").await.unwrap();
    h.settle().await;
    assert_eq!(std::fs::read(h.local("a.txt")).unwrap(), b"");
    assert_eq!(h.remote(), [file("disk:/a.txt", b"edited")]);

    // An edit made before the copy is actually removed.
    h.download("disk:/a.txt").await;
    h.engine.evict_path("disk:/a.txt").await.unwrap();
    std::fs::write(h.local("a.txt"), b"late edit").unwrap();
    h.materialize().await;
    h.settle().await;
    assert_both_versions_kept(&h, b"late edit", b"edited");
}

#[tokio::test]
async fn text_written_into_a_placeholder_does_not_replace_the_remote_file() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"remote"))]).await;
    std::fs::write(h.local("a.txt"), b"typed").unwrap();
    // Materialization may notice the file before its event arrives.
    h.materialize().await;
    h.settle().await;
    assert_both_versions_kept(&h, b"typed", b"remote");
}

#[tokio::test]
async fn local_copy_of_unknown_version_is_kept_next_to_the_remote_one() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"new"))]).await;
    h.download("disk:/a.txt").await;
    // An index from before local versions were recorded, with a stale file.
    std::fs::write(h.local("a.txt"), b"stale").unwrap();
    while h.watcher.as_mut().unwrap().1.try_recv().is_ok() {}
    sqlx::query("DELETE FROM local_files")
        .execute(h.index.pool())
        .await
        .unwrap();
    h.materialize().await;
    h.settle().await;
    assert_both_versions_kept(&h, b"stale", b"new");
}

#[tokio::test]
async fn cache_of_a_remotely_deleted_file_is_removed() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"cloud"))]).await;
    h.download("disk:/a.txt").await;
    assert!(h.cache.path().join("disk:/a.txt").exists());
    h.disk.0.lock().unwrap().entries.clear();
    h.settle().await;
    assert!(!h.cache.path().join("disk:/a.txt").exists());
}

/// A folder tree next to the sync folder, on the same file system.
fn outside_tree() -> tempfile::TempDir {
    let outside = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(outside.path().join("New/Sub")).unwrap();
    std::fs::write(outside.path().join("New/a.txt"), b"A").unwrap();
    std::fs::write(outside.path().join("New/Sub/b.txt"), b"B").unwrap();
    outside
}

fn new_tree() -> [(String, Option<Vec<u8>>); 4] {
    [
        dir("disk:/New"),
        dir("disk:/New/Sub"),
        file("disk:/New/Sub/b.txt", b"B"),
        file("disk:/New/a.txt", b"A"),
    ]
}

#[tokio::test]
async fn folder_moved_in_is_uploaded_with_its_content() {
    let mut h = Harness::start(&[]).await;
    let outside = outside_tree();
    std::fs::rename(outside.path().join("New"), h.local("New")).unwrap();
    h.settle().await;
    assert_eq!(h.remote(), new_tree());
    assert!(h.engine.list_conflicts().await.unwrap().is_empty());
}

#[tokio::test]
async fn files_without_events_are_found_by_the_periodic_scan() {
    let mut h = Harness::start(&[]).await;
    std::fs::create_dir_all(h.local("New/Sub")).unwrap();
    std::fs::write(h.local("New/a.txt"), b"A").unwrap();
    std::fs::write(h.local("New/Sub/b.txt"), b"B").unwrap();
    h.watcher = Some(start_notify_watcher(h.sync.path()).unwrap());
    h.settle().await;
    assert_eq!(h.remote(), new_tree());
}

#[tokio::test]
async fn changes_made_while_stopped_are_synced() {
    let mut h = Harness::start(&[
        ("disk:/Docs", None),
        ("disk:/Docs/cloud.txt", Some(b"cloud")),
        ("disk:/edit.txt", Some(b"old")),
        ("disk:/gone.txt", Some(b"gone")),
        ("disk:/keep.txt", Some(b"keep")),
        ("disk:/name.txt", Some(b"name")),
    ])
    .await;
    h.download("disk:/edit.txt").await;
    h.while_stopped(|h| {
        h.rename("Docs", "Papers");
        h.rename("Papers/cloud.txt", "Papers/renamed.txt");
        h.rename("name.txt", "other.txt");
        std::fs::write(h.local("edit.txt"), b"new text").unwrap();
        std::fs::remove_file(h.local("gone.txt")).unwrap();
        std::fs::create_dir(h.local("Fresh")).unwrap();
        std::fs::write(h.local("Fresh/file.txt"), b"fresh").unwrap();
    })
    .await;
    h.settle().await;
    assert_eq!(
        h.remote(),
        [
            dir("disk:/Fresh"),
            file("disk:/Fresh/file.txt", b"fresh"),
            dir("disk:/Papers"),
            file("disk:/Papers/renamed.txt", b"cloud"),
            file("disk:/edit.txt", b"new text"),
            file("disk:/keep.txt", b"keep"),
            file("disk:/other.txt", b"name"),
        ]
    );
    assert_eq!(h.remote_trash(), ["disk:/gone.txt"]);
    assert!(!h.local("gone.txt").exists() && !h.local("Docs").exists());
}

#[tokio::test]
async fn emptied_or_replaced_sync_folder_does_not_delete_remote_files() {
    let remote = [
        ("disk:/a.txt", Some(&b"A"[..])),
        ("disk:/b.txt", Some(b"B")),
    ];
    let mut h = Harness::start(&remote).await;
    h.while_stopped(|h| {
        std::fs::remove_file(h.local("a.txt")).unwrap();
        std::fs::remove_file(h.local("b.txt")).unwrap();
    })
    .await;
    h.settle().await;
    assert_eq!(h.remote().len(), 2);
    assert!(h.local("a.txt").exists() && h.local("b.txt").exists());

    h.while_stopped(|h| {
        std::fs::remove_dir_all(h.sync.path()).unwrap();
        std::fs::create_dir(h.sync.path()).unwrap();
        std::fs::write(h.local("a.txt"), b"").unwrap();
    })
    .await;
    h.settle().await;
    assert!(h.remote_trash().is_empty());
    assert_eq!(h.remote().len(), 2);
}

#[tokio::test]
async fn folder_being_deleted_does_not_come_back() {
    let mut h = Harness::start(&[("disk:/Docs", None), ("disk:/Docs/a.txt", Some(b"A"))]).await;
    h.fail("DELETE", Some(503));
    std::fs::remove_dir_all(h.local("Docs")).unwrap();
    h.settle().await;
    assert!(!h.local("Docs").exists());
    h.fail("DELETE", None);
    h.engine.retry_delayed_now().await.unwrap();
    h.settle().await;
    assert!(h.remote().is_empty());
    assert!(!h.local("Docs").exists());
}

#[tokio::test]
async fn file_lost_together_with_its_cache_is_downloaded_again() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"A")), ("disk:/b.txt", Some(b"B"))]).await;
    h.download("disk:/a.txt").await;
    h.download("disk:/b.txt").await;
    sqlx::query("DELETE FROM local_files")
        .execute(h.index.pool())
        .await
        .unwrap();
    h.while_stopped(|h| {
        std::fs::remove_dir_all(h.cache.path().join("disk:")).unwrap();
        std::fs::remove_file(h.local("a.txt")).unwrap();
    })
    .await;
    h.settle().await;
    assert_eq!(std::fs::read(h.local("a.txt")).unwrap(), b"A");
    assert_eq!(std::fs::read(h.local("b.txt")).unwrap(), b"B");
    assert_eq!(h.remote().len(), 2);
    assert!(h.remote_trash().is_empty());
}

#[tokio::test]
async fn display_states_agree_with_the_state_of_each_path() {
    let mut h = Harness::start(&[
        ("disk:/Empty", None),
        ("disk:/Mixed", None),
        ("disk:/Mixed/Full", None),
        ("disk:/Mixed/Full/a.txt", Some(b"A")),
        ("disk:/Mixed/b.txt", Some(b"B")),
        ("disk:/c.txt", Some(b"C")),
    ])
    .await;
    h.download("disk:/Mixed/Full/a.txt").await;
    let states = h.engine.display_states("disk:/").await.unwrap();
    assert_eq!(states.len(), 6);
    for (path, state) in &states {
        assert_eq!(
            h.engine.state_for_path(path).await.unwrap(),
            Some(*state),
            "{path}"
        );
    }
    let state = |path: &str| states.iter().find(|(p, _)| p == path).unwrap().1;
    use crate::sync::engine::PathDisplayState;
    assert_eq!(state("disk:/Mixed"), PathDisplayState::Partial);
    assert_eq!(state("disk:/Mixed/Full"), PathDisplayState::Cached);
}

#[tokio::test]
async fn opened_file_is_offline_only_after_the_user_asks_for_it() {
    use crate::sync::engine::PathDisplayState;
    let mut h = Harness::start(&[("disk:/D", None), ("disk:/D/a.txt", Some(b"A"))]).await;
    h.engine.enqueue_download("disk:/D/a.txt").await.unwrap();
    h.settle().await;
    assert!(h.engine.set_evicts_cache(true));
    assert!(!h.engine.set_evicts_cache(true));
    for (pin, expected) in [
        (false, PathDisplayState::Temporary),
        (true, PathDisplayState::Cached),
    ] {
        if pin {
            h.disk.0.lock().unwrap().log.clear();
            h.engine.keep_offline("disk:/D/a.txt").await.unwrap();
            h.settle().await;
            let log = h.disk.0.lock().unwrap().log.clone();
            assert!(
                !log.iter().any(|line| line.contains("/download")),
                "{log:?}"
            );
        }
        for path in ["disk:/D", "disk:/D/a.txt"] {
            assert_eq!(h.engine.state_for_path(path).await.unwrap(), Some(expected));
        }
    }
}

#[tokio::test]
async fn retrying_a_folder_downloads_only_what_has_failed() {
    use crate::sync::engine::PathDisplayState;
    let mut h = Harness::start(&[
        ("disk:/D", None),
        ("disk:/D/a.txt", Some(b"A")),
        ("disk:/D/b.txt", Some(b"B")),
    ])
    .await;
    h.fail("/download", Some(404));
    h.engine.enqueue_download("disk:/D/a.txt").await.unwrap();
    h.settle().await;
    let state = |path| h.engine.state_for_path(path);
    assert_eq!(
        state("disk:/D").await.unwrap(),
        Some(PathDisplayState::Error)
    );
    let problems = h.engine.list_problems().await.unwrap();
    assert_eq!(problems.len(), 1);
    assert_eq!(problems[0].0, "disk:/D/a.txt");
    assert!(problems[0].1.as_ref().unwrap().contains("404"));
    h.fail("/download", None);
    h.engine.retry_path("disk:/D").await.unwrap();
    assert!(h.engine.list_problems().await.unwrap().is_empty());
    h.settle().await;
    let state = |path| h.engine.state_for_path(path);
    assert_eq!(
        state("disk:/D/a.txt").await.unwrap(),
        Some(PathDisplayState::Cached)
    );
    assert_eq!(
        state("disk:/D/b.txt").await.unwrap(),
        Some(PathDisplayState::CloudOnly)
    );
    assert!(h.engine.list_problems().await.unwrap().is_empty());
    // Nothing is left to repeat.
    h.engine.retry_path("disk:/D").await.unwrap();
    h.settle().await;
    assert_eq!(
        h.engine.state_for_path("disk:/D/b.txt").await.unwrap(),
        Some(PathDisplayState::CloudOnly)
    );
}

fn folder(h: &Harness) -> SyncFolder {
    SyncFolder::new(
        h.sync.path().to_path_buf(),
        h.cache.path().to_path_buf(),
        "disk:/".into(),
    )
}

#[tokio::test]
async fn folder_handed_to_a_mount_is_emptied_and_filled_again() {
    let mut h = Harness::start(&[
        ("disk:/Docs", None),
        ("disk:/Docs/a.txt", Some(b"A")),
        ("disk:/b.txt", Some(b"B")),
        ("disk:/c.txt", Some(b"C")),
    ])
    .await;
    h.download("disk:/Docs/a.txt").await;
    let folder = folder(&h);
    // The first synchronization is not finished.
    folder.prepare_for_mount(&h.engine).await.unwrap_err();
    assert!(!folder.belongs_to_mount(&h.engine).await.unwrap());
    folder.in_sync.store(true, Ordering::SeqCst);

    h.watcher = None;
    folder.prepare_for_mount(&h.engine).await.unwrap();
    assert_eq!(std::fs::read_dir(h.sync.path()).unwrap().count(), 0);
    assert!(folder.belongs_to_mount(&h.engine).await.unwrap());
    // Repeated after a restart of the mount.
    folder.prepare_for_mount(&h.engine).await.unwrap();

    h.engine.remove_path("disk:/b.txt").await.unwrap();
    h.work().await;
    let before = h.remote();
    h.while_stopped(|_| {}).await;
    h.settle().await;
    assert_eq!(h.remote(), before);
    assert_eq!(h.remote_trash(), ["disk:/b.txt"]);
    assert_eq!(std::fs::read(h.local("Docs/a.txt")).unwrap(), b"A");
    assert!(h.local("c.txt").exists() && !h.local("b.txt").exists());
}

#[tokio::test]
async fn folder_with_unsynced_files_is_not_handed_to_a_mount() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"A"))]).await;
    h.download("disk:/a.txt").await;
    let folder = folder(&h);
    folder.in_sync.store(true, Ordering::SeqCst);

    std::fs::write(h.local("new.txt"), b"new").unwrap();
    folder.prepare_for_mount(&h.engine).await.unwrap_err();
    std::fs::remove_file(h.local("new.txt")).unwrap();
    std::fs::write(h.local("a.txt"), b"edited").unwrap();
    folder.prepare_for_mount(&h.engine).await.unwrap_err();
    assert_eq!(std::fs::read(h.local("a.txt")).unwrap(), b"edited");

    h.settle().await;
    folder.prepare_for_mount(&h.engine).await.unwrap();
    assert!(!h.local("a.txt").exists());
    assert_eq!(h.remote(), [file("disk:/a.txt", b"edited")]);
}

#[test]
fn recognizes_its_own_mount_only() {
    let table = "22 1 8:1 / / rw - ext4 /dev/sda1 rw\n\
        90 22 0:50 / /home/u/Yandex\\040Disk rw,nosuid shared:9 - fuse yadisk-fuse rw,user_id=1\n\
        91 22 0:51 / /mnt/other rw - fuse.sshfs host: rw\n";
    assert!(is_mounted_in(table, Path::new("/home/u/Yandex Disk")));
    assert!(!is_mounted_in(table, Path::new("/mnt/other")));
    assert!(!is_mounted_in(table, Path::new("/home/u")));
    let covered = format!("{table}92 90 0:52 / /home/u/Yandex\\040Disk rw - tmpfs tmpfs rw\n");
    assert!(!is_mounted_in(&covered, Path::new("/home/u/Yandex Disk")));
}

struct AcceptingStore;

impl TokenStore for AcceptingStore {
    fn save(&self, _: &OAuthState) -> Result<(), StorageError> {
        Ok(())
    }
}

async fn sign_in(h: &Harness, uid: &'static str) {
    h.disk.0.lock().unwrap().uid = Some(uid);
    let state = OAuthState::from_access_token(format!("token of {uid}"));
    h.engine
        .sign_in(state, Arc::new(AcceptingStore))
        .await
        .unwrap();
}

/// Like `Harness::start`, but signed in to the account "1".
async fn start_with_account(remote: &[(&str, Option<&[u8]>)]) -> Harness {
    let mut h = Harness::start(remote).await;
    let provider = TokenProvider::new(OAuthState::from_access_token("old"), None);
    h.engine = SyncEngine::new(
        YadiskClient::with_base_url(&h._server.uri(), "unused").unwrap(),
        h.index.clone(),
        h.cache.path().to_path_buf(),
    )
    .with_token_provider(Arc::new(AsyncMutex::new(provider)));
    sign_in(&h, "1").await;
    assert_eq!(h.engine.auth_status(), AuthStatus::SignedIn);
    h
}

#[tokio::test]
async fn files_of_two_accounts_are_never_mixed() {
    let mut h = start_with_account(&[
        ("disk:/Docs", None),
        ("disk:/Docs/a.txt", Some(b"A")),
        ("disk:/cloud.txt", Some(b"cloud")),
    ])
    .await;
    h.download("disk:/Docs/a.txt").await;
    h.engine.sign_out().await;

    // The other Disk has a file with the same name.
    let first = std::mem::take(&mut h.disk.0.lock().unwrap().entries);
    h.disk
        .0
        .lock()
        .unwrap()
        .put("disk:/cloud.txt", Some(b"other"));
    sign_in(&h, "2").await;
    assert_eq!(h.engine.auth_status(), AuthStatus::OtherAccount);
    let requests = h.disk.0.lock().unwrap().log.len();
    std::fs::write(h.local("Docs/a.txt"), b"edited").unwrap();
    std::fs::write(h.local("new.txt"), b"new").unwrap();
    for _ in 0..3 {
        h.events().await;
        h.work().await;
        let listing = h.engine.sync_directory_incremental("disk:/").await;
        assert!(matches!(listing, Err(EngineError::OtherAccount)));
        h.materialize().await;
    }
    assert_eq!(h.remote(), [file("disk:/cloud.txt", b"other")]);
    assert_eq!(h.disk.0.lock().unwrap().log.len(), requests);
    assert!(h.local("cloud.txt").exists());

    // Back to the first account: everything goes on where it stopped.
    h.engine.sign_out().await;
    let second = std::mem::replace(&mut h.disk.0.lock().unwrap().entries, first);
    sign_in(&h, "1").await;
    h.settle().await;
    let first_content = [
        dir("disk:/Docs"),
        file("disk:/Docs/a.txt", b"edited"),
        file("disk:/cloud.txt", b"cloud"),
        file("disk:/new.txt", b"new"),
    ];
    assert_eq!(h.remote(), first_content);

    // The user decides to go on with the second one.
    let folder = folder(&h);
    folder.in_sync.store(true, Ordering::SeqCst);
    folder.switch_account(&h.engine).await.unwrap_err();
    std::fs::write(h.local("new.txt"), b"not uploaded").unwrap();
    h.engine.sign_out().await;
    h.disk.0.lock().unwrap().entries = second;
    sign_in(&h, "2").await;
    h.watcher = None;
    let kept = folder.switch_account(&h.engine).await.unwrap();
    assert_eq!(h.engine.auth_status(), AuthStatus::SignedIn);
    assert_eq!(std::fs::read(kept.join("Docs/a.txt")).unwrap(), b"edited");
    assert_eq!(
        std::fs::read(kept.join("new.txt")).unwrap(),
        b"not uploaded"
    );
    assert!(!kept.join("cloud.txt").exists(), "an empty placeholder");
    h.while_stopped(|_| {}).await;
    h.settle().await;
    h.download("disk:/cloud.txt").await;
    assert_eq!(h.remote(), [file("disk:/cloud.txt", b"other")]);
    assert_eq!(std::fs::read(h.local("cloud.txt")).unwrap(), b"other");
    assert_eq!(std::fs::read_dir(h.sync.path()).unwrap().count(), 1);
    assert!(h.remote_trash().is_empty());
    std::fs::remove_dir_all(kept).unwrap();
}

#[tokio::test]
async fn nothing_is_sent_while_the_account_is_not_confirmed() {
    let h = start_with_account(&[("disk:/a.txt", Some(b"A"))]).await;
    h.engine.sign_out().await;
    h.fail("GET /v1/disk ", Some(503));
    sign_in(&h, "2").await;
    h.engine.remove_path("disk:/a.txt").await.unwrap();
    h.work().await;
    assert!(h.engine.sync_directory_incremental("disk:/").await.is_err());
    assert_eq!(h.remote(), [file("disk:/a.txt", b"A")]);
    // The right account after all.
    h.disk.0.lock().unwrap().uid = Some("1");
    h.fail("GET /v1/disk ", None);
    h.poll().await;
    h.work().await;
    assert!(h.remote().is_empty());
}

#[tokio::test]
async fn index_reports_changes_and_an_unchanged_listing_makes_none() {
    let dir = tempfile::tempdir().unwrap();
    let index = IndexStore::open(&dir.path().join("index.db"))
        .await
        .unwrap();
    let mut h = Harness::start(&[("disk:/D", None), ("disk:/D/a.txt", Some(b"A"))]).await;
    h.index = index.clone();
    h.engine = SyncEngine::new(
        YadiskClient::with_base_url(&h._server.uri(), "token").unwrap(),
        index.clone(),
        h.cache.path().to_path_buf(),
    );
    let empty = index.changes().unwrap();
    h.poll().await;
    let listed = index.changes().unwrap();
    assert!(listed > empty);
    h.poll().await;
    h.engine.display_states("disk:/").await.unwrap();
    assert!(!h.engine.run_once().await.unwrap());
    assert_eq!(index.changes().unwrap(), listed);

    h.disk.0.lock().unwrap().put("disk:/D/a.txt", Some(b"B"));
    h.poll().await;
    assert!(index.changes().unwrap() > listed);
    let known = index
        .get_item_by_path("disk:/D/a.txt")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(known.hash.unwrap(), format!("{:x}", md5::compute(b"B")));
}

#[test]
fn passes_follow_changes_and_long_listings_are_rare() {
    let mut watch = IndexWatch::default();
    let passes = |watch: &mut IndexWatch, changes| {
        (0..10).filter(|_| watch.needs_pass(changes)).count() as u32
    };
    assert_eq!(passes(&mut watch, Some(0)), PASSES_AFTER_CHANGE);
    assert_eq!(passes(&mut watch, Some(0)), 0);
    assert_eq!(passes(&mut watch, Some(1)), PASSES_AFTER_CHANGE);
    watch.repeat();
    assert_eq!(passes(&mut watch, Some(1)), PASSES_AFTER_CHANGE);
    assert_eq!(passes(&mut watch, None), 10);

    let configured = Duration::from_secs(15);
    let pause = |seconds| pause_after_listing(configured, Duration::from_secs(seconds)).as_secs();
    assert_eq!((pause(0), pause(10), pause(3600)), (15, 90, 600));
}

#[tokio::test]
async fn saving_again_while_an_upload_finishes_is_not_a_conflict() {
    let h = Harness::start(&[("disk:/a.txt", Some(b"v1"))]).await;
    let staged = h.cache.path().join("staged");
    std::fs::write(&staged, b"v2").unwrap();
    h.engine
        .commit_file("disk:/a.txt", &staged, None)
        .await
        .unwrap();
    let base = format!("{:x}", md5::compute(b"v1"));
    let item = h.index.get_item_by_path("disk:/a.txt").await.unwrap();
    h.index
        .set_synced_version(item.unwrap().id, Some(&base), None)
        .await
        .unwrap();

    // The server stores a request before its answer arrives.
    h.disk.0.lock().unwrap().delay = Duration::from_millis(300);
    let save_again = async {
        while h.disk.0.lock().unwrap().entries["disk:/a.txt"].content != Some(b"v2".to_vec()) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        std::fs::write(&staged, b"v3").unwrap();
        h.engine
            .commit_file("disk:/a.txt", &staged, None)
            .await
            .unwrap();
    };
    let (uploaded, ()) = tokio::join!(h.engine.run_once(), save_again);
    uploaded.unwrap();
    h.disk.0.lock().unwrap().delay = Duration::ZERO;
    while h.engine.run_once().await.unwrap() {}

    assert_eq!(
        h.remote(),
        [("disk:/a.txt".to_string(), Some(b"v3".to_vec()))]
    );
    assert!(h.engine.list_conflicts().await.unwrap().is_empty());
}

#[tokio::test]
async fn only_a_file_the_user_keeps_offline_is_pinned() {
    let h = Harness::start(&[
        ("disk:/D", None),
        ("disk:/D/kept.txt", Some(b"kept")),
        ("disk:/opened.txt", Some(b"open")),
        ("disk:/own.txt", Some(b"old")),
    ])
    .await;
    h.engine.keep_offline("disk:/D").await.unwrap();
    h.engine.enqueue_download("disk:/opened.txt").await.unwrap();
    let staged = h.cache.path().join("staged");
    std::fs::write(&staged, b"new").unwrap();
    let base = h.index.get_item_by_path("disk:/own.txt").await.unwrap();
    h.engine
        .commit_file("disk:/own.txt", &staged, base.unwrap().hash.as_deref())
        .await
        .unwrap();
    h.work().await;

    run_cache_eviction_once(&h.engine, h.cache.path(), "disk:/", 0)
        .await
        .unwrap();
    let cached = |path| {
        crate::sync::paths::cache_path_for(h.cache.path(), path)
            .unwrap()
            .exists()
    };
    assert!(cached("disk:/D/kept.txt"));
    assert!(!cached("disk:/opened.txt") && !cached("disk:/own.txt"));
    assert_eq!(
        h.disk.0.lock().unwrap().entries["disk:/own.txt"].content,
        Some(b"new".to_vec())
    );
    // The next listing must not bring them back.
    h.poll().await;
    h.work().await;
    assert!(!cached("disk:/opened.txt") && cached("disk:/D/kept.txt"));
}

#[tokio::test]
async fn folder_for_a_mount_stays_empty_and_old_files_are_uploaded_first() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"A")), ("disk:/b.txt", Some(b"B"))]).await;
    h.download("disk:/a.txt").await;
    let folder = folder(&h).with_mount(true);
    // Files from the time before the mount.
    assert!(!folder.belongs_to_mount(&h.engine).await.unwrap());
    folder.prepare_for_mount(&h.engine).await.unwrap_err();
    std::fs::write(h.local("new.txt"), b"new").unwrap();
    h.settle().await;
    folder.in_sync.store(true, Ordering::SeqCst);
    h.watcher = None;
    folder.prepare_for_mount(&h.engine).await.unwrap();
    assert!(folder.belongs_to_mount(&h.engine).await.unwrap());
    let expected = [
        file("disk:/a.txt", b"A"),
        file("disk:/b.txt", b"B"),
        file("disk:/new.txt", b"new"),
    ];
    assert_eq!(h.remote(), expected);

    // Without the mount the folder does not fill up with empty files, however
    // long that takes, and an empty folder does not mean deleted files.
    h.engine.set_sync_meta(MOUNT_KEY, "0").await.unwrap();
    assert!(folder.belongs_to_mount(&h.engine).await.unwrap());
    folder.prepare_for_mount(&h.engine).await.unwrap();
    let leftovers = h.engine.list_tree("disk:/").await.unwrap();
    assert!(leftovers.iter().all(|entry| entry.local.is_none()));
    assert_eq!(h.remote(), expected);
}

#[tokio::test]
async fn files_of_the_previous_account_are_kept_when_there_is_a_mount() {
    let h = start_with_account(&[("disk:/D", None), ("disk:/D/a.txt", Some(b"A"))]).await;
    h.engine.enqueue_download("disk:/D/a.txt").await.unwrap();
    h.work().await;
    let folder = folder(&h).with_mount(true);
    std::fs::remove_dir_all(h.local("D")).unwrap();
    h.engine.sign_out().await;
    let staged = h.cache.path().join("staged");
    std::fs::write(&staged, b"edited").unwrap();
    h.engine
        .commit_file("disk:/D/a.txt", &staged, None)
        .await
        .unwrap();
    h.disk.0.lock().unwrap().entries.clear();
    h.disk.0.lock().unwrap().put("disk:/other.txt", Some(b"o"));
    sign_in(&h, "2").await;

    let staging = h.cache.path().join(FUSE_STAGING_DIR);
    std::fs::create_dir(&staging).unwrap();
    std::fs::write(staging.join("1-1"), b"open").unwrap();
    folder.switch_account(&h.engine).await.unwrap_err();
    std::fs::remove_dir_all(&staging).unwrap();

    let kept = folder.switch_account(&h.engine).await.unwrap();
    assert_eq!(std::fs::read(kept.join("D/a.txt")).unwrap(), b"edited");
    h.poll().await;
    h.work().await;
    assert_eq!(h.remote(), [file("disk:/other.txt", b"o")]);
    std::fs::remove_dir_all(kept).unwrap();
}

#[tokio::test]
async fn interrupted_update_of_an_own_file_does_not_empty_it() {
    let mut h = Harness::start(&[]).await;
    std::fs::write(h.local("a.txt"), b"v1").unwrap();
    h.settle().await;
    h.disk
        .0
        .lock()
        .unwrap()
        .put("disk:/a.txt", Some(b"version 2"));
    h.poll().await;
    // The daemon stops during the download.
    let op = h.index.dequeue_op().await.unwrap();
    h.index.complete_op(&op.unwrap()).await.unwrap();
    h.engine.recover_after_restart().await.unwrap();
    h.settle().await;
    assert_eq!(std::fs::read(h.local("a.txt")).unwrap(), b"version 2");
}

impl Harness {
    /// Saves a file the way the FUSE mount does.
    async fn save(&self, path: &str, content: &[u8]) {
        let staged = self.cache.path().join("staged");
        std::fs::write(&staged, content).unwrap();
        let known = self.index.get_item_by_path(path).await.unwrap();
        let base = known.and_then(|item| item.last_synced_hash);
        self.engine
            .commit_file(path, &staged, base.as_deref())
            .await
            .unwrap();
    }

    fn cached(&self, path: &str) -> Option<Vec<u8>> {
        std::fs::read(self.cache.path().join(path)).ok()
    }

    fn has_remote_content(&self, content: &[u8]) -> bool {
        self.remote()
            .iter()
            .any(|(_, found)| found.as_deref() == Some(content))
    }

    fn remote_rename(&self, from: &str, to: &str) {
        let mut disk = self.disk.0.lock().unwrap();
        let entry = disk.entries.remove(from).unwrap();
        disk.entries.insert(to.to_string(), entry);
    }

    async fn download_all(&self, paths: &[&str]) {
        for path in paths {
            self.engine.keep_offline(path).await.unwrap();
        }
        self.work().await;
    }

    async fn finish(&self) {
        for _ in 0..3 {
            self.engine.retry_delayed_now().await.unwrap();
            self.work().await;
            self.poll().await;
        }
    }
}

const UPLOAD: &str = "GET /v1/disk/resources/upload";

#[tokio::test]
async fn keeping_a_folder_offline_keeps_unsynced_edits() {
    for status in [403, 503] {
        let h = Harness::start(&[("disk:/D", None), ("disk:/D/a.txt", Some(b"old"))]).await;
        h.download_all(&["disk:/D/a.txt"]).await;
        h.fail(UPLOAD, Some(status));
        h.save("disk:/D/a.txt", b"edit").await;
        h.work().await;
        h.engine.keep_offline("disk:/D").await.unwrap();
        h.work().await;
        assert_eq!(h.cached("disk:/D/a.txt").as_deref(), Some(&b"edit"[..]));
        h.fail(UPLOAD, None);
        // A rejected upload is repeated only on request.
        h.engine.keep_offline("disk:/D").await.unwrap();
        h.finish().await;
        assert!(h.has_remote_content(b"edit"), "{status}");
    }
}

#[tokio::test]
async fn remote_rename_over_an_unsynced_edit_keeps_both() {
    let h = Harness::start(&[("disk:/a.txt", Some(b"A")), ("disk:/b.txt", Some(b"B"))]).await;
    h.download_all(&["disk:/a.txt", "disk:/b.txt"]).await;
    h.fail(UPLOAD, Some(503));
    h.save("disk:/a.txt", b"edit of a").await;
    h.save("disk:/b.txt", b"edit of b").await;
    h.work().await;
    h.remote_rename("disk:/b.txt", "disk:/a.txt");
    h.poll().await;
    h.fail(UPLOAD, None);
    h.finish().await;
    assert!(h.has_remote_content(b"edit of a"));
    assert!(h.has_remote_content(b"edit of b"));
    assert!(h.has_remote_content(b"B"));
}

#[tokio::test]
async fn names_swapped_in_the_cloud_do_not_mix_up_contents() {
    for edited in [false, true] {
        let h = Harness::start(&[("disk:/a.txt", Some(b"A")), ("disk:/b.txt", Some(b"B"))]).await;
        h.download_all(&["disk:/a.txt", "disk:/b.txt"]).await;
        if edited {
            h.fail(UPLOAD, Some(503));
            h.save("disk:/a.txt", b"edit").await;
            h.work().await;
        }
        h.remote_rename("disk:/a.txt", "disk:/t");
        h.remote_rename("disk:/b.txt", "disk:/a.txt");
        h.remote_rename("disk:/t", "disk:/b.txt");
        h.poll().await;
        let moved: &[u8] = if edited { b"edit" } else { b"A" };
        assert_eq!(h.cached("disk:/b.txt").as_deref(), Some(moved));
        assert_eq!(h.cached("disk:/a.txt").as_deref(), Some(&b"B"[..]));
        h.fail(UPLOAD, None);
        h.finish().await;
        assert_eq!(
            h.remote(),
            [file("disk:/a.txt", b"B"), file("disk:/b.txt", moved)]
        );
        assert_eq!(h.cached("disk:/b.txt").as_deref(), Some(moved));
    }
}

#[tokio::test]
async fn restart_does_not_delete_what_the_scan_leaves_out() {
    use std::os::unix::fs::PermissionsExt;
    let mut h = Harness::start(&[
        ("disk:/keep.txt", Some(b"K")),
        ("disk:/notes~", Some(b"N")),
        ("disk:/Old~", None),
        ("disk:/Old~/a.txt", Some(b"A")),
        ("disk:/Docs", None),
        ("disk:/Docs/a.txt", Some(b"A")),
        ("disk:/linked.txt", Some(b"L")),
    ])
    .await;
    h.watcher = None;
    let docs = h.local("Docs");
    let mode = |mode| std::fs::set_permissions(&docs, std::fs::Permissions::from_mode(mode));
    std::fs::remove_file(h.local("linked.txt")).unwrap();
    std::os::unix::fs::symlink("keep.txt", h.local("linked.txt")).unwrap();
    mode(0o000).unwrap();
    h.engine.recover_after_restart().await.unwrap();
    h.apply_offline_changes().await;
    h.work().await;
    mode(0o755).unwrap();
    assert_eq!(h.remote_trash(), Vec::<String>::new());
}

#[tokio::test]
async fn mount_does_not_hide_files_that_cannot_be_synchronized() {
    use std::os::unix::ffi::OsStrExt;
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"A"))]).await;
    let name = std::ffi::OsStr::from_bytes(b"\xcf\xf0.txt");
    std::fs::write(h.sync.path().join(name), b"only copy").unwrap();
    h.settle().await;
    let folder = folder(&h).with_mount(true);
    folder.in_sync.store(true, Ordering::SeqCst);
    let refused = folder.prepare_for_mount(&h.engine).await.unwrap_err();
    assert!(refused.to_string().contains("cannot be synchronized"));
}

#[test]
fn mount_path_is_spelled_like_the_kernel_does() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path().canonicalize().unwrap();
    std::fs::create_dir_all(root.join("real/Disk")).unwrap();
    std::os::unix::fs::symlink("real", root.join("parent")).unwrap();
    std::os::unix::fs::symlink("real/Disk", root.join("link")).unwrap();
    for spelled in ["real/Disk", "real/Disk/", "parent/Disk", "link", "link/"] {
        assert_eq!(real_mount_path(&root.join(spelled)), root.join("real/Disk"));
    }
}

impl Harness {
    /// Works through the queue without waiting before repeated attempts.
    async fn work_until_done(&self) {
        for _ in 0..8 {
            self.work().await;
            sqlx::query("UPDATE ops_queue SET retry_at = NULL")
                .execute(self.index.pool())
                .await
                .unwrap();
        }
    }

    fn requested(&self, route: &str) -> bool {
        let disk = self.disk.0.lock().unwrap();
        disk.log.iter().any(|request| request.starts_with(route))
    }

    async fn visible(&self, folder: &str) -> Vec<String> {
        let entries = self.index.list_children(folder).await.unwrap();
        entries.into_iter().map(|entry| entry.item.path).collect()
    }
}

#[tokio::test]
async fn folder_names_that_differ_in_case_are_different() {
    for (from, to) in [("disk:/Docs", "disk:/docs"), ("disk:/tmp", "disk:/docs")] {
        let h = Harness::start(&[("disk:/Docs", None), ("disk:/tmp", None)]).await;
        h.save("disk:/Docs/new.txt", b"text").await;
        h.engine.rename_path(from, to).await.unwrap();
        h.finish().await;
        assert!(h.has_remote_content(b"text"), "{from}");
    }
}

#[tokio::test]
async fn moving_into_a_new_folder_reaches_the_cloud() {
    let h = Harness::start(&[("disk:/a.txt", Some(b"A"))]).await;
    h.engine.make_directory("disk:/N").await.unwrap();
    h.engine
        .rename_path("disk:/a.txt", "disk:/N/a.txt")
        .await
        .unwrap();
    // The folder is renamed before anything has reached the cloud.
    h.engine.rename_path("disk:/N", "disk:/M").await.unwrap();
    h.finish().await;
    assert_eq!(h.remote(), [dir("disk:/M"), file("disk:/M/a.txt", b"A")]);
    assert_eq!(h.visible("disk:/M").await, ["disk:/M/a.txt"]);
}

#[tokio::test]
async fn rename_does_not_replace_what_another_device_has_added() {
    let h = Harness::start(&[
        ("disk:/draft.txt", Some(b"draft")),
        ("disk:/X", None),
        ("disk:/X/2.jpg", Some(b"mine")),
        ("disk:/old.txt", Some(b"old")),
    ])
    .await;
    for (path, content) in [
        ("disk:/report.txt", Some(&b"colleague"[..])),
        ("disk:/Photos", None),
        ("disk:/Photos/1.jpg", Some(b"photo")),
        ("disk:/tmp.txt", Some(b"their tmp")),
    ] {
        h.disk.0.lock().unwrap().put(path, content);
    }
    for (from, to) in [
        ("disk:/draft.txt", "disk:/report.txt"),
        ("disk:/X", "disk:/Photos"),
        // Leaves the name again before the first rename is sent.
        ("disk:/old.txt", "disk:/tmp.txt"),
        ("disk:/tmp.txt", "disk:/final.txt"),
    ] {
        h.engine.rename_path(from, to).await.unwrap();
    }
    h.engine.remove_path("disk:/Photos/2.jpg").await.unwrap();
    h.finish().await;
    for kept in [&b"colleague"[..], b"photo", b"their tmp", b"draft"] {
        assert!(h.has_remote_content(kept), "{kept:?}");
    }
    assert!(!h.has_remote_content(b"mine"));
    assert!(h.remote().contains(&file("disk:/final.txt", b"old")));
    let remote: Vec<_> = h.remote().into_iter().map(|(path, _)| path).collect();
    let local = h.index.list_tree("disk:/").await.unwrap();
    let local: Vec<_> = local.into_iter().map(|entry| entry.item.path).collect();
    assert_eq!(local, remote);
}

#[tokio::test]
async fn new_file_in_a_folder_deleted_in_the_cloud_is_uploaded() {
    let h = Harness::start(&[("disk:/D", None), ("disk:/D/a.txt", Some(b"A"))]).await;
    h.fail(UPLOAD, Some(503));
    h.save("disk:/D/new.txt", b"text").await;
    h.work().await;
    h.disk.0.lock().unwrap().entries.clear();
    h.poll().await;
    assert_eq!(h.visible("disk:/D").await, ["disk:/D/new.txt"]);
    assert_eq!(h.visible("disk:/").await, ["disk:/D"]);
    h.fail(UPLOAD, None);
    h.finish().await;
    assert_eq!(
        h.remote(),
        [dir("disk:/D"), file("disk:/D/new.txt", b"text")]
    );
}

#[tokio::test]
async fn new_file_follows_its_folder_renamed_in_the_cloud() {
    let h = Harness::start(&[("disk:/D", None), ("disk:/D/a.txt", Some(b"A"))]).await;
    h.fail(UPLOAD, Some(503));
    h.save("disk:/D/new.txt", b"text").await;
    h.engine.make_directory("disk:/D/sub").await.unwrap();
    h.save("disk:/D/sub/deep.txt", b"deep").await;
    h.fail("PUT /v1/disk/resources ", Some(503));
    h.work().await;
    h.remote_rename("disk:/D", "disk:/E");
    h.remote_rename("disk:/D/a.txt", "disk:/E/a.txt");
    h.poll().await;
    h.fail(UPLOAD, None);
    h.fail("PUT /v1/disk/resources ", None);
    h.finish().await;
    assert_eq!(
        h.remote(),
        [
            dir("disk:/E"),
            file("disk:/E/a.txt", b"A"),
            file("disk:/E/new.txt", b"text"),
            dir("disk:/E/sub"),
            file("disk:/E/sub/deep.txt", b"deep"),
        ]
    );
    assert_eq!(h.visible("disk:/").await, ["disk:/E"]);
}

#[tokio::test]
async fn folder_moved_out_does_not_come_back_with_an_unsent_file() {
    let mut h = Harness::start(&[("disk:/D", None), ("disk:/D/a.txt", Some(b"A"))]).await;
    h.fail(UPLOAD, Some(503));
    std::fs::write(h.local("D/new.txt"), b"new").unwrap();
    h.events().await;
    h.work().await;
    let outside = tempfile::tempdir_in(h.sync.path().parent().unwrap()).unwrap();
    std::fs::rename(h.local("D"), outside.path().join("D")).unwrap();
    h.fail(UPLOAD, None);
    h.settle().await;
    h.work_until_done().await;
    h.settle().await;
    assert_eq!(h.remote(), []);
    assert!(h.index.list_tree("disk:/").await.unwrap().is_empty());
}

#[tokio::test]
async fn failed_download_after_a_conflict_makes_no_further_copies() {
    let h = Harness::start(&[("disk:/a.txt", Some(b"A"))]).await;
    h.download_all(&["disk:/a.txt"]).await;
    h.disk.0.lock().unwrap().put("disk:/a.txt", Some(b"theirs"));
    h.fail("GET /content", Some(503));
    h.save("disk:/a.txt", b"mine").await;
    h.work_until_done().await;
    h.fail("GET /content", None);
    h.finish().await;
    assert_eq!(h.remote().len(), 2);
    assert!(h.has_remote_content(b"mine"));
    assert_eq!(h.cached("disk:/a.txt").as_deref(), Some(&b"theirs"[..]));
}

#[tokio::test]
async fn refused_eviction_does_not_stop_the_upload() {
    let h = Harness::start(&[("disk:/a.txt", Some(b"A"))]).await;
    h.download_all(&["disk:/a.txt"]).await;
    h.save("disk:/a.txt", b"mine").await;
    h.disk.0.lock().unwrap().delay = Duration::from_millis(100);
    let (_, evicted) = tokio::join!(h.work(), async {
        while !h.requested("PUT /content") {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        h.engine.evict_path("disk:/a.txt").await
    });
    assert!(evicted.is_err());
    assert_eq!(h.remote(), [file("disk:/a.txt", b"mine")]);
    assert!(!h.engine.has_active_or_queued_work().await.unwrap());
}

#[tokio::test]
async fn file_is_updated_again_after_a_failed_update() {
    let h = Harness::start(&[("disk:/a.txt", Some(b"A"))]).await;
    h.download_all(&["disk:/a.txt"]).await;
    h.fail("GET /content", Some(404));
    h.disk.0.lock().unwrap().put("disk:/a.txt", Some(b"v2"));
    h.poll().await;
    h.work_until_done().await;
    h.fail("GET /content", None);
    h.disk.0.lock().unwrap().put("disk:/a.txt", Some(b"v3"));
    h.finish().await;
    assert_eq!(h.cached("disk:/a.txt").as_deref(), Some(&b"v3"[..]));
}

#[tokio::test]
async fn unfinished_download_does_not_use_a_name_of_the_user() {
    let h = Harness::start(&[
        ("disk:/a.txt", Some(b"A")),
        ("disk:/a.txt.partial", Some(b"P")),
    ])
    .await;
    h.download_all(&["disk:/a.txt.partial", "disk:/a.txt"])
        .await;
    assert_eq!(h.cached("disk:/a.txt.partial").as_deref(), Some(&b"P"[..]));
}

#[tokio::test]
async fn file_uploaded_during_a_listing_is_not_dropped() {
    let h = Harness::start(&[("disk:/a.txt", Some(b"A"))]).await;
    h.download_all(&["disk:/a.txt"]).await;
    h.save("disk:/a.txt", b"mine").await;
    {
        let mut disk = h.disk.0.lock().unwrap();
        disk.entries.clear();
        disk.delay = Duration::from_millis(500);
    }
    tokio::join!(h.poll(), async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        h.disk.0.lock().unwrap().delay = Duration::ZERO;
        h.work().await;
    });
    assert_eq!(h.visible("disk:/").await, ["disk:/a.txt"]);
}

#[tokio::test]
async fn maintenance_of_the_service_does_not_undo_changes() {
    let h = Harness::start(&[("disk:/a.txt", Some(b"A"))]).await;
    h.fail("PUT /v1/disk/resources/move", Some(423));
    h.engine
        .rename_path("disk:/a.txt", "disk:/b.txt")
        .await
        .unwrap();
    h.work_until_done().await;
    assert_eq!(h.visible("disk:/").await, ["disk:/b.txt"]);
    // The listing is left out while a rename waits, but not the network check.
    h.fail("GET /v1/disk", Some(503));
    assert!(h.engine.sync_directory_incremental("disk:/").await.is_err());
    h.fail("GET /v1/disk", None);
    h.fail("PUT /v1/disk/resources/move", None);
    h.finish().await;
    assert_eq!(h.remote(), [file("disk:/b.txt", b"A")]);
}

#[tokio::test]
async fn renaming_over_a_file_that_is_not_downloaded_makes_no_conflict() {
    let h = Harness::start(&[("disk:/report.txt", Some(b"old"))]).await;
    h.save("disk:/new.txt", b"new").await;
    h.work().await;
    h.poll().await;
    h.engine
        .rename_path("disk:/new.txt", "disk:/report.txt")
        .await
        .unwrap();
    h.finish().await;
    assert_eq!(h.remote(), [file("disk:/report.txt", b"new")]);
}

#[tokio::test]
async fn changing_a_file_does_not_wait_for_a_stalled_server() {
    let h = Harness::start(&[("disk:/a.txt", Some(b"A")), ("disk:/b.txt", Some(b"B"))]).await;
    h.download_all(&["disk:/a.txt"]).await;
    h.save("disk:/a.txt", b"mine").await;
    h.engine.enqueue_download("disk:/b.txt").await.unwrap();
    h.disk.0.lock().unwrap().delay = Duration::from_secs(30);

    // One operation is interrupted by a rename, the other by a new version.
    let changes = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        h.engine
            .rename_path("disk:/b.txt", "disk:/c.txt")
            .await
            .unwrap();
        h.save("disk:/a.txt", b"mine again").await;
        h.disk.0.lock().unwrap().delay = Duration::ZERO;
    };
    let started = std::time::Instant::now();
    let (first, second, ()) = tokio::join!(h.engine.run_once(), h.engine.run_once(), changes);
    assert!(first.unwrap() && second.unwrap());
    assert!(started.elapsed() < Duration::from_secs(5));

    h.finish().await;
    assert_eq!(
        h.remote(),
        [
            file("disk:/a.txt", b"mine again"),
            file("disk:/c.txt", b"B")
        ]
    );
    assert_eq!(h.cached("disk:/c.txt").as_deref(), Some(&b"B"[..]));
}

#[tokio::test]
async fn links_pipes_and_what_is_behind_them_are_left_alone() {
    let mut h = Harness::start(&[("disk:/keep.txt", Some(b"K"))]).await;
    let outside = outside_tree();
    let target = outside.path().join("original.txt");
    std::fs::write(&target, b"precious").unwrap();
    std::os::unix::fs::symlink(&target, h.local("link.txt")).unwrap();
    std::os::unix::fs::symlink(outside.path(), h.local("folder")).unwrap();
    // A user may also put a link in place of a synchronized file.
    std::fs::remove_file(h.local("keep.txt")).unwrap();
    std::os::unix::fs::symlink(&target, h.local("keep.txt")).unwrap();
    let made = std::process::Command::new("mkfifo")
        .arg(h.local("pipe"))
        .status();
    assert!(made.unwrap().success());
    h.watcher = Some(start_notify_watcher(h.sync.path()).unwrap());
    std::fs::write(outside.path().join("private.txt"), b"secret").unwrap();

    for path in ["/link.txt", "/folder", "/pipe", "/keep.txt"] {
        let event = LocalEvent::Upload { path: path.into() };
        let (sync, cache) = (h.sync.path(), h.cache.path());
        handle_local_event(&h.engine, sync, cache, "disk:/", &mut h.seen, event).await;
    }
    h.settle().await;
    let _ = h.engine.evict_path("disk:/keep.txt").await;
    h.settle().await;
    h.while_stopped(|_| {}).await;
    h.settle().await;
    assert_eq!(h.remote(), [file("disk:/keep.txt", b"K")]);
    assert_eq!(std::fs::read(&target).unwrap(), b"precious");
}

#[tokio::test]
async fn name_with_a_backslash_does_not_stand_for_another_file() {
    let mut h = Harness::start(&[("disk:/Docs", None), ("disk:/Docs/a.txt", Some(b"A"))]).await;
    std::fs::write(h.local("Docs\\a.txt"), b"x").unwrap();
    std::fs::remove_file(h.local("Docs\\a.txt")).unwrap();
    h.settle().await;
    assert!(h.remote_trash().is_empty());
}

#[tokio::test]
async fn one_bad_path_does_not_keep_the_others_away() {
    use std::os::unix::fs::PermissionsExt;
    let mut h = Harness::start(&[("disk:/Docs", None), ("disk:/Docs/a.txt", Some(b"A"))]).await;
    let long = format!("disk:/{}.txt", "ж".repeat(150));
    let closed = h.local("Docs");
    std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o0)).unwrap();
    {
        let mut disk = h.disk.0.lock().unwrap();
        disk.put(&long, Some(b"L"));
        disk.put("disk:/яя.txt", Some(b"Z"));
    }
    h.poll().await;
    h.materialize().await;
    std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(h.local("яя.txt").exists());
    assert!(h.history.failed.contains(&h.local(&long["disk:/".len()..])));
    h.settle().await;
    assert!(h.remote_trash().is_empty());
}

#[tokio::test]
async fn file_and_folder_replace_each_other_in_the_cloud() {
    let mut h = Harness::start(&[
        ("disk:/a", Some(b"A")),
        ("disk:/b", None),
        ("disk:/b/in.txt", Some(b"I")),
    ])
    .await;
    {
        let mut disk = h.disk.0.lock().unwrap();
        disk.entries.clear();
        disk.put("disk:/a", None);
        disk.put("disk:/a/in.txt", Some(b"I"));
        disk.put("disk:/b", Some(b"B"));
        disk.put("disk:/z.txt", Some(b"Z"));
    }
    let remote = h.remote();
    h.settle().await;
    h.settle().await;
    assert!(h.local("a/in.txt").is_file() && h.local("b").is_file());
    assert!(h.local("z.txt").exists());
    assert_eq!(h.remote(), remote);
}

#[tokio::test]
async fn file_that_cannot_be_trashed_does_not_come_back_to_the_cloud() {
    let mut h = Harness::start(&[("disk:/a.txt", Some(b"A")), ("disk:/k", Some(b"K"))]).await;
    let blocker = h.trash.path().join("file");
    std::fs::write(&blocker, b"").unwrap();
    TEST_TRASH_DIR.set(Some(blocker.join("no")));
    h.disk.0.lock().unwrap().entries.remove("disk:/a.txt");
    for _ in 0..2 {
        h.settle().await;
        h.apply_offline_changes().await;
    }
    assert_eq!(h.remote(), [file("disk:/k", b"K")]);
    assert!(h.local("a.txt").exists());

    TEST_TRASH_DIR.set(Some(h.trash.path().to_path_buf()));
    h.settle().await;
    assert!(!h.local("a.txt").exists());
    assert_eq!(h.remote(), [file("disk:/k", b"K")]);
}

#[tokio::test]
async fn growing_file_is_sent_when_it_is_complete() {
    let mut h = Harness::start(&[]).await;
    let mut growing = std::fs::File::create(h.local("big.bin")).unwrap();
    for _ in 0..5 {
        std::io::Write::write_all(&mut growing, &[1; 10_000]).unwrap();
        h.events().await;
        h.work().await;
    }
    assert!(!h.requested("PUT /content"));
    drop(growing);
    h.events().await;
    h.work().await;
    assert_eq!(h.remote(), [file("disk:/big.bin", &[1; 50_000])]);
}

#[tokio::test]
async fn changes_whose_events_were_lost_are_found_by_a_scan() {
    let mut h = Harness::start(&[
        ("disk:/a.txt", Some(b"A")),
        ("disk:/b.txt", Some(b"B")),
        ("disk:/D", None),
        ("disk:/D/in.txt", Some(b"I")),
        ("disk:/keep", Some(b"K")),
    ])
    .await;
    std::fs::remove_file(h.local("a.txt")).unwrap();
    h.rename("b.txt", "c.txt");
    h.rename("D", "E");
    // As after `LocalEvent::Rescan`; the events arrive as well, but too late.
    h.apply_offline_changes().await;
    h.settle().await;
    let expected = [
        dir("disk:/E"),
        file("disk:/E/in.txt", b"I"),
        file("disk:/c.txt", b"B"),
        file("disk:/keep", b"K"),
    ];
    assert_eq!(h.remote(), expected);
    assert_eq!(h.remote_trash(), ["disk:/a.txt"]);
}

#[test]
fn unfinished_copies_are_removed() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("dir")).unwrap();
    let partial = root.path().join("dir/.yadisk-partial-1-2");
    std::fs::write(&partial, b"half").unwrap();
    std::fs::write(root.path().join("dir/file"), b"whole").unwrap();
    remove_unfinished_copies(root.path());
    assert!(!partial.exists() && root.path().join("dir/file").exists());
}
