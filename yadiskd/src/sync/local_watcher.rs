#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::sync::mpsc::RecvTimeoutError;
use std::time::{Duration, Instant};

use notify::event::Flag;
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use tokio::sync::mpsc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocalEvent {
    Upload {
        path: String,
    },
    Mkdir {
        path: String,
    },
    Delete {
        path: String,
    },
    Move {
        from: String,
        to: String,
    },
    /// Some events were lost, so the whole folder has to be looked at.
    Rescan,
}

/// How long an unpaired "renamed from" event waits for its "renamed to" half
/// before it is treated as a move out of the sync root. inotify queues both
/// halves back to back, so this only has to cover scheduling delays.
const RENAME_PAIR_WINDOW: Duration = Duration::from_millis(50);

pub fn start_notify_watcher(
    root: &Path,
) -> notify::Result<(RecommendedWatcher, mpsc::UnboundedReceiver<LocalEvent>)> {
    let (tx, rx) = mpsc::unbounded_channel();
    let root = root.to_path_buf();
    let (raw_tx, raw_rx) = std::sync::mpsc::channel::<Event>();
    let on_event = move |res: notify::Result<Event>| {
        let event = res.unwrap_or_else(|err| {
            eprintln!("[yadiskd] cannot watch a part of the folder: {err}");
            Event::new(EventKind::Other).set_flag(Flag::Rescan)
        });
        let _ = raw_tx.send(event);
    };
    // What is behind a symbolic link is not a part of the folder.
    let config = notify::Config::default().with_follow_symlinks(false);
    let mut watcher = RecommendedWatcher::new(on_event, config)?;
    watcher.watch(root.as_path(), RecursiveMode::Recursive)?;

    // The thread ends once the watcher (and with it `raw_tx`) is dropped.
    let mut renames = RenameCoalescer::new(root);
    std::thread::Builder::new()
        .name("yadiskd-watcher".into())
        .spawn(move || {
            loop {
                let received = match renames.next_deadline() {
                    Some(deadline) => {
                        raw_rx.recv_timeout(deadline.saturating_duration_since(Instant::now()))
                    }
                    None => raw_rx.recv().map_err(|_| RecvTimeoutError::Disconnected),
                };
                let local_events = match received {
                    Ok(event) => renames.push(event, Instant::now()),
                    Err(RecvTimeoutError::Timeout) => renames.flush_expired(Instant::now()),
                    Err(RecvTimeoutError::Disconnected) => break,
                };
                for local in local_events {
                    if tx.send(local).is_err() {
                        return;
                    }
                }
            }
        })
        .map_err(notify::Error::io)?;
    Ok((watcher, rx))
}

struct PendingRename {
    tracker: usize,
    path: PathBuf,
    deadline: Instant,
}

/// Turns the `From` / `To` / `Both` triple that inotify produces for one rename
/// into a single event. Mapping each of them separately would report a rename as
/// a deletion plus a new file, which destroys the remote copy.
struct RenameCoalescer {
    root: PathBuf,
    pending: Vec<PendingRename>,
}

impl RenameCoalescer {
    fn new(root: PathBuf) -> Self {
        Self {
            root,
            pending: Vec::new(),
        }
    }

    fn next_deadline(&self) -> Option<Instant> {
        self.pending.iter().map(|rename| rename.deadline).min()
    }

    fn push(&mut self, event: Event, now: Instant) -> Vec<LocalEvent> {
        use notify::event::{ModifyKind, RenameMode};

        if event.need_rescan() {
            let mut out = self.flush_where(|_| true);
            out.push(LocalEvent::Rescan);
            return out;
        }
        if let (EventKind::Modify(ModifyKind::Name(mode)), Some(tracker)) =
            (event.kind, event.attrs.tracker())
        {
            match mode {
                RenameMode::From if event.paths.len() == 1 => {
                    let path = event.paths[0].clone();
                    let out = self.flush_overlapping(std::slice::from_ref(&path));
                    self.pending.push(PendingRename {
                        tracker,
                        path,
                        deadline: now + RENAME_PAIR_WINDOW,
                    });
                    return out;
                }
                RenameMode::To if event.paths.len() == 1 => {
                    let source = self
                        .pending
                        .iter()
                        .position(|rename| rename.tracker == tracker)
                        .map(|idx| self.pending.remove(idx).path);
                    let mut paths = event.paths.clone();
                    if let Some(source) = source {
                        paths.insert(0, source);
                    }
                    let mut out = self.flush_overlapping(&paths);
                    let mapped = if paths.len() == 2 {
                        Event::new(EventKind::Modify(ModifyKind::Name(RenameMode::Both)))
                            .add_path(paths[0].clone())
                            .add_path(paths[1].clone())
                    } else {
                        event
                    };
                    out.extend(map_event(&self.root, mapped));
                    return out;
                }
                // Repeats the `From` and `To` events handled above.
                RenameMode::Both => return Vec::new(),
                _ => {}
            }
        }

        let mut out = self.flush_overlapping(&event.paths);
        out.extend(map_event(&self.root, event));
        out
    }

    fn flush_expired(&mut self, now: Instant) -> Vec<LocalEvent> {
        self.flush_where(|rename| rename.deadline <= now)
    }

    /// Keeps events for the same path in order: a file recreated right after it
    /// was moved away must not be deleted by the late `From`.
    fn flush_overlapping(&mut self, paths: &[PathBuf]) -> Vec<LocalEvent> {
        self.flush_where(|rename| {
            paths
                .iter()
                .any(|path| path.starts_with(&rename.path) || rename.path.starts_with(path))
        })
    }

    fn flush_where(&mut self, matches: impl Fn(&PendingRename) -> bool) -> Vec<LocalEvent> {
        let (flushed, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.pending)
            .into_iter()
            .partition(|rename| matches(rename));
        self.pending = kept;
        flushed
            .into_iter()
            .filter_map(|rename| to_remote_path(&self.root, &rename.path))
            .map(|path| LocalEvent::Delete { path })
            .collect()
    }
}

fn map_event(root: &Path, event: Event) -> Vec<LocalEvent> {
    match event.kind {
        EventKind::Modify(notify::event::ModifyKind::Name(mode)) => {
            if event.paths.len() >= 2 {
                let from = to_remote_path(root, &event.paths[0]);
                let to = to_remote_path(root, &event.paths[1]);
                match (from, to) {
                    (Some(from), Some(to)) => return vec![LocalEvent::Move { from, to }],
                    (Some(path), None) => return vec![LocalEvent::Delete { path }],
                    (None, Some(_)) => {
                        if let Some(event) = map_created_path(root, &event.paths[1]) {
                            return vec![event];
                        }
                    }
                    (None, None) => {}
                }
            }
            if event.paths.len() == 1 {
                let path = &event.paths[0];
                match mode {
                    notify::event::RenameMode::From => {
                        if let Some(remote) = to_remote_path(root, path) {
                            return vec![LocalEvent::Delete { path: remote }];
                        }
                    }
                    notify::event::RenameMode::To => {
                        if let Some(created) = map_created_path(root, path) {
                            return vec![created];
                        }
                    }
                    _ => {
                        if let Some(created) = map_created_path(root, path) {
                            return vec![created];
                        }
                        if let Some(remote) = to_remote_path(root, path) {
                            return vec![LocalEvent::Delete { path: remote }];
                        }
                    }
                }
            }
            Vec::new()
        }
        EventKind::Create(_) => event
            .paths
            .into_iter()
            .filter_map(|path| map_created_path(root, &path))
            // A file is still empty now. It is reported when it is closed, or
            // found by the regular scan.
            .filter(|event| matches!(event, LocalEvent::Mkdir { .. }))
            .collect(),
        EventKind::Access(notify::event::AccessKind::Close(notify::event::AccessMode::Write)) => {
            event
                .paths
                .into_iter()
                .filter_map(|path| map_modified_path(root, &path))
                .collect()
        }
        EventKind::Remove(_) => event
            .paths
            .into_iter()
            .filter_map(|path| to_remote_path(root, &path))
            .map(|path| LocalEvent::Delete { path })
            .collect(),
        _ => Vec::new(),
    }
}

use super::paths::is_ignored_temporary_name;

fn is_ignored_temp_path(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .map(is_ignored_temporary_name)
        .unwrap_or(false)
}

fn map_created_path(root: &Path, path: &Path) -> Option<LocalEvent> {
    let remote = to_remote_path(root, path)?;
    let meta = std::fs::symlink_metadata(path).ok()?;
    if meta.is_dir() {
        Some(LocalEvent::Mkdir { path: remote })
    } else {
        meta.is_file()
            .then_some(LocalEvent::Upload { path: remote })
    }
}

fn map_modified_path(root: &Path, path: &Path) -> Option<LocalEvent> {
    let remote = to_remote_path(root, path)?;
    let meta = std::fs::symlink_metadata(path).ok()?;
    meta.is_file()
        .then_some(LocalEvent::Upload { path: remote })
}

fn to_remote_path(root: &Path, path: &Path) -> Option<String> {
    if is_ignored_temp_path(path) {
        return None;
    }
    let relative = path.strip_prefix(root).ok()?;
    let remote = PathBuf::from("/").join(relative);
    Some(remote.to_string_lossy().into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unfinished_files_are_not_reported() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let file = root.join("A.txt");
        std::fs::write(&file, b"x").unwrap();
        for kind in [
            EventKind::Create(notify::event::CreateKind::File),
            EventKind::Modify(notify::event::ModifyKind::Data(
                notify::event::DataChange::Any,
            )),
        ] {
            assert!(map_event(root, Event::new(kind).add_path(file.clone())).is_empty());
        }
    }

    #[test]
    fn lost_events_are_reported() {
        let mut renames = RenameCoalescer::new(PathBuf::from("/tmp/root"));
        let lost = Event::new(EventKind::Other).set_flag(Flag::Rescan);
        assert_eq!(renames.push(lost, Instant::now()), [LocalEvent::Rescan]);
    }

    #[test]
    fn backslash_is_a_part_of_the_name() {
        let path = to_remote_path(Path::new("/root"), Path::new("/root/Docs\\a.txt"));
        assert_eq!(path.as_deref(), Some("/Docs\\a.txt"));
    }

    #[test]
    fn maps_create_dir_event_to_mkdir() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let dir = root.join("Docs");
        std::fs::create_dir_all(&dir).unwrap();
        let event = Event {
            kind: EventKind::Create(notify::event::CreateKind::Folder),
            paths: vec![dir],
            attrs: Default::default(),
        };
        let mapped = map_event(root, event);
        assert_eq!(
            mapped,
            vec![LocalEvent::Mkdir {
                path: "/Docs".into()
            }]
        );
    }

    #[test]
    fn maps_rename_event_to_move() {
        let root = Path::new("/tmp/root");
        let event = Event {
            kind: EventKind::Modify(notify::event::ModifyKind::Name(
                notify::event::RenameMode::Both,
            )),
            paths: vec![
                PathBuf::from("/tmp/root/Docs/A.txt"),
                PathBuf::from("/tmp/root/Docs/B.txt"),
            ],
            attrs: Default::default(),
        };
        let mapped = map_event(root, event);
        assert_eq!(
            mapped,
            vec![LocalEvent::Move {
                from: "/Docs/A.txt".into(),
                to: "/Docs/B.txt".into()
            }]
        );
    }

    #[test]
    fn maps_rename_outside_root_to_delete() {
        let root = Path::new("/tmp/root");
        let event = Event {
            kind: EventKind::Modify(notify::event::ModifyKind::Name(
                notify::event::RenameMode::Both,
            )),
            paths: vec![
                PathBuf::from("/tmp/root/Docs/A.txt"),
                PathBuf::from("/tmp/Trash/A.txt"),
            ],
            attrs: Default::default(),
        };
        let mapped = map_event(root, event);
        assert_eq!(
            mapped,
            vec![LocalEvent::Delete {
                path: "/Docs/A.txt".into()
            }]
        );
    }

    #[test]
    fn maps_rename_from_single_path_to_delete() {
        let root = Path::new("/tmp/root");
        let event = Event {
            kind: EventKind::Modify(notify::event::ModifyKind::Name(
                notify::event::RenameMode::From,
            )),
            paths: vec![PathBuf::from("/tmp/root/Docs/A.txt")],
            attrs: Default::default(),
        };
        let mapped = map_event(root, event);
        assert_eq!(
            mapped,
            vec![LocalEvent::Delete {
                path: "/Docs/A.txt".into()
            }]
        );
    }

    #[test]
    fn maps_rename_to_single_path_to_upload() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let file = root.join("Docs/B.txt");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, b"x").unwrap();
        let event = Event {
            kind: EventKind::Modify(notify::event::ModifyKind::Name(
                notify::event::RenameMode::To,
            )),
            paths: vec![file],
            attrs: Default::default(),
        };
        let mapped = map_event(root, event);
        assert_eq!(
            mapped,
            vec![LocalEvent::Upload {
                path: "/Docs/B.txt".into()
            }]
        );
    }

    #[test]
    fn maps_close_write_event_to_upload() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let file = root.join("Docs/A.txt");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, b"x").unwrap();
        let event = Event {
            kind: EventKind::Access(notify::event::AccessKind::Close(
                notify::event::AccessMode::Write,
            )),
            paths: vec![file],
            attrs: Default::default(),
        };
        let mapped = map_event(root, event);
        assert_eq!(
            mapped,
            vec![LocalEvent::Upload {
                path: "/Docs/A.txt".into()
            }]
        );
    }

    #[test]
    fn links_and_pipes_are_left_alone() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let link = root.join("link.txt");
        std::fs::write(root.join("target.txt"), b"x").unwrap();
        std::os::unix::fs::symlink(root.join("target.txt"), &link).unwrap();
        for kind in [
            EventKind::Modify(notify::event::ModifyKind::Name(
                notify::event::RenameMode::To,
            )),
            EventKind::Access(notify::event::AccessKind::Close(
                notify::event::AccessMode::Write,
            )),
        ] {
            assert!(map_event(root, Event::new(kind).add_path(link.clone())).is_empty());
        }
    }

    #[test]
    fn goutputstream_edit_sequence_ignores_temp_ops() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let target = root.join("test.txt");
        let tmp = root.join(".goutputstream-WTZ4K3");
        std::fs::write(&target, b"old").unwrap();
        std::fs::write(&tmp, b"new").unwrap();

        let events = vec![
            Event {
                kind: EventKind::Create(notify::event::CreateKind::File),
                paths: vec![tmp.clone()],
                attrs: Default::default(),
            },
            Event {
                kind: EventKind::Access(notify::event::AccessKind::Close(
                    notify::event::AccessMode::Write,
                )),
                paths: vec![target.clone()],
                attrs: Default::default(),
            },
            Event {
                kind: EventKind::Remove(notify::event::RemoveKind::File),
                paths: vec![tmp.clone()],
                attrs: Default::default(),
            },
            Event {
                kind: EventKind::Modify(notify::event::ModifyKind::Name(
                    notify::event::RenameMode::Both,
                )),
                paths: vec![tmp, target],
                attrs: Default::default(),
            },
        ];

        let mapped: Vec<LocalEvent> = events
            .into_iter()
            .flat_map(|event| map_event(root, event))
            .collect();
        assert!(
            mapped
                .iter()
                .all(|event| !matches!(event, LocalEvent::Move { .. } | LocalEvent::Delete { .. }))
        );
        assert!(mapped.iter().all(|event| match event {
            LocalEvent::Upload { path } | LocalEvent::Mkdir { path } => {
                !path.contains(".goutputstream-")
            }
            LocalEvent::Delete { path } => !path.contains(".goutputstream-"),
            LocalEvent::Rescan => false,
            LocalEvent::Move { from, to } => {
                !from.contains(".goutputstream-") && !to.contains(".goutputstream-")
            }
        }));
        assert!(mapped.contains(&LocalEvent::Upload {
            path: "/test.txt".into()
        }));
    }

    #[test]
    fn ignores_known_temporary_name_patterns() {
        assert!(is_ignored_temporary_name(".goutputstream-ABC"));
        assert!(is_ignored_temporary_name(".~lock.file.txt#"));
        assert!(is_ignored_temporary_name(".#draft.md"));
        assert!(is_ignored_temporary_name("~$Report.docx"));
        assert!(is_ignored_temporary_name(".nfs000001"));
        assert!(is_ignored_temporary_name("edit.swp"));
        assert!(is_ignored_temporary_name("edit.swo"));
        assert!(is_ignored_temporary_name("edit.swx"));
        assert!(is_ignored_temporary_name("backup.txt~"));
        assert!(!is_ignored_temporary_name(".env"));
        assert!(!is_ignored_temporary_name("test.txt"));
    }

    #[test]
    fn ignores_metadata_only_modify_event() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let file = root.join("Docs/A.txt");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, b"x").unwrap();
        let event = Event {
            kind: EventKind::Modify(notify::event::ModifyKind::Metadata(
                notify::event::MetadataKind::Any,
            )),
            paths: vec![file],
            attrs: Default::default(),
        };
        let mapped = map_event(root, event);
        assert!(mapped.is_empty());
    }

    #[test]
    fn ignores_modify_any_event() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let file = root.join("Docs/A.txt");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, b"x").unwrap();
        let event = Event {
            kind: EventKind::Modify(notify::event::ModifyKind::Any),
            paths: vec![file],
            attrs: Default::default(),
        };
        let mapped = map_event(root, event);
        assert!(mapped.is_empty());
    }
}
