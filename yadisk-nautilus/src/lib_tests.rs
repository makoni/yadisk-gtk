use super::*;

#[test]
fn maps_state_to_emblem_and_actions() {
    use NautilusAction::*;
    for (state, emblem, actions) in [
        (
            SyncUiState::CloudOnly,
            "cloud-outline-thin-symbolic",
            vec![DownloadNow],
        ),
        (
            SyncUiState::Partial,
            "cloud-outline-thin-symbolic",
            vec![DownloadNow, RemoveOfflineCopy],
        ),
        (
            SyncUiState::Cached,
            "check-round-outline-symbolic",
            vec![RemoveOfflineCopy],
        ),
        (SyncUiState::Syncing, "update-symbolic", vec![]),
        (
            SyncUiState::Temporary,
            "cloud-outline-thin-symbolic",
            vec![DownloadNow, RemoveOfflineCopy],
        ),
        (
            SyncUiState::Error,
            "dialog-error-symbolic",
            vec![DownloadNow, RetrySync, RemoveOfflineCopy],
        ),
    ] {
        assert_eq!(emblem_for_state(state), emblem);
        assert_eq!(visible_actions_for_state(state), actions);
        assert_eq!(SyncUiState::from_dbus(state.as_dbus()), Some(state));
    }
}

#[test]
fn unknown_state_is_not_shown_as_cloud_only() {
    assert_eq!(SyncUiState::from_dbus("unknown"), None);
    assert_eq!(SyncUiState::from_dbus(""), None);
}

#[test]
fn menu_actions_apply_only_to_files_in_a_suitable_state() {
    let path = PathBuf::from;
    let selection = [
        (path("/d/cached"), Some(SyncUiState::Cached)),
        (path("/d/uploading"), Some(SyncUiState::Syncing)),
        (path("/d/failed"), Some(SyncUiState::Error)),
        (path("/d/partial"), Some(SyncUiState::Partial)),
        (path("/d/new"), None),
    ];
    assert_eq!(
        menu_for_selection(&selection),
        [
            (
                NautilusAction::DownloadNow,
                vec![path("/d/failed"), path("/d/partial")]
            ),
            (NautilusAction::RetrySync, vec![path("/d/failed")]),
            (
                NautilusAction::RemoveOfflineCopy,
                vec![path("/d/cached"), path("/d/failed"), path("/d/partial")]
            ),
        ]
    );
    assert!(menu_for_selection(&selection[4..]).is_empty());
}

#[test]
fn failures_are_explained_for_the_first_files() {
    let failed = |path: &str, text: &str| {
        let err = zbus::fdo::Error::Failed(text.to_string());
        (path.to_string(), ExtensionError::Fdo(err))
    };
    assert_eq!(failure_text(&[]), None);
    let mut failures = vec![failed("/D/<a>", &format!("{DBUS_ERROR_BUSY}: x"))];
    let text = failure_text(&failures).unwrap();
    assert!(text.starts_with("&lt;a>: "), "{text}");
    assert_eq!(
        describe_error(&failures[0].1),
        tr("there are changes that are not uploaded yet")
    );
    for name in ["/b", "/c", "/d", "/e"] {
        failures.push(failed(name, "x"));
    }
    assert_eq!(failure_text(&failures).unwrap().lines().count(), 4);
}

#[test]
fn maps_paths_between_folder_and_cloud() {
    let root = Path::new("/home/user/Yandex Disk");
    let local = root.join("Docs/A.txt");
    assert_eq!(
        map_local_to_remote(&local, root).as_deref(),
        Some("/Docs/A.txt")
    );
    assert_eq!(map_local_to_remote(root, root).as_deref(), Some("/"));
    for outside in ["/home/user/Other/a", "/home/user/Yandex Disk Backup/a"] {
        assert_eq!(map_local_to_remote(Path::new(outside), root), None);
    }
    for remote in ["disk:/Docs/A.txt", "/Docs/A.txt"] {
        assert_eq!(slash_path(remote), "/Docs/A.txt");
        assert_eq!(map_remote_to_local_path(remote, root), local);
    }
}

#[test]
fn only_shown_files_with_a_new_state_are_refreshed() {
    let mut cache = StateCache::default();
    assert_eq!(cache.show("/a"), None);
    assert_eq!(cache.show("/b"), None);
    assert!(cache.set("/a", Some(SyncUiState::Syncing)));
    assert!(!cache.set("/a", Some(SyncUiState::Syncing)));
    assert!(!cache.set("/hidden", Some(SyncUiState::Cached)));

    let snapshot = HashMap::from([
        ("/a".to_string(), SyncUiState::Syncing),
        ("/b".to_string(), SyncUiState::Cached),
        ("/other".to_string(), SyncUiState::Cached),
    ]);
    assert_eq!(cache.replace(snapshot), ["/b"]);
    assert_eq!(cache.get("/hidden"), None);
    let mut refreshed = cache.replace(HashMap::new());
    refreshed.sort();
    assert_eq!(refreshed, ["/a", "/b"]);
}

#[test]
fn parses_daemon_signals() {
    let state = Message::signal(DBUS_OBJECT_PATH_SYNC, DBUS_INTERFACE_SYNC, "StateChanged")
        .unwrap()
        .build(&("disk:/A", "cached"))
        .unwrap();
    assert_eq!(
        parse_daemon_event(&state),
        Some(DaemonEvent::StateChanged {
            path: "/A".to_string(),
            state: Some(SyncUiState::Cached)
        })
    );
    let bus = "org.freedesktop.DBus";
    for (name, owner, expected) in [
        (DBUS_NAME_SYNC, ":1.5", Some(DaemonEvent::Started)),
        (DBUS_NAME_SYNC, "", Some(DaemonEvent::Stopped)),
        ("org.example.Other", "", None),
    ] {
        let message = Message::signal("/org/freedesktop/DBus", bus, "NameOwnerChanged")
            .unwrap()
            .build(&(name, ":1.2", owner))
            .unwrap();
        assert_eq!(parse_daemon_event(&message), expected);
    }
}
