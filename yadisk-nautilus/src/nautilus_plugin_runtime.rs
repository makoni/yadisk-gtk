fn plugin_state() -> MutexGuard<'static, PluginState> {
    STATE
        .get_or_init(|| {
            Mutex::new(PluginState {
                sync_root: default_sync_root(),
                cache: StateCache::default(),
            })
        })
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Used until the daemon tells the real folder.
fn default_sync_root() -> PathBuf {
    let home = dirs::home_dir().unwrap_or_else(|| PathBuf::from("/"));
    match std::env::var("YADISK_SYNC_DIR") {
        Ok(value) if value == "~" => home,
        Ok(value) if !value.trim().is_empty() => match value.strip_prefix("~/") {
            Some(rest) => home.join(rest),
            None => PathBuf::from(value),
        },
        _ => home.join("Yandex Disk"),
    }
}

fn invalidate_file_info_for_local_path(local_path: &Path) {
    let Ok(uri) = Url::from_file_path(local_path) else {
        return;
    };
    let Ok(uri_c) = CString::new(uri.as_str()) else {
        return;
    };

    unsafe {
        let file_info = nautilus_file_info_lookup_for_uri(uri_c.as_ptr());
        if file_info.is_null() {
            return;
        }
        nautilus_file_info_invalidate_extension_info(file_info);
        g_object_unref(file_info as *mut GObject);
    }
}

fn replace_states(states: HashMap<String, SyncUiState>) {
    let refresh = {
        let mut plugin = plugin_state();
        let changed = plugin.cache.replace(states);
        changed
            .iter()
            .map(|path| map_remote_to_local_path(path, &plugin.sync_root))
            .collect()
    };
    queue_refresh(refresh);
}

fn load_states(client: &SyncDbusClient) -> Result<(), ExtensionError> {
    // A daemon from an older installation does not know this method.
    if let Ok(sync_root) = client.sync_root() {
        plugin_state().sync_root = sync_root;
    }
    replace_states(client.full_state()?);
    Ok(())
}

fn follow_daemon() -> Result<(), ExtensionError> {
    let mut events = DaemonEvents::subscribe()?;
    // Separate from the signals: these queue up while a call is in progress.
    let client = SyncDbusClient::connect_session()?;
    if client.daemon_running()? {
        load_states(&client)?;
    }
    while let Some(event) = events.next_event() {
        match event {
            DaemonEvent::Started => load_states(&client)?,
            DaemonEvent::Stopped => replace_states(HashMap::new()),
            DaemonEvent::StateChanged { path, state } => {
                let refresh = {
                    let mut plugin = plugin_state();
                    plugin
                        .cache
                        .set(&path, state)
                        .then(|| map_remote_to_local_path(&path, &plugin.sync_root))
                };
                queue_refresh(refresh.into_iter().collect());
            }
        }
    }
    Ok(())
}

fn start_signal_thread_once() {
    if SIGNAL_THREAD_STARTED.swap(true, Ordering::SeqCst) {
        return;
    }
    thread::spawn(|| {
        loop {
            if let Err(err) = follow_daemon() {
                eprintln!("[yadisk-nautilus] lost connection to the daemon: {err}");
            }
            replace_states(HashMap::new());
            thread::sleep(Duration::from_secs(5));
        }
    });
}
