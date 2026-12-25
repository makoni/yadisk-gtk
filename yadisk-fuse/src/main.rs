#[cfg(not(feature = "fuse-mount"))]
fn main() {
    eprintln!("yadisk-fuse binary requires --features fuse-mount");
    std::process::exit(1);
}

#[cfg(feature = "fuse-mount")]
fn main() -> anyhow::Result<()> {
    app::run()
}

#[cfg(feature = "fuse-mount")]
mod app {
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use anyhow::Context;
    use fuser::MountOption;
    use tokio::runtime::Runtime;
    use tokio::signal::unix::{SignalKind, signal};
    use yadisk_fuse::fs::{Daemon, StateChanges, YadiskFs};
    use yadisk_integrations::ids::{
        DBUS_INTERFACE_SYNC, DBUS_NAME_SYNC, DBUS_OBJECT_PATH_SYNC, FUSE_MOUNT_NAME,
    };
    use yadiskd::sync::index::IndexStore;
    use zbus::blocking::{Connection, Proxy, connection::Builder as ConnectionBuilder};

    const CALL_TIMEOUT: Duration = Duration::from_secs(30);
    const DAEMON_START_TIMEOUT: Duration = Duration::from_secs(60);
    const RETRY_DELAY: Duration = Duration::from_secs(2);

    #[derive(Default)]
    struct DbusDaemon {
        connection: Mutex<Option<Connection>>,
    }

    impl DbusDaemon {
        fn call<B, R>(&self, method: &str, body: &B) -> anyhow::Result<R>
        where
            B: serde::Serialize + zbus::zvariant::DynamicType,
            R: for<'d> zbus::zvariant::DynamicDeserialize<'d>,
        {
            let connection = self.connection()?;
            let result = connection
                .call_method(
                    Some(DBUS_NAME_SYNC),
                    DBUS_OBJECT_PATH_SYNC,
                    Some(DBUS_INTERFACE_SYNC),
                    method,
                    body,
                )
                .and_then(|reply| reply.body().deserialize());
            if matches!(result, Err(zbus::Error::InputOutput(_))) {
                *self.connection.lock().expect("connection mutex poisoned") = None;
            }
            Ok(result?)
        }

        fn connection(&self) -> anyhow::Result<Connection> {
            let mut current = self.connection.lock().expect("connection mutex poisoned");
            if let Some(connection) = &*current {
                return Ok(connection.clone());
            }
            let connection = ConnectionBuilder::session()?
                .method_timeout(CALL_TIMEOUT)
                .build()?;
            Ok(current.insert(connection).clone())
        }
    }

    impl Daemon for DbusDaemon {
        fn download(&self, path: &str) -> anyhow::Result<()> {
            self.call("Fetch", &path)
        }

        fn commit_file(&self, path: &str, staged: &Path, base: Option<&str>) -> anyhow::Result<()> {
            let staged = staged.to_str().context("the cache path is not UTF-8")?;
            self.call("CommitFile", &(path, staged, base.unwrap_or_default()))
        }

        fn make_directory(&self, path: &str) -> anyhow::Result<()> {
            self.call("MakeDirectory", &path)
        }

        fn remove(&self, path: &str) -> anyhow::Result<()> {
            self.call("RemovePath", &path)
        }

        fn rename(&self, from: &str, to: &str) -> anyhow::Result<()> {
            self.call("RenamePath", &(from, to))
        }
    }

    pub fn run() -> anyhow::Result<()> {
        let daemon = DbusDaemon::default();
        let (sync_root, cache_root, remote_root): (String, String, String) =
            retry(|| daemon.call("GetStorage", &()))?;
        let sync_root = PathBuf::from(sync_root);
        let mountpoint = match mountpoint_from_args()? {
            Some(path) => std::path::absolute(path)?,
            None => sync_root.clone(),
        };
        if mountpoint == sync_root && !daemon.call::<_, bool>("UsesMount", &())? {
            eprintln!("[yadisk-fuse] yadiskd keeps a plain folder, nothing to mount");
            return Ok(());
        }
        remove_stale_mount(&mountpoint)?;
        std::fs::create_dir_all(&mountpoint)?;
        if mountpoint == sync_root {
            retry(|| daemon.call::<_, ()>("PrepareMount", &()))
                .context("the sync folder cannot be used for the mount")?;
        }

        let runtime = Runtime::new()?;
        let index = runtime.block_on(IndexStore::new_default())?;
        let changes = Arc::new(StateChanges::default());
        let watched = Arc::clone(&changes);
        std::thread::spawn(move || watch_states(&watched));
        let fs = YadiskFs::new(
            runtime,
            index,
            PathBuf::from(cache_root),
            &remote_root,
            Box::new(daemon),
            changes,
        );
        let save_all = fs.saver();
        let mut config = fuser::Config::default();
        config.mount_options = vec![
            MountOption::FSName(FUSE_MOUNT_NAME.to_string()),
            MountOption::DefaultPermissions,
            MountOption::NoAtime,
        ];
        let session = fuser::spawn_mount2(fs, &mountpoint, &config)?;
        eprintln!("[yadisk-fuse] mounted at {}", mountpoint.display());

        // Without this the mount point would stay behind and answer every access
        // with an error.
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                let mut terminate = signal(SignalKind::terminate())?;
                let mut interrupt = signal(SignalKind::interrupt())?;
                while !session.guard.is_finished() {
                    tokio::select! {
                        _ = terminate.recv() => break,
                        _ = interrupt.recv() => break,
                        _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                    }
                }
                std::io::Result::Ok(())
            })?;
        if session.guard.is_finished() {
            return Ok(session.join()?);
        }
        save_all();
        // Lazily: the folder may be open in a file manager.
        unmount(&mountpoint)?;
        eprintln!("[yadisk-fuse] unmounted");
        Ok(())
    }

    fn mountpoint_from_args() -> anyhow::Result<Option<PathBuf>> {
        let mut args = std::env::args_os().skip(1);
        match (args.next(), args.next(), args.next()) {
            (None, _, _) => Ok(None),
            (Some(flag), Some(path), None) if flag == "--mount" => Ok(Some(path.into())),
            _ => anyhow::bail!("usage: yadisk-fuse [--mount <path>]"),
        }
    }

    /// The daemon may still be starting or filling the folder.
    fn retry<T>(mut call: impl FnMut() -> anyhow::Result<T>) -> anyhow::Result<T> {
        let deadline = Instant::now() + DAEMON_START_TIMEOUT;
        let mut reported = false;
        loop {
            match call() {
                Err(err) if Instant::now() < deadline => {
                    if !reported {
                        eprintln!("[yadisk-fuse] waiting for yadiskd: {err:#}");
                        reported = true;
                    }
                    std::thread::sleep(RETRY_DELAY);
                }
                result => return result,
            }
        }
    }

    fn remove_stale_mount(mountpoint: &Path) -> anyhow::Result<()> {
        // Not `metadata`: the kernel may still remember the attributes.
        match std::fs::read_dir(mountpoint) {
            Err(err) if err.raw_os_error() == Some(libc::ENOTCONN) => {
                eprintln!("[yadisk-fuse] removing the mount left by a crash");
                unmount(mountpoint)
            }
            _ => Ok(()),
        }
    }

    fn unmount(mountpoint: &Path) -> anyhow::Result<()> {
        let status = Command::new("fusermount3")
            .args(["-u", "-z", "--"])
            .arg(mountpoint)
            .status()
            .context("failed to run fusermount3")?;
        anyhow::ensure!(status.success(), "fusermount3 failed: {status}");
        Ok(())
    }

    fn watch_states(changes: &StateChanges) {
        loop {
            if let Err(err) = wait_for_signals(changes) {
                eprintln!("[yadisk-fuse] no state updates from yadiskd: {err}");
            }
            std::thread::sleep(Duration::from_secs(5));
        }
    }

    fn wait_for_signals(changes: &StateChanges) -> zbus::Result<()> {
        let connection = Connection::session()?;
        let proxy = Proxy::new(
            &connection,
            DBUS_NAME_SYNC,
            DBUS_OBJECT_PATH_SYNC,
            DBUS_INTERFACE_SYNC,
        )?;
        for _signal in proxy.receive_signal("StateChanged")? {
            changes.notify();
        }
        Ok(())
    }
}
