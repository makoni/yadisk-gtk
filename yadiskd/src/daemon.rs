use std::collections::{HashMap, HashSet};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use anyhow::Context;
use md5::Context as Md5Context;
use tokio::io::AsyncReadExt;
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use yadisk_core::YadiskClient;
#[cfg(test)]
use yadisk_core::{ApiErrorClass, DiskInfo, OAuthClient};
use yadisk_integrations::components::is_flatpak;
use yadisk_integrations::i18n::tr;
use yadisk_integrations::ids::{
    DBUS_NAME_CLOUD_PROVIDERS, DBUS_NAME_SYNC, DBUS_OBJECT_PATH_CONTROL, DBUS_OBJECT_PATH_SYNC,
    FUSE_MOUNT_NAME, FUSE_STAGING_DIR,
};
use zbus::connection::Builder as ConnectionBuilder;
use zbus::object_server::SignalEmitter;

use crate::cloud_provider::CloudProvider;
use crate::dbus_api::{ControlDbusService, ReportedSettings, SyncDbusService};
use crate::storage::{OAuthState, StorageError, TokenStorage, TokenStore};
use crate::sync::engine::{AuthStatus, EngineError, SyncEngine};
use crate::sync::index::{FileState, IndexStore, ItemType, LocalFile, TreeEntry};
use crate::sync::local_watcher::{LocalEvent, start_notify_watcher};
use crate::sync::staging::leftovers;
use crate::token_provider::{TokenProvider, TokenProviderError};
use crate::tray::{TraySyncState, run_status_tray};
use yadisk_integrations::preferences::{load_ui_preferences, resolve_effective_language};

pub(crate) const DEFAULT_SYNC_DIR_NAME: &str = "Yandex Disk";
const DEFAULT_REMOTE_ROOT: &str = "disk:/";
const DEFAULT_CLOUD_POLL_SECS: u64 = 15;
const DEFAULT_WORKER_LOOP_MS: u64 = 500;
const DEFAULT_WORKER_COUNT: u64 = 4;
const DEFAULT_EVICTION_SECS: u64 = 60;
const DEFAULT_CACHE_MAX_BYTES: u64 = 2 * 1024 * 1024 * 1024;
/// Each attempt walks through the whole folder.
const WATCH_RETRY_INTERVAL: Duration = Duration::from_secs(60);
const SHUTDOWN_TASK_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug)]
pub struct DaemonConfig {
    pub sync_root: PathBuf,
    pub cache_root: PathBuf,
    pub remote_root: String,
    pub cloud_poll_interval: Duration,
    pub worker_interval: Duration,
    pub worker_count: usize,
    pub eviction_interval: Duration,
    pub cache_max_bytes: u64,
    pub enable_local_watcher: bool,
    pub uses_mount: bool,
}

impl DaemonConfig {
    pub fn from_env() -> anyhow::Result<Self> {
        let sync_root = resolve_sync_root_from_env()?;
        let home = dirs::home_dir().context("home directory is unavailable")?;
        let cache_root = std::env::var("YADISK_CACHE_DIR")
            .ok()
            .map(|value| expand_with_home(&value, &home))
            .unwrap_or_else(default_cache_root);
        let remote_root =
            std::env::var("YADISK_REMOTE_ROOT").unwrap_or_else(|_| DEFAULT_REMOTE_ROOT.to_string());
        let cloud_poll_interval = Duration::from_secs(read_u64_env(
            "YADISK_CLOUD_POLL_SECS",
            DEFAULT_CLOUD_POLL_SECS,
        ));
        let worker_interval = Duration::from_millis(read_u64_env(
            "YADISK_WORKER_LOOP_MS",
            DEFAULT_WORKER_LOOP_MS,
        ));
        let worker_count = read_u64_env("YADISK_WORKERS", DEFAULT_WORKER_COUNT).min(16) as usize;
        let eviction_interval =
            Duration::from_secs(read_u64_env("YADISK_EVICTION_SECS", DEFAULT_EVICTION_SECS));
        let cache_max_bytes = read_u64_env("YADISK_CACHE_MAX_BYTES", DEFAULT_CACHE_MAX_BYTES);
        let enable_local_watcher = read_bool_env("YADISK_ENABLE_LOCAL_WATCHER", true);

        Ok(Self {
            sync_root,
            cache_root,
            remote_root,
            cloud_poll_interval,
            worker_interval,
            worker_count,
            eviction_interval,
            cache_max_bytes,
            enable_local_watcher,
            // A mount is not possible inside Flatpak.
            uses_mount: !is_flatpak() && !read_bool_env("YADISK_PLAIN_FOLDER", false),
        })
    }
}

pub(crate) fn resolve_sync_root_from_env() -> anyhow::Result<PathBuf> {
    let home = dirs::home_dir().context("home directory is unavailable")?;
    Ok(resolve_sync_root_path(
        std::env::var("YADISK_SYNC_DIR").ok(),
        &home,
    ))
}

pub(crate) fn resolve_sync_root_path(value: Option<String>, home: &Path) -> PathBuf {
    value
        .filter(|path| !path.trim().is_empty())
        .map(|path| expand_with_home(&path, home))
        .unwrap_or_else(|| home.join(DEFAULT_SYNC_DIR_NAME))
}

pub struct DaemonRuntime {
    config: DaemonConfig,
    engine: Arc<SyncEngine>,
}

impl DaemonRuntime {
    pub async fn bootstrap(config: DaemonConfig) -> anyhow::Result<Self> {
        match tokio::fs::create_dir_all(&config.sync_root).await {
            // Left by a crashed mount, which cleans up when it starts again.
            Err(_) if is_fuse_mounted(&config.sync_root) => {}
            result => result
                .with_context(|| format!("failed to create sync root at {:?}", config.sync_root))?,
        }
        tokio::fs::create_dir_all(&config.cache_root)
            .await
            .with_context(|| format!("failed to create cache root at {:?}", config.cache_root))?;

        let mut token_provider = TokenProvider::new(
            OAuthState::from_access_token(String::new()),
            oauth_client_from_env(),
        );
        let auth_status = match load_saved_token().await {
            SavedToken::Found(state, store) => {
                token_provider.restore(state, store);
                AuthStatus::SignedIn
            }
            SavedToken::Missing => AuthStatus::SignedOut,
            SavedToken::Unavailable => AuthStatus::StorageUnavailable,
        };
        let client = YadiskClient::new(String::new())?;
        let token_provider = Arc::new(AsyncMutex::new(token_provider));
        let index = IndexStore::new_default()
            .await
            .context("failed to initialize index store")?;
        let engine = Arc::new(
            SyncEngine::new(client, index, config.cache_root.clone())
                .with_token_provider(token_provider)
                .with_auth_status(auth_status),
        );

        Ok(Self { config, engine })
    }

    pub async fn run(self) -> anyhow::Result<()> {
        eprintln!(
            "[yadiskd] started: sync_root={}, remote_root={}, local_watcher={}, auth={}",
            self.config.sync_root.display(),
            self.config.remote_root,
            if self.config.enable_local_watcher {
                "enabled"
            } else {
                "disabled"
            },
            if self.engine.has_token() {
                "ready"
            } else {
                "waiting_for_auth"
            }
        );

        let (quit_tx, mut quit_rx) = mpsc::unbounded_channel::<()>();
        let daemon_status = ControlDbusService::daemon_status_handle();
        let folder = Arc::new(
            SyncFolder::new(
                self.config.sync_root.clone(),
                self.config.cache_root.clone(),
                self.config.remote_root.clone(),
            )
            .with_mount(self.config.uses_mount),
        );
        let dbus_connection = ConnectionBuilder::session()?
            .name(DBUS_NAME_SYNC)?
            .name(DBUS_NAME_CLOUD_PROVIDERS)?
            .serve_at(
                DBUS_OBJECT_PATH_SYNC,
                SyncDbusService::with_engine(Arc::clone(&self.engine), Arc::clone(&folder)),
            )?
            .serve_at(
                DBUS_OBJECT_PATH_CONTROL,
                ControlDbusService::with_engine_and_status(
                    Arc::clone(&self.engine),
                    Arc::clone(&folder),
                    Arc::clone(&daemon_status),
                )
                .with_quit(quit_tx.clone())
                .with_settings(ReportedSettings {
                    cloud_poll_secs: self.config.cloud_poll_interval.as_secs(),
                    worker_loop_ms: self.config.worker_interval.as_millis() as u64,
                    local_watcher_enabled: self.config.enable_local_watcher,
                }),
            )?
            .build()
            .await
            .context("failed to start D-Bus object server")?;

        // Only now it is certain that no other daemon is working.
        self.engine
            .recover_after_restart()
            .await
            .context("failed to restore the operation queue")?;
        let mut roots = vec![self.config.cache_root.clone()];
        if !is_fuse_mounted(&self.config.sync_root) {
            roots.push(self.config.sync_root.clone());
        }
        tokio::task::spawn_blocking(move || {
            roots.iter().for_each(|root| remove_unfinished_copies(root));
        })
        .await?;

        let (tray_state_tx, tray_state_rx) = mpsc::unbounded_channel::<TraySyncState>();
        let shutdown = CancellationToken::new();
        let tray_handle = tokio::spawn(async move {
            if let Err(err) = run_status_tray(quit_tx, tray_state_rx).await {
                eprintln!("[yadiskd] warning: failed to start status tray: {err:#}");
            }
        });
        let _ = tray_state_tx.send(TraySyncState::Normal);
        let sync_root_available = Arc::new(AtomicBool::new(
            is_sync_root_available(&self.config.sync_root).await,
        ));
        let materialize_refresh_requested = Arc::new(AtomicBool::new(false));
        let cloud_sync_error = Arc::new(AtomicBool::new(false));
        let cloud_space_low = Arc::new(AtomicBool::new(false));
        let network_available = Arc::new(AtomicBool::new(true));
        if !sync_root_available.load(Ordering::SeqCst) {
            eprintln!(
                "[yadiskd] sync root is unavailable: {}",
                self.config.sync_root.display()
            );
        }

        let (local_tx, local_rx) = mpsc::unbounded_channel::<LocalEvent>();
        let watcher_handle = if self.config.enable_local_watcher {
            let watcher_sync_root = self.config.sync_root.clone();
            let sync_root_available_watcher = Arc::clone(&sync_root_available);
            let folder_watcher = Arc::clone(&folder);
            let shutdown_watcher = shutdown.child_token();
            Some(tokio::spawn(async move {
                let mut watcher: Option<(
                    notify::RecommendedWatcher,
                    mpsc::UnboundedReceiver<LocalEvent>,
                )> = None;
                let mut watcher_generation = folder_watcher.generation.load(Ordering::SeqCst);
                let mut warned = false;
                loop {
                    if shutdown_watcher.is_cancelled() {
                        break;
                    }
                    let current_generation = folder_watcher.generation.load(Ordering::SeqCst);
                    if current_generation != watcher_generation {
                        watcher = None;
                        watcher_generation = current_generation;
                    }
                    if !sync_root_available_watcher.load(Ordering::SeqCst)
                        || is_fuse_mounted(&watcher_sync_root)
                    {
                        watcher = None;
                        warned = false;
                        if sleep_or_shutdown(&shutdown_watcher, Duration::from_secs(1)).await {
                            break;
                        }
                        continue;
                    }
                    if watcher.is_none() {
                        match start_notify_watcher(&watcher_sync_root) {
                            Ok(bundle) => {
                                watcher = Some(bundle);
                                if folder_watcher.is_unwatched.swap(false, Ordering::SeqCst) {
                                    folder_watcher.rescan();
                                }
                                warned = false;
                            }
                            Err(err) => {
                                if !warned {
                                    eprintln!(
                                        "[yadiskd] warning: failed to start local watcher: {err}"
                                    );
                                    warned = true;
                                }
                                folder_watcher.is_unwatched.store(true, Ordering::SeqCst);
                                folder_watcher.rescan();
                                if sleep_or_shutdown(&shutdown_watcher, WATCH_RETRY_INTERVAL).await
                                {
                                    break;
                                }
                                continue;
                            }
                        }
                    }
                    let Some((_, rx)) = watcher.as_mut() else {
                        continue;
                    };
                    tokio::select! {
                        _ = shutdown_watcher.cancelled() => break,
                        event = rx.recv() => match event {
                            Some(LocalEvent::Rescan) => {
                                eprintln!("[yadiskd] some local events were lost, looking again");
                                folder_watcher.rescan();
                            }
                            Some(event) => {
                                folder_watcher.events_waiting.fetch_add(1, Ordering::SeqCst);
                                let _ = local_tx.send(event);
                            }
                            None => {
                                watcher = None;
                            }
                        },
                        _ = tokio::time::sleep(Duration::from_secs(1)) => {
                            if !sync_root_available_watcher.load(Ordering::SeqCst)
                                || folder_watcher.generation.load(Ordering::SeqCst)
                                    != watcher_generation
                            {
                                watcher = None;
                            }
                        }
                    }
                }
            }))
        } else {
            None
        };

        let engine_for_cloud = Arc::clone(&self.engine);
        let remote_root = self.config.remote_root.clone();
        let cloud_poll_interval = self.config.cloud_poll_interval;
        let sync_root_available_cloud = Arc::clone(&sync_root_available);
        let cloud_sync_error_cloud = Arc::clone(&cloud_sync_error);
        let cloud_space_low_cloud = Arc::clone(&cloud_space_low);
        let network_available_cloud = Arc::clone(&network_available);
        let folder_cloud = Arc::clone(&folder);
        let shutdown_cloud = shutdown.child_token();
        let cloud_handle = tokio::spawn(async move {
            loop {
                if shutdown_cloud.is_cancelled() {
                    break;
                }
                if !engine_for_cloud.has_token() {
                    folder_cloud.is_listed.store(false, Ordering::SeqCst);
                }
                if !engine_for_cloud.has_token()
                    || !sync_root_available_cloud.load(Ordering::SeqCst)
                {
                    if sleep_or_shutdown(&shutdown_cloud, cloud_poll_interval).await {
                        break;
                    }
                    continue;
                }
                let listing_started = std::time::Instant::now();
                match engine_for_cloud
                    .sync_directory_incremental(&remote_root)
                    .await
                {
                    Ok(delta) => {
                        folder_cloud.is_listed.store(true, Ordering::SeqCst);
                        if !network_available_cloud.swap(true, Ordering::SeqCst) {
                            eprintln!("[yadiskd] network restored");
                            if let Err(err) = engine_for_cloud.retry_delayed_now().await {
                                eprintln!("[yadiskd] failed to resume delayed work: {err}");
                            }
                        }
                        cloud_sync_error_cloud.store(false, Ordering::SeqCst);
                        if let Some(space_status) = engine_for_cloud.cloud_space_status().await {
                            cloud_space_low_cloud.store(space_status.low, Ordering::SeqCst);
                        }
                        if delta.changed > 0 || delta.deleted > 0 || delta.enqueued_downloads > 0 {
                            eprintln!(
                                "[yadiskd] cloud delta: changed={}, deleted={}, enqueued_downloads={}",
                                delta.changed, delta.deleted, delta.enqueued_downloads
                            );
                        }
                    }
                    Err(err) => {
                        if next_network_availability(Err(&err)) {
                            network_available_cloud.store(true, Ordering::SeqCst);
                            cloud_sync_error_cloud.store(true, Ordering::SeqCst);
                            eprintln!("[yadiskd] cloud sync error: {err}");
                        } else {
                            let was_online = network_available_cloud.swap(false, Ordering::SeqCst);
                            cloud_sync_error_cloud.store(false, Ordering::SeqCst);
                            cloud_space_low_cloud.store(false, Ordering::SeqCst);
                            if was_online {
                                eprintln!("[yadiskd] network unavailable: {err}");
                            }
                        }
                    }
                }
                let pause = pause_after_listing(cloud_poll_interval, listing_started.elapsed());
                if sleep_or_shutdown(&shutdown_cloud, pause).await {
                    break;
                }
            }
        });

        let mut worker_handles = Vec::new();
        for _ in 0..self.config.worker_count {
            worker_handles.push(tokio::spawn(run_worker(
                Arc::clone(&self.engine),
                self.config.worker_interval,
                Arc::clone(&sync_root_available),
                Arc::clone(&network_available),
                shutdown.child_token(),
            )));
        }

        let token_storage_handle = tokio::spawn(wait_for_token_storage(
            Arc::clone(&self.engine),
            shutdown.child_token(),
        ));

        let engine_for_materialize = Arc::clone(&self.engine);
        let materialize_sync_root = self.config.sync_root.clone();
        let materialize_cache_root = self.config.cache_root.clone();
        let materialize_remote_root = self.config.remote_root.clone();
        let folder_materialize = Arc::clone(&folder);
        let sync_root_available_materialize = Arc::clone(&sync_root_available);
        let materialize_refresh_requested_materialize = Arc::clone(&materialize_refresh_requested);
        let shutdown_materialize = shutdown.child_token();
        let materialize_handle = tokio::spawn(async move {
            let mut history = MaterializeHistory::default();
            let mut watch = IndexWatch::default();
            loop {
                if shutdown_materialize.is_cancelled() {
                    break;
                }
                let access = folder_materialize.access.read().await;
                let mounted = folder_materialize
                    .belongs_to_mount(&engine_for_materialize)
                    .await
                    .unwrap_or(true);
                if mounted
                    || !engine_for_materialize.has_token()
                    || !sync_root_available_materialize.load(Ordering::SeqCst)
                {
                    // Events are dropped meanwhile, so start over with a scan.
                    folder_materialize.reset();
                    history = MaterializeHistory::default();
                    drop(access);
                    if sleep_or_shutdown(&shutdown_materialize, Duration::from_secs(1)).await {
                        break;
                    }
                    continue;
                }
                if materialize_refresh_requested_materialize.swap(false, Ordering::SeqCst) {
                    folder_materialize.reset();
                    history = MaterializeHistory::default();
                }
                // Their paths would look deleted or new.
                if folder_materialize.events_waiting.load(Ordering::SeqCst) > 0 {
                    watch.repeat();
                    drop(access);
                    if sleep_or_shutdown(&shutdown_materialize, Duration::from_millis(200)).await {
                        break;
                    }
                    continue;
                }
                let in_sync = folder_materialize.in_sync.load(Ordering::SeqCst);
                if !in_sync || !history.is_settled() {
                    watch.repeat();
                }
                if !watch.needs_pass(engine_for_materialize.index_changes()) && !history.skip_pass()
                {
                    drop(access);
                    if sleep_or_shutdown(&shutdown_materialize, Duration::from_secs(1)).await {
                        break;
                    }
                    continue;
                }
                let scanned = if in_sync {
                    ingest_missed_paths(
                        &engine_for_materialize,
                        &materialize_sync_root,
                        &materialize_cache_root,
                        &materialize_remote_root,
                        &mut history,
                    )
                    .await
                } else {
                    apply_offline_changes(
                        &engine_for_materialize,
                        &materialize_sync_root,
                        &materialize_cache_root,
                        &materialize_remote_root,
                        &history,
                    )
                    .await
                };
                if let Err(err) = scanned {
                    watch.repeat();
                    eprintln!("[yadiskd] local scan error: {err}");
                    // Without the scan deleted files would be restored and local
                    // changes missed, so try again before touching anything.
                    if !in_sync {
                        drop(access);
                        if sleep_or_shutdown(&shutdown_materialize, Duration::from_secs(5)).await {
                            break;
                        }
                        continue;
                    }
                }
                match materialize_sync_tree(
                    &engine_for_materialize,
                    &materialize_sync_root,
                    &materialize_cache_root,
                    &materialize_remote_root,
                    &mut history,
                )
                .await
                {
                    Ok(total_items) => {
                        match collect_materialized_local_paths(
                            &engine_for_materialize,
                            &materialize_sync_root,
                            &materialize_remote_root,
                        )
                        .await
                        {
                            Ok(current_paths) => {
                                let removable = history.finish_pass(current_paths);
                                if in_sync {
                                    let failed = prune_removed_materialized_paths(
                                        &removable,
                                        &history.materialized,
                                        &materialize_sync_root,
                                        &materialize_cache_root,
                                        &materialize_remote_root,
                                    )
                                    .await;
                                    history.untrashed.extend(failed);
                                } else {
                                    // Not looked at while the scan was due.
                                    history.untrashed.extend(removable);
                                }
                                folder_materialize.is_incomplete.store(
                                    !history.failed.is_empty() || !history.untrashed.is_empty(),
                                    Ordering::SeqCst,
                                );
                            }
                            Err(err) => {
                                watch.repeat();
                                eprintln!("[yadiskd] materialize metadata collection error: {err}")
                            }
                        }

                        if !in_sync {
                            eprintln!("[yadiskd] metadata tree initialized: {total_items} entries");
                            folder_materialize
                                .events_enabled
                                .store(true, Ordering::SeqCst);
                            folder_materialize.in_sync.store(true, Ordering::SeqCst);
                            // Changes made during this pass had no events.
                            history.passes_since_scan = RESCAN_PASSES;
                        }
                    }
                    Err(err) => {
                        folder_materialize.reset();
                        eprintln!("[yadiskd] materialize error: {err}");
                    }
                }
                drop(access);
                if sleep_or_shutdown(&shutdown_materialize, Duration::from_secs(1)).await {
                    break;
                }
            }
        });

        let engine_for_storage = Arc::clone(&self.engine);
        let storage_sync_root = self.config.sync_root.clone();
        let sync_root_available_storage = Arc::clone(&sync_root_available);
        let folder_storage = Arc::clone(&folder);
        let materialize_refresh_requested_storage = Arc::clone(&materialize_refresh_requested);
        let shutdown_storage = shutdown.child_token();
        let storage_handle = tokio::spawn(async move {
            let mut known = sync_root_available_storage.load(Ordering::SeqCst);
            let mut known_identity = if known {
                sync_root_identity(&storage_sync_root).await
            } else {
                None
            };
            loop {
                if shutdown_storage.is_cancelled() {
                    break;
                }
                let current_identity = sync_root_identity(&storage_sync_root).await;
                let available = current_identity.is_some();
                let refresh_required =
                    should_refresh_materialized_sync_root(known_identity, current_identity);
                if available != known || refresh_required {
                    sync_root_available_storage.store(available, Ordering::SeqCst);
                    if available {
                        if known {
                            eprintln!(
                                "[yadiskd] sync root replaced, refreshing local snapshot: {}",
                                storage_sync_root.display()
                            );
                        } else {
                            eprintln!(
                                "[yadiskd] sync root restored: {}",
                                storage_sync_root.display()
                            );
                        }
                        folder_storage.events_enabled.store(false, Ordering::SeqCst);
                        materialize_refresh_requested_storage.store(true, Ordering::SeqCst);
                        folder_storage.generation.fetch_add(1, Ordering::SeqCst);
                        if let Err(err) = engine_for_storage.requeue_orphaned_work().await {
                            eprintln!("[yadiskd] failed to resume interrupted work: {err}");
                        }
                    } else {
                        eprintln!(
                            "[yadiskd] sync root unavailable, pausing local operations: {}",
                            storage_sync_root.display()
                        );
                        folder_storage.events_enabled.store(false, Ordering::SeqCst);
                        materialize_refresh_requested_storage.store(false, Ordering::SeqCst);
                        engine_for_storage.cancel_all_transfers();
                    }
                    known = available;
                    known_identity = current_identity;
                } else {
                    known_identity = current_identity;
                }
                if sleep_or_shutdown(&shutdown_storage, Duration::from_secs(2)).await {
                    break;
                }
            }
        });

        let engine_for_eviction = Arc::clone(&self.engine);
        let eviction_root = self.config.remote_root.clone();
        let cache_root = self.config.cache_root.clone();
        let cache_max_bytes = self.config.cache_max_bytes;
        let eviction_interval = self.config.eviction_interval;
        let folder_eviction = Arc::clone(&folder);
        let shutdown_eviction = shutdown.child_token();
        let eviction_handle = tokio::spawn(async move {
            loop {
                if shutdown_eviction.is_cancelled() {
                    break;
                }
                // In a plain folder this would empty the files of the user.
                if is_fuse_mounted(&folder_eviction.sync_root)
                    && let Err(err) = run_cache_eviction_once(
                        &engine_for_eviction,
                        &cache_root,
                        &eviction_root,
                        cache_max_bytes,
                    )
                    .await
                {
                    eprintln!("[yadiskd] failed to clean the cache: {err:#}");
                }
                if sleep_or_shutdown(&shutdown_eviction, eviction_interval).await {
                    break;
                }
            }
        });

        let signal_emitter = SignalEmitter::new(&dbus_connection, DBUS_OBJECT_PATH_SYNC)
            .context("failed to create D-Bus signal emitter")?
            .into_owned();
        let control_signal_emitter = SignalEmitter::new(&dbus_connection, DBUS_OBJECT_PATH_CONTROL)
            .context("failed to create control D-Bus signal emitter")?
            .into_owned();
        let engine_for_signals = Arc::clone(&self.engine);
        let signal_root = self.config.remote_root.clone();
        let provider_root = self.config.sync_root.clone();
        let folder_signal = Arc::clone(&folder);
        let mut cloud_provider = CloudProvider::new(dbus_connection.clone());
        let tray_state_tx_signal = tray_state_tx.clone();
        let sync_root_available_signal = Arc::clone(&sync_root_available);
        let cloud_sync_error_signal = Arc::clone(&cloud_sync_error);
        let cloud_space_low_signal = Arc::clone(&cloud_space_low);
        let network_available_signal = Arc::clone(&network_available);
        let daemon_status_signal = Arc::clone(&daemon_status);
        let shutdown_signal = shutdown.child_token();
        let signal_handle = tokio::spawn(async move {
            let mut known_states: HashMap<String, &'static str> = HashMap::new();
            let mut current_states: HashMap<String, &'static str> = HashMap::new();
            let mut watch = IndexWatch::default();
            let mut known_tray_state: Option<TraySyncState> = None;
            let mut known_tray_language: Option<String> = None;
            let mut known_daemon_state: Option<(&'static str, &'static str)> = None;
            // Older conflicts were reported before.
            let mut last_conflict_id = match engine_for_signals.list_conflicts().await {
                Ok(conflicts) => conflicts.iter().map(|c| c.id).max().unwrap_or(0),
                Err(_) => 0,
            };

            loop {
                if shutdown_signal.is_cancelled() {
                    break;
                }
                let tray_language =
                    resolve_effective_language(load_ui_preferences().language_preference);
                let language_changed =
                    known_tray_language.as_deref() != Some(tray_language.as_str());
                // See the eviction task.
                if engine_for_signals.set_evicts_cache(is_fuse_mounted(&folder_signal.sync_root)) {
                    watch.repeat();
                }
                let index_changed = watch.needs_pass(engine_for_signals.index_changes());
                let mut readable = true;
                if index_changed {
                    match engine_for_signals.display_states(&signal_root).await {
                        Ok(states) => {
                            current_states = states
                                .into_iter()
                                .map(|(path, state)| {
                                    let state = SyncDbusService::from_path_display_state(state);
                                    (path, state.as_str())
                                })
                                .collect();
                        }
                        Err(_) => {
                            readable = false;
                            watch.repeat();
                        }
                    }
                }
                if readable {
                    if index_changed && let Err(err) = engine_for_signals.flush_index().await {
                        eprintln!("[yadiskd] failed to flush the index: {err}");
                    }
                    let changed = if index_changed {
                        // Late listeners ask for the full state.
                        changed_states(&known_states, &current_states)
                    } else {
                        Vec::new()
                    };
                    for (path, state) in changed {
                        if let Err(err) =
                            SyncDbusService::state_changed(&signal_emitter, &path, state).await
                        {
                            watch.repeat();
                            eprintln!("[yadiskd] failed to emit state_changed for {path}: {err}");
                        } else if current_states.contains_key(&path) {
                            known_states.insert(path, state);
                        } else {
                            known_states.remove(&path);
                        }
                    }
                    let has_active_work = engine_for_signals
                        .has_active_or_queued_work()
                        .await
                        .unwrap_or(false);
                    let sync_root_ready = sync_root_available_signal.load(Ordering::SeqCst);
                    let network_ready = network_available_signal.load(Ordering::SeqCst);
                    let cloud_error = cloud_sync_error_signal.load(Ordering::SeqCst);
                    let cloud_space_warn = cloud_space_low_signal.load(Ordering::SeqCst);
                    let is_listing = engine_for_signals.has_token()
                        && !folder_signal.is_listed.load(Ordering::SeqCst);
                    let tray_state = effective_tray_state(
                        &current_states,
                        has_active_work || is_listing,
                        sync_root_ready,
                        network_ready,
                        cloud_error,
                    );
                    if known_tray_state != Some(tray_state) || language_changed {
                        let _ = tray_state_tx_signal.send(tray_state);
                        known_tray_state = Some(tray_state);
                    }
                    if let Err(err) = cloud_provider
                        .update(
                            &provider_root,
                            &tray_language,
                            engine_for_signals.auth_status(),
                            tray_state,
                        )
                        .await
                    {
                        eprintln!("[yadiskd] failed to update the entry in Files: {err}");
                    }
                    let daemon_state = if !sync_root_ready {
                        ("error", "sync root unavailable")
                    } else if !network_ready {
                        ("offline", "network unavailable")
                    } else if engine_for_signals.auth_status() == AuthStatus::OtherAccount {
                        ("error", "another account")
                    } else if engine_for_signals.has_token() && folder_signal.misses_mount() {
                        ("error", "folder is not mounted")
                    } else if folder_signal.is_unwatched.load(Ordering::SeqCst) {
                        ("error", "folder is not watched")
                    } else if folder_signal.is_incomplete.load(Ordering::SeqCst) {
                        ("error", "folder is incomplete")
                    } else if cloud_space_warn {
                        ("running", "cloud space low")
                    } else {
                        match tray_state {
                            TraySyncState::Normal => ("running", "idle"),
                            TraySyncState::Syncing if is_listing && !has_active_work => {
                                ("busy", "reading the cloud")
                            }
                            TraySyncState::Syncing => ("busy", "queued or active operations"),
                            TraySyncState::Error => ("error", "sync engine reported an error"),
                        }
                    };
                    if known_daemon_state != Some(daemon_state) {
                        {
                            let mut status = daemon_status_signal.write().await;
                            *status = (daemon_state.0.to_string(), daemon_state.1.to_string());
                        }
                        if let Err(err) = ControlDbusService::daemon_status_changed(
                            &control_signal_emitter,
                            daemon_state.0,
                            daemon_state.1,
                        )
                        .await
                        {
                            eprintln!("[yadiskd] failed to emit daemon_status_changed: {err}");
                        } else {
                            known_daemon_state = Some(daemon_state);
                        }
                    }
                } else if known_tray_state != Some(TraySyncState::Error) || language_changed {
                    let _ = tray_state_tx_signal.send(TraySyncState::Error);
                    known_tray_state = Some(TraySyncState::Error);
                }
                known_tray_language = Some(tray_language);

                if index_changed && let Ok(conflicts) = engine_for_signals.list_conflicts().await {
                    for conflict in conflicts {
                        if conflict.id <= last_conflict_id {
                            continue;
                        }
                        let id = u64::try_from(conflict.id).unwrap_or(0);
                        if let Err(err) = SyncDbusService::conflict_added(
                            &signal_emitter,
                            id,
                            &conflict.path,
                            &conflict.renamed_local,
                        )
                        .await
                        {
                            eprintln!(
                                "[yadiskd] failed to emit conflict_added for {}: {err}",
                                conflict.path
                            );
                        } else {
                            last_conflict_id = conflict.id;
                            notify_about_conflict(
                                signal_emitter.connection(),
                                &conflict.path,
                                &conflict.renamed_local,
                            )
                            .await;
                        }
                    }
                }

                if sleep_or_shutdown(&shutdown_signal, Duration::from_secs(1)).await {
                    break;
                }
            }
        });

        let local_handle = if self.config.enable_local_watcher {
            let mut rx = local_rx;
            let engine_for_local = Arc::clone(&self.engine);
            let local_sync_root = self.config.sync_root.clone();
            let local_cache_root = self.config.cache_root.clone();
            let local_remote_root = self.config.remote_root.clone();
            let folder_local = Arc::clone(&folder);
            let sync_root_available_local = Arc::clone(&sync_root_available);
            let shutdown_local = shutdown.child_token();
            Some(tokio::spawn(async move {
                let mut seen_uploads: HashMap<String, (u64, u128)> = HashMap::new();
                loop {
                    let event = tokio::select! {
                        _ = shutdown_local.cancelled() => break,
                        event = rx.recv() => match event {
                            Some(event) => event,
                            None => break,
                        },
                    };
                    let _handled = WaitingEvent(&folder_local.events_waiting);
                    let _access = folder_local.access.read().await;
                    if !folder_local.events_enabled.load(Ordering::SeqCst) {
                        continue;
                    }
                    if !sync_root_available_local.load(Ordering::SeqCst) {
                        continue;
                    }
                    handle_local_event(
                        &engine_for_local,
                        &local_sync_root,
                        &local_cache_root,
                        &local_remote_root,
                        &mut seen_uploads,
                        event,
                    )
                    .await;
                }
            }))
        } else {
            None
        };

        // systemd stops services with SIGTERM.
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .context("failed to install the SIGTERM handler")?;
        tokio::select! {
            res = tokio::signal::ctrl_c() => {
                res.context("failed waiting for shutdown signal")?;
            }
            _ = terminate.recv() => {
                eprintln!("[yadiskd] stopping on SIGTERM");
            }
            // Closed without a message if there is no tray.
            Some(()) = quit_rx.recv() => {
                eprintln!("[yadiskd] quit requested");
            }
        }

        shutdown.cancel();
        self.engine.cancel_all_transfers();
        drop(tray_state_tx);

        shutdown_task("cloud", cloud_handle).await;
        for handle in worker_handles {
            shutdown_task("worker", handle).await;
        }
        shutdown_task("token storage", token_storage_handle).await;
        shutdown_task("materialize", materialize_handle).await;
        shutdown_task("storage", storage_handle).await;
        shutdown_task("eviction", eviction_handle).await;
        shutdown_task("signals", signal_handle).await;
        if let Some(handle) = watcher_handle {
            shutdown_task("watcher", handle).await;
        }
        if let Some(handle) = local_handle {
            shutdown_task("local-events", handle).await;
        }
        shutdown_task("tray", tray_handle).await;

        Ok(())
    }
}

/// Counts an event as handled in the end, whatever happens to it.
struct WaitingEvent<'a>(&'a std::sync::atomic::AtomicUsize);

impl Drop for WaitingEvent<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

pub(crate) async fn sleep_or_shutdown(shutdown: &CancellationToken, duration: Duration) -> bool {
    tokio::select! {
        _ = shutdown.cancelled() => true,
        _ = tokio::time::sleep(duration) => false,
    }
}

/// Executes queued operations one after another. Several workers run at once;
/// the engine keeps operations on related paths apart.
async fn run_worker(
    engine: Arc<SyncEngine>,
    idle_interval: Duration,
    sync_root_available: Arc<AtomicBool>,
    network_available: Arc<AtomicBool>,
    shutdown: CancellationToken,
) {
    while !shutdown.is_cancelled() {
        let pause = if !engine.has_token() || !sync_root_available.load(Ordering::SeqCst) {
            idle_interval
        } else if !network_available.load(Ordering::SeqCst) {
            Duration::from_secs(2)
        } else {
            match engine.run_once().await {
                Ok(true) => continue,
                Ok(false) => idle_interval,
                Err(err) => {
                    eprintln!("[yadiskd] worker error: {err}");
                    idle_interval
                }
            }
        };
        if sleep_or_shutdown(&shutdown, pause).await {
            break;
        }
    }
}

async fn shutdown_task(name: &str, mut handle: JoinHandle<()>) {
    match tokio::time::timeout(SHUTDOWN_TASK_TIMEOUT, &mut handle).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) if err.is_cancelled() => {}
        Ok(Err(err)) => {
            eprintln!("[yadiskd] task {name} exited with join error: {err}");
        }
        Err(_) => {
            eprintln!("[yadiskd] task {name} did not stop in time; aborting");
            handle.abort();
            if let Err(err) = handle.await
                && !err.is_cancelled()
            {
                eprintln!("[yadiskd] task {name} aborted with join error: {err}");
            }
        }
    }
}

include!("daemon_helpers.rs");
include!("daemon_materialize.rs");
include!("daemon_scan.rs");
include!("daemon_mount.rs");
include!("daemon_pace.rs");

#[cfg(test)]
#[path = "daemon_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "daemon_sync_tests.rs"]
mod sync_tests;
