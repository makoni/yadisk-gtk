use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use thiserror::Error;
use yadisk_integrations::i18n::{product_name, sync_with_saved_language, tr};
use yadisk_integrations::ids::{
    APP_ID_GTK, DBUS_ERROR_BUSY, DBUS_ERROR_NOT_FOUND, DBUS_INTERFACE_SYNC, DBUS_NAME_SYNC,
    DBUS_OBJECT_PATH_SYNC,
};
use zbus::blocking::{Connection, connection::Builder as ConnectionBuilder, fdo::DBusProxy};
use zbus::blocking::{MessageIterator, Proxy};
use zbus::{MatchRule, Message, message::Type as MessageType};

/// Calls are made from background threads only, so a slow answer is harmless.
const SYNC_DBUS_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncUiState {
    CloudOnly,
    Cached,
    Partial,
    /// Downloaded because it was opened, and may be removed again.
    Temporary,
    Syncing,
    Error,
}

impl SyncUiState {
    /// Returns `None` for files the daemon does not know.
    pub fn from_dbus(value: &str) -> Option<Self> {
        match value {
            "cloud_only" => Some(Self::CloudOnly),
            "cached" => Some(Self::Cached),
            "partial" => Some(Self::Partial),
            "temporary" => Some(Self::Temporary),
            "syncing" => Some(Self::Syncing),
            "error" => Some(Self::Error),
            _ => None,
        }
    }

    pub fn as_dbus(self) -> &'static str {
        match self {
            Self::CloudOnly => "cloud_only",
            Self::Cached => "cached",
            Self::Partial => "partial",
            Self::Temporary => "temporary",
            Self::Syncing => "syncing",
            Self::Error => "error",
        }
    }

    pub fn badge_label(self) -> String {
        sync_with_saved_language();
        match self {
            Self::CloudOnly => tr("Only in cloud"),
            Self::Cached => tr("Available offline"),
            Self::Partial => tr("Partially available offline"),
            Self::Temporary => tr("Downloaded temporarily"),
            Self::Syncing => tr("Syncing"),
            Self::Error => tr("Sync error"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NautilusAction {
    RemoveOfflineCopy,
    DownloadNow,
    RetrySync,
}

impl NautilusAction {
    pub fn id(self) -> &'static str {
        match self {
            Self::RemoveOfflineCopy => "remove_offline_copy",
            Self::DownloadNow => "download_now",
            Self::RetrySync => "retry_sync",
        }
    }

    pub fn label(self) -> String {
        sync_with_saved_language();
        match self {
            Self::RemoveOfflineCopy => tr("Remove Offline Copy"),
            Self::DownloadNow => tr("Make Available Offline"),
            Self::RetrySync => tr("Retry Sync"),
        }
    }
}

pub fn emblem_for_state(state: SyncUiState) -> &'static str {
    match state {
        SyncUiState::CloudOnly => "cloud-outline-thin-symbolic",
        SyncUiState::Cached => "check-round-outline-symbolic",
        SyncUiState::Partial | SyncUiState::Temporary => "cloud-outline-thin-symbolic",
        SyncUiState::Syncing => "update-symbolic",
        SyncUiState::Error => "dialog-error-symbolic",
    }
}

pub fn visible_actions_for_state(state: SyncUiState) -> Vec<NautilusAction> {
    match state {
        SyncUiState::CloudOnly => vec![NautilusAction::DownloadNow],
        SyncUiState::Partial | SyncUiState::Temporary => {
            vec![
                NautilusAction::DownloadNow,
                NautilusAction::RemoveOfflineCopy,
            ]
        }
        SyncUiState::Cached => vec![NautilusAction::RemoveOfflineCopy],
        SyncUiState::Syncing => Vec::new(),
        // The other files of a folder may be fine.
        SyncUiState::Error => vec![
            NautilusAction::DownloadNow,
            NautilusAction::RetrySync,
            NautilusAction::RemoveOfflineCopy,
        ],
    }
}

/// Actions for a selection. Each comes with the files it applies to, because the
/// selected files may be in different states.
pub fn menu_for_selection(
    selection: &[(PathBuf, Option<SyncUiState>)],
) -> Vec<(NautilusAction, Vec<PathBuf>)> {
    [
        NautilusAction::DownloadNow,
        NautilusAction::RetrySync,
        NautilusAction::RemoveOfflineCopy,
    ]
    .into_iter()
    .filter_map(|action| {
        let paths: Vec<_> = selection
            .iter()
            .filter(|(_, state)| {
                state.is_some_and(|state| visible_actions_for_state(state).contains(&action))
            })
            .map(|(path, _)| path.clone())
            .collect();
        (!paths.is_empty()).then_some((action, paths))
    })
    .collect()
}

/// States of all files as last reported by the daemon. Paths look like `/Docs/A`.
#[derive(Debug, Default)]
pub struct StateCache {
    states: HashMap<String, SyncUiState>,
    /// Files that were asked about, so that only these are refreshed.
    shown: HashSet<String>,
}

impl StateCache {
    pub fn show(&mut self, path: &str) -> Option<SyncUiState> {
        if !self.shown.contains(path) {
            self.shown.insert(path.to_string());
        }
        self.get(path)
    }

    pub fn get(&self, path: &str) -> Option<SyncUiState> {
        self.states.get(path).copied()
    }

    /// Returns whether the file has to be drawn again.
    pub fn set(&mut self, path: &str, state: Option<SyncUiState>) -> bool {
        let previous = match state {
            Some(state) => self.states.insert(path.to_string(), state),
            None => self.states.remove(path),
        };
        previous != state && self.shown.contains(path)
    }

    /// Replaces all states and returns the files that have to be drawn again.
    pub fn replace(&mut self, states: HashMap<String, SyncUiState>) -> Vec<String> {
        let previous = std::mem::replace(&mut self.states, states);
        self.shown
            .iter()
            .filter(|path| previous.get(*path) != self.states.get(*path))
            .cloned()
            .collect()
    }
}

#[derive(Debug, Error)]
pub enum ExtensionError {
    #[error("dbus error: {0}")]
    Dbus(#[from] zbus::Error),
    #[error("fdo error: {0}")]
    Fdo(#[from] zbus::fdo::Error),
}

pub struct SyncDbusClient {
    connection: Connection,
}

impl SyncDbusClient {
    pub fn connect_session() -> Result<Self, ExtensionError> {
        Ok(Self {
            connection: ConnectionBuilder::session()?
                .method_timeout(SYNC_DBUS_TIMEOUT)
                .build()?,
        })
    }

    fn proxy(&self) -> Result<Proxy<'_>, ExtensionError> {
        Ok(Proxy::new(
            &self.connection,
            DBUS_NAME_SYNC,
            DBUS_OBJECT_PATH_SYNC,
            DBUS_INTERFACE_SYNC,
        )?)
    }

    /// Whether the daemon runs. Unlike a call to it, this never starts it.
    pub fn daemon_running(&self) -> Result<bool, ExtensionError> {
        let name = DBUS_NAME_SYNC.try_into().map_err(zbus::Error::from)?;
        Ok(DBusProxy::new(&self.connection)?.name_has_owner(name)?)
    }

    pub fn sync_root(&self) -> Result<PathBuf, ExtensionError> {
        let root: String = self.proxy()?.call("GetSyncRoot", &())?;
        Ok(PathBuf::from(root))
    }

    pub fn full_state(&self) -> Result<HashMap<String, SyncUiState>, ExtensionError> {
        type Conflicts = Vec<(u64, String, String)>;
        let (states, _): (Vec<(String, String)>, Conflicts) =
            self.proxy()?.call("GetFullState", &())?;
        Ok(states
            .into_iter()
            .filter_map(|(path, state)| Some((slash_path(&path), SyncUiState::from_dbus(&state)?)))
            .collect())
    }

    pub fn perform_action(
        &self,
        remote_path: &str,
        action: NautilusAction,
    ) -> Result<(), ExtensionError> {
        let method = match action {
            NautilusAction::RemoveOfflineCopy => "Evict",
            NautilusAction::DownloadNow => "Download",
            NautilusAction::RetrySync => "Retry",
        };
        self.proxy()?.call_method(method, &(remote_path))?;
        Ok(())
    }

    /// Files has no place for errors of an extension.
    pub fn show_failure(
        &self,
        action: NautilusAction,
        failures: &[(String, ExtensionError)],
    ) -> Result<(), ExtensionError> {
        let Some(body) = failure_text(failures) else {
            return Ok(());
        };
        let title = tr("Could not complete: {action}").replace("{action}", &action.label());
        self.connection.call_method(
            Some("org.freedesktop.Notifications"),
            "/org/freedesktop/Notifications",
            Some("org.freedesktop.Notifications"),
            "Notify",
            &(
                product_name(),
                0u32,
                APP_ID_GTK,
                title,
                body,
                Vec::<&str>::new(),
                HashMap::<&str, zbus::zvariant::Value>::new(),
                -1i32,
            ),
        )?;
        Ok(())
    }
}

/// Names the first files and why the action did not work for them.
fn failure_text(failures: &[(String, ExtensionError)]) -> Option<String> {
    const SHOWN: usize = 3;
    if failures.is_empty() {
        return None;
    }
    let mut lines: Vec<_> = failures
        .iter()
        .take(SHOWN)
        .map(|(path, err)| {
            let name = path.rsplit('/').next().unwrap_or(path);
            // The notification server may understand markup.
            let name = name.replace('&', "&amp;").replace('<', "&lt;");
            format!("{name}: {}", describe_error(err))
        })
        .collect();
    if failures.len() > SHOWN {
        lines
            .push(tr("and {count} more").replace("{count}", &(failures.len() - SHOWN).to_string()));
    }
    Some(lines.join("\n"))
}

fn describe_error(err: &ExtensionError) -> String {
    let text = err.to_string();
    if text.contains(DBUS_ERROR_BUSY) {
        tr("there are changes that are not uploaded yet")
    } else if text.contains(DBUS_ERROR_NOT_FOUND) {
        tr("the file is not known to the sync service yet")
    } else if text.contains("ServiceUnknown") || text.contains("NameHasNoOwner") {
        tr("the sync service is not running")
    } else {
        tr("the sync service reported an error")
    }
}

/// `disk:/Docs/A` and `/Docs/A` name the same file.
pub fn slash_path(remote_path: &str) -> String {
    let rest = remote_path.strip_prefix("disk:").unwrap_or(remote_path);
    format!("/{}", rest.trim_start_matches('/'))
}

/// Returns `None` outside of the sync folder.
pub fn map_local_to_remote(local_path: &Path, sync_root: &Path) -> Option<String> {
    let relative = local_path.strip_prefix(sync_root).ok()?;
    Some(format!("/{}", relative.to_str()?))
}

pub fn map_remote_to_local_path(remote_path: &str, sync_root: &Path) -> PathBuf {
    sync_root.join(slash_path(remote_path).trim_start_matches('/'))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DaemonEvent {
    Started,
    Stopped,
    StateChanged {
        path: String,
        state: Option<SyncUiState>,
    },
}

/// Reports what the daemon does, including its start and exit.
pub struct DaemonEvents {
    messages: MessageIterator,
}

impl DaemonEvents {
    pub fn subscribe() -> Result<Self, ExtensionError> {
        let connection = Connection::session()?;
        // Created first, so that no signal is lost.
        let messages = MessageIterator::from(&connection);
        let bus = DBusProxy::new(&connection)?;
        bus.add_match_rule(
            MatchRule::builder()
                .msg_type(MessageType::Signal)
                .sender(DBUS_NAME_SYNC)?
                .interface(DBUS_INTERFACE_SYNC)?
                .member("StateChanged")?
                .build(),
        )?;
        bus.add_match_rule(
            MatchRule::builder()
                .msg_type(MessageType::Signal)
                .sender("org.freedesktop.DBus")?
                .member("NameOwnerChanged")?
                .arg(0, DBUS_NAME_SYNC)?
                .build(),
        )?;
        Ok(Self { messages })
    }

    /// Blocks until something happens. `None` means that the bus is gone.
    pub fn next_event(&mut self) -> Option<DaemonEvent> {
        self.messages
            .by_ref()
            .map_while(Result::ok)
            .find_map(|message| parse_daemon_event(&message))
    }
}

fn parse_daemon_event(message: &Message) -> Option<DaemonEvent> {
    let header = message.header();
    match header.member()?.as_str() {
        "StateChanged" => {
            let (path, state): (String, String) = message.body().deserialize().ok()?;
            Some(DaemonEvent::StateChanged {
                path: slash_path(&path),
                state: SyncUiState::from_dbus(&state),
            })
        }
        "NameOwnerChanged" => {
            let (name, _, owner): (String, String, String) = message.body().deserialize().ok()?;
            (name == DBUS_NAME_SYNC).then_some(if owner.is_empty() {
                DaemonEvent::Stopped
            } else {
                DaemonEvent::Started
            })
        }
        _ => None,
    }
}

#[cfg(feature = "nautilus-plugin")]
mod nautilus_plugin;

#[cfg(test)]
#[path = "lib_tests.rs"]
mod tests;
