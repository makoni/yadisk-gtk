use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use yadisk_integrations::ids::{
    DBUS_INTERFACE_CONTROL, DBUS_NAME_CONTROL, DBUS_OBJECT_PATH_CONTROL,
};
use zbus::blocking::{Connection, Proxy, connection::Builder as ConnectionBuilder, fdo::DBusProxy};

use crate::service_control::{ServiceAction, run_service_action};

const CONTROL_STATUS_TIMEOUT: Duration = Duration::from_secs(5);
const CONTROL_ACTION_TIMEOUT: Duration = Duration::from_secs(15);
const CONTROL_START_TIMEOUT: Duration = Duration::from_secs(20);
const CONTROL_START_POLL: Duration = Duration::from_millis(200);
const CONTROL_SUBMIT_AUTH_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlSnapshot {
    pub daemon_state: String,
    pub daemon_message: String,
    pub auth_state: String,
    pub auth_message: String,
    pub integration_state: String,
    pub integration_message: String,
}

/// What the daemon runs with. Its environment differs from that of the app.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonSettings {
    pub sync_root: String,
    pub cache_root: String,
    pub remote_root: String,
    pub cloud_poll_secs: u64,
    pub worker_loop_ms: u64,
    pub local_watcher_enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Problem {
    pub path: String,
    pub error: String,
    pub is_retried: bool,
}

/// Files that could not be synchronized. The list may be shorter than `total`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Problems {
    pub total: u64,
    pub files: Vec<Problem>,
}

pub struct ControlClient {}

/// Only the text of an error from the daemon, without technical names.
fn readable(err: zbus::Error) -> anyhow::Error {
    match err {
        zbus::Error::MethodError(_, Some(text), _) => anyhow::anyhow!(text),
        err => err.into(),
    }
}

impl ControlClient {
    /// Fails right away if the daemon does not run.
    pub fn connect() -> Result<Self> {
        let connection = connect_control(CONTROL_STATUS_TIMEOUT)?;
        let running = DBusProxy::new(&connection)?.name_has_owner(DBUS_NAME_CONTROL.try_into()?)?;
        anyhow::ensure!(running, "the sync service is not running");
        Ok(Self {})
    }

    /// Waits for a daemon that is starting. It appears on the bus only after it
    /// has opened the index and the keyring.
    pub fn wait() -> Result<Self> {
        let deadline = Instant::now() + CONTROL_START_TIMEOUT;
        loop {
            match Self::connect() {
                Err(_) if Instant::now() < deadline => std::thread::sleep(CONTROL_START_POLL),
                result => return result,
            }
        }
    }

    pub fn connect_or_start() -> Result<Self> {
        Self::connect().or_else(|_| {
            run_service_action(ServiceAction::Start)?;
            Self::wait()
        })
    }

    /// Restarts the daemon if the first attempt fails: it reads the OAuth
    /// credentials only when it starts.
    pub fn start_auth_with_retry() -> Result<String> {
        let first = match Self::connect_or_start().and_then(|client| client.start_auth()) {
            Ok(url) => return Ok(url),
            Err(err) => err,
        };
        run_service_action(ServiceAction::Restart)
            .and_then(|()| Self::wait())
            .and_then(|client| client.start_auth())
            .map_err(|retry| {
                anyhow::anyhow!("{first:#}; after restarting the sync service: {retry:#}")
            })
    }

    pub fn get_statuses(&self) -> Result<ControlSnapshot> {
        self.with_proxy(CONTROL_STATUS_TIMEOUT, |proxy| {
            snapshot_from_status_calls(
                status_call(proxy, "GetDaemonStatus"),
                status_call(proxy, "GetAuthState"),
                status_call(proxy, "GetIntegrationStatus"),
            )
        })
    }

    pub fn settings(&self) -> Result<DaemonSettings> {
        type Reply = (String, String, String, u64, u64, bool);
        self.with_proxy(CONTROL_STATUS_TIMEOUT, |proxy| {
            let (
                sync_root,
                cache_root,
                remote_root,
                cloud_poll_secs,
                worker_loop_ms,
                local_watcher_enabled,
            ): Reply = proxy.call("GetSettings", &()).map_err(readable)?;
            Ok(DaemonSettings {
                sync_root,
                cache_root,
                remote_root,
                cloud_poll_secs,
                worker_loop_ms,
                local_watcher_enabled,
            })
        })
    }

    pub fn problems(&self) -> Result<Problems> {
        self.with_proxy(CONTROL_STATUS_TIMEOUT, |proxy| {
            let (total, files): (u64, Vec<(String, String, i64)>) =
                proxy.call("ListProblems", &()).map_err(readable)?;
            let files = files
                .into_iter()
                .map(|(path, error, retry_at)| Problem {
                    path,
                    error,
                    is_retried: retry_at != 0,
                })
                .collect();
            Ok(Problems { total, files })
        })
    }

    pub fn retry_problems(&self) -> Result<()> {
        self.with_proxy(CONTROL_ACTION_TIMEOUT, |proxy| {
            proxy
                .call::<_, _, ()>("RetryProblems", &())
                .map_err(readable)
        })
    }

    pub fn start_auth(&self) -> Result<String> {
        self.with_proxy(CONTROL_ACTION_TIMEOUT, |proxy| {
            proxy.call("StartAuth", &()).map_err(readable)
        })
    }

    pub fn submit_auth_code(&self, code: &str) -> Result<()> {
        self.with_proxy(CONTROL_SUBMIT_AUTH_TIMEOUT, |proxy| {
            proxy
                .call::<_, _, ()>("SubmitAuthCode", &(code,))
                .map_err(readable)
        })
    }

    pub fn cancel_auth(&self) -> Result<()> {
        self.with_proxy(CONTROL_ACTION_TIMEOUT, |proxy| {
            proxy.call::<_, _, ()>("CancelAuth", &()).map_err(readable)
        })
    }

    pub fn logout(&self) -> Result<()> {
        self.with_proxy(CONTROL_ACTION_TIMEOUT, |proxy| {
            proxy.call::<_, _, ()>("Logout", &()).map_err(readable)
        })
    }

    /// Returns the folder where the files of the previous account are kept.
    pub fn use_current_account(&self) -> Result<String> {
        self.with_proxy(CONTROL_SUBMIT_AUTH_TIMEOUT, |proxy| {
            proxy.call("UseCurrentAccount", &()).map_err(readable)
        })
    }

    fn with_proxy<T>(
        &self,
        timeout: Duration,
        f: impl FnOnce(&Proxy<'_>) -> Result<T>,
    ) -> Result<T> {
        let connection = connect_control(timeout)?;
        let proxy = self.proxy(&connection)?;
        f(&proxy)
    }

    fn proxy<'a>(&self, connection: &'a Connection) -> Result<Proxy<'a>> {
        Proxy::new(
            connection,
            DBUS_NAME_CONTROL,
            DBUS_OBJECT_PATH_CONTROL,
            DBUS_INTERFACE_CONTROL,
        )
        .context("failed to create Control1 proxy")
    }
}

fn connect_control(timeout: Duration) -> Result<Connection> {
    ConnectionBuilder::session()
        .context("failed to open session D-Bus builder for Control1")?
        .method_timeout(timeout)
        .build()
        .context("failed to connect to session D-Bus for Control1")
}

fn status_call(proxy: &Proxy<'_>, method: &str) -> Result<(String, String)> {
    proxy
        .call(method, &())
        .with_context(|| format!("{method} failed"))
}

fn snapshot_from_status_calls(
    daemon: Result<(String, String)>,
    auth: Result<(String, String)>,
    integration: Result<(String, String)>,
) -> Result<ControlSnapshot> {
    let mut any_success = false;
    let mut first_err = None;
    let (daemon_state, daemon_message) = partial_status_field(
        "GetDaemonStatus",
        "daemon state unavailable",
        daemon,
        &mut any_success,
        &mut first_err,
    );
    let (auth_state, auth_message) = partial_status_field(
        "GetAuthState",
        "auth state unavailable",
        auth,
        &mut any_success,
        &mut first_err,
    );
    let (integration_state, integration_message) = partial_status_field(
        "GetIntegrationStatus",
        "integration state unavailable",
        integration,
        &mut any_success,
        &mut first_err,
    );
    if !any_success {
        return Err(first_err.expect("status calls without success must keep first error"));
    }
    Ok(ControlSnapshot {
        daemon_state,
        daemon_message,
        auth_state,
        auth_message,
        integration_state,
        integration_message,
    })
}

fn partial_status_field(
    method: &str,
    fallback_message: &str,
    result: Result<(String, String)>,
    any_success: &mut bool,
    first_err: &mut Option<anyhow::Error>,
) -> (String, String) {
    match result {
        Ok(value) => {
            *any_success = true;
            value
        }
        Err(err) => {
            eprintln!("[yadisk-ui] Control1 {method} failed: {err}");
            if first_err.is_none() {
                *first_err = Some(err);
            }
            ("unknown".to_string(), fallback_message.to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_status_snapshot_keeps_successful_fields() {
        let snapshot = snapshot_from_status_calls(
            Ok(("running".to_string(), "idle".to_string())),
            Err(anyhow::anyhow!("auth timeout")),
            Ok((
                "ok".to_string(),
                "all integration components are present".to_string(),
            )),
        )
        .unwrap();

        assert_eq!(snapshot.daemon_state, "running");
        assert_eq!(snapshot.auth_state, "unknown");
        assert_eq!(snapshot.auth_message, "auth state unavailable");
        assert_eq!(snapshot.integration_state, "ok");
    }

    #[test]
    fn status_snapshot_returns_error_when_every_call_fails() {
        let err = snapshot_from_status_calls(
            Err(anyhow::anyhow!("daemon timeout")),
            Err(anyhow::anyhow!("auth timeout")),
            Err(anyhow::anyhow!("integration timeout")),
        )
        .unwrap_err();

        assert!(err.to_string().contains("daemon timeout"));
    }
}
