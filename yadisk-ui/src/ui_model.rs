use crate::control_client::{ControlClient, ControlSnapshot};
use crate::service_control::{ServiceStatus, query_daemon_service_status};
use crate::settings::{SettingsSnapshot, read_settings_snapshot};
use yadisk_integrations::components::IntegrationStatus;
use yadisk_integrations::i18n::tr;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UiStatus {
    Unknown,
    Ready,
    NeedsSetup,
    Error,
}

#[derive(Debug, Clone)]
pub struct UiModel {
    pub auth_status: UiStatus,
    pub daemon_status: UiStatus,
    pub integration_status: UiStatus,
    pub auth_summary: String,
    pub daemon_summary: String,
    pub integration_summary: String,
    pub control: Option<ControlSnapshot>,
    pub service: Option<ServiceStatus>,
    pub integrations: IntegrationStatus,
    pub settings: SettingsSnapshot,
}

impl UiModel {
    pub fn collect() -> Self {
        let control = ControlClient::connect()
            .ok()
            .and_then(|dbus| dbus.get_statuses().ok());
        let service = query_daemon_service_status().ok();
        let integrations = IntegrationStatus::detect();
        let settings = read_settings_snapshot();

        // Without the daemon this is unknown. Reading the token here could ask for
        // the password of the keyring with every refresh.
        let (auth_status, auth_summary) = control.as_ref().map_or_else(
            || {
                (
                    UiStatus::Unknown,
                    tr("Start the sync service to see the account."),
                )
            },
            |snapshot| {
                (
                    map_auth_control_status(snapshot.auth_state.as_str()),
                    format_control_summary(
                        snapshot.auth_state.as_str(),
                        localize_auth_message(snapshot.auth_message.as_str()),
                    ),
                )
            },
        );
        let daemon_status = control
            .as_ref()
            .map(|snapshot| map_daemon_control_status(snapshot.daemon_state.as_str()))
            .or_else(|| service.as_ref().map(map_service_status))
            .unwrap_or(UiStatus::Unknown);
        let integration_status = map_integration_status(&integrations);

        let daemon_summary = if let Some(snapshot) = &control {
            format_control_summary(
                snapshot.daemon_state.as_str(),
                localize_daemon_message(snapshot.daemon_message.as_str()),
            )
        } else if let Some(service) = &service {
            format_control_summary(service.state.as_str(), tr("User service state"))
        } else {
            format_control_summary("unknown", tr("Service status is unavailable"))
        };
        let integration_summary = integrations.summary_message();

        Self {
            auth_status,
            daemon_status,
            integration_status,
            auth_summary,
            daemon_summary,
            integration_summary,
            control,
            service,
            integrations,
            settings,
        }
    }
}

fn map_auth_control_status(status: &str) -> UiStatus {
    match status {
        "authorized" => UiStatus::Ready,
        "unauthorized" | "pending" | "cancelled" | "needs_setup" => UiStatus::NeedsSetup,
        "error" => UiStatus::Error,
        _ => UiStatus::Unknown,
    }
}

fn map_daemon_control_status(status: &str) -> UiStatus {
    match status {
        "running" | "busy" => UiStatus::Ready,
        "offline" | "error" | "failed" => UiStatus::Error,
        "starting" | "stopping" | "pending" | "inactive" | "stopped" | "needs_setup" => {
            UiStatus::NeedsSetup
        }
        _ => UiStatus::Unknown,
    }
}

fn map_service_status(service_status: &ServiceStatus) -> UiStatus {
    match service_status.normalized() {
        "active" => UiStatus::Ready,
        "activating" | "reloading" | "inactive" | "deactivating" => UiStatus::NeedsSetup,
        "failed" => UiStatus::Error,
        _ => UiStatus::Unknown,
    }
}

fn map_integration_status(integration_status: &IntegrationStatus) -> UiStatus {
    match integration_status.summary_state() {
        "ok" => UiStatus::Ready,
        "needs_setup" => UiStatus::NeedsSetup,
        _ => UiStatus::Unknown,
    }
}

fn format_control_summary(state: &str, message: String) -> String {
    format!("{}: {}", localize_state_label(state), message)
}

fn localize_state_label(state: &str) -> String {
    match state {
        "authorized" => tr("Authorized"),
        "unauthorized" => tr("Unauthorized"),
        "pending" => tr("Pending"),
        "cancelled" => tr("Cancelled"),
        "running" => tr("Running"),
        "busy" => tr("Busy"),
        "offline" => tr("Offline"),
        "starting" => tr("Starting"),
        "stopping" => tr("Stopping"),
        "inactive" => tr("Inactive"),
        "stopped" => tr("Stopped"),
        "needs_setup" => tr("Needs setup"),
        "active" => tr("Active"),
        "activating" => tr("Activating"),
        "reloading" => tr("Reloading"),
        "deactivating" => tr("Deactivating"),
        "failed" => tr("Failed"),
        "error" => tr("Error"),
        "unknown" => tr("Unknown"),
        other => other.to_string(),
    }
}

fn localize_auth_message(message: &str) -> String {
    match message {
        "saved token found" => tr("Saved token found"),
        "token is missing" => tr("Token is missing"),
        "token saved" => tr("Token saved"),
        "waiting for verification code" => tr("Waiting for the verification code"),
        "token rejected" => tr("Yandex rejected the saved token. Sign in again."),
        "token storage unavailable" => tr("Could not read the saved token. Unlock the keyring."),
        "another account" => {
            tr("The files here belong to another account. Synchronization is paused.")
        }
        "token removed" => tr("Token removed"),
        "auth request cancelled" => tr("Authorization request cancelled"),
        other => other.to_string(),
    }
}

fn localize_daemon_message(message: &str) -> String {
    match message {
        "idle" => tr("Idle"),
        "queued or active operations" => tr("Queued or active operations"),
        "cloud space low" => tr("Cloud space is running low"),
        "network unavailable" => tr("Network unavailable"),
        "sync root unavailable" => tr("Sync root unavailable"),
        "another account" => tr("Paused: another account is signed in"),
        "folder is not mounted" => tr(
            "The folder is not mounted. Check that the FUSE helper is installed, then press Restart.",
        ),
        "folder is not watched" => tr(
            "Changes in the folder are noticed with a delay: the system limit for watched folders is reached, or some folders cannot be read.",
        ),
        "folder is incomplete" => {
            tr("Some files cannot be stored in the folder. The service log tells which.")
        }
        "sync engine reported an error" => tr("Sync engine reported an error"),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_auth_control_status_values() {
        assert_eq!(map_auth_control_status("authorized"), UiStatus::Ready);
        assert_eq!(map_auth_control_status("pending"), UiStatus::NeedsSetup);
        assert_eq!(map_auth_control_status("cancelled"), UiStatus::NeedsSetup);
        assert_eq!(map_auth_control_status("error"), UiStatus::Error);
        assert_eq!(map_auth_control_status("anything-else"), UiStatus::Unknown);
    }

    #[test]
    fn maps_daemon_control_status_values() {
        assert_eq!(map_daemon_control_status("running"), UiStatus::Ready);
        assert_eq!(map_daemon_control_status("busy"), UiStatus::Ready);
        assert_eq!(map_daemon_control_status("offline"), UiStatus::Error);
        assert_eq!(map_daemon_control_status("inactive"), UiStatus::NeedsSetup);
        assert_eq!(map_daemon_control_status("failed"), UiStatus::Error);
        assert_eq!(
            map_daemon_control_status("anything-else"),
            UiStatus::Unknown
        );
    }

    #[test]
    fn maps_service_status_values() {
        assert_eq!(
            map_service_status(&ServiceStatus {
                state: "active".to_string()
            }),
            UiStatus::Ready
        );
        assert_eq!(
            map_service_status(&ServiceStatus {
                state: "failed".to_string()
            }),
            UiStatus::Error
        );
    }

    #[test]
    fn maps_integration_status_values() {
        assert_eq!(
            map_integration_status(&IntegrationStatus {
                nautilus_extension_installed: true,
                fuse_helper_installed: true,
                emblems_installed: true,
            }),
            UiStatus::Ready
        );
        assert_eq!(
            map_integration_status(&IntegrationStatus {
                nautilus_extension_installed: false,
                fuse_helper_installed: true,
                emblems_installed: true,
            }),
            UiStatus::NeedsSetup
        );
    }
}
