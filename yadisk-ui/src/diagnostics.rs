use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use serde::Serialize;

use crate::control_client::ControlSnapshot;
use crate::service_control::ServiceStatus;
use crate::settings::SettingsSnapshot;
use yadisk_integrations::components::IntegrationStatus;

const SUPPORT_BUNDLE_PREFIX: &str = "yadisk-support";
const BUNDLE_WARNING: &str = "Attention: the journal contains names of your files and folders. Check them before you publish this file.";

#[derive(Debug, Serialize)]
pub struct DiagnosticsReport {
    pub service_state: Option<String>,
    pub dbus: Option<DbusSnapshot>,
    pub integrations: IntegrationSnapshot,
    pub settings: SettingsSnapshot,
}

#[derive(Debug, Serialize)]
pub struct DbusSnapshot {
    pub daemon_state: String,
    pub daemon_message: String,
    pub auth_state: String,
    pub auth_message: String,
    pub integration_state: String,
    pub integration_message: String,
}

#[derive(Debug, Serialize)]
pub struct IntegrationSnapshot {
    pub state: String,
    pub details: String,
    pub nautilus_extension_installed: bool,
    pub fuse_helper_installed: bool,
    pub emblems_installed: bool,
}

pub fn print_diagnostics_report(
    control: Option<&ControlSnapshot>,
    service: Option<&ServiceStatus>,
    integrations: &IntegrationStatus,
    settings: SettingsSnapshot,
) -> Result<()> {
    println!(
        "{}",
        diagnostics_report_json(control, service, integrations, settings)?
    );
    Ok(())
}

pub fn diagnostics_report_json(
    control: Option<&ControlSnapshot>,
    service: Option<&ServiceStatus>,
    integrations: &IntegrationStatus,
    settings: SettingsSnapshot,
) -> Result<String> {
    let report = DiagnosticsReport {
        service_state: service.map(|s| s.state.clone()),
        dbus: control.map(|snapshot| DbusSnapshot {
            daemon_state: snapshot.daemon_state.clone(),
            daemon_message: snapshot.daemon_message.clone(),
            auth_state: snapshot.auth_state.clone(),
            auth_message: snapshot.auth_message.clone(),
            integration_state: snapshot.integration_state.clone(),
            integration_message: snapshot.integration_message.clone(),
        }),
        integrations: IntegrationSnapshot {
            state: integrations.summary_state().to_string(),
            details: integrations.summary_message(),
            nautilus_extension_installed: integrations.nautilus_extension_installed,
            fuse_helper_installed: integrations.fuse_helper_installed,
            emblems_installed: integrations.emblems_installed,
        },
        settings,
    };
    Ok(serde_json::to_string_pretty(&report)?)
}

pub fn export_support_bundle(
    control: Option<&ControlSnapshot>,
    service: Option<&ServiceStatus>,
    integrations: &IntegrationStatus,
    settings: SettingsSnapshot,
    daemon_logs: &str,
) -> Result<PathBuf> {
    let timestamp = current_unix_timestamp();
    let path = support_bundle_export_path(dirs::download_dir(), dirs::home_dir(), timestamp);
    write_support_bundle(
        &path,
        support_bundle_text(
            control,
            service,
            integrations,
            settings,
            daemon_logs,
            timestamp,
        )?,
    )?;
    Ok(path)
}

fn support_bundle_text(
    control: Option<&ControlSnapshot>,
    service: Option<&ServiceStatus>,
    integrations: &IntegrationStatus,
    settings: SettingsSnapshot,
    daemon_logs: &str,
    generated_at_unix: u64,
) -> Result<String> {
    let diagnostics = diagnostics_report_json(control, service, integrations, settings)?;
    Ok(format!(
        "Yadisk GTK support bundle\ngenerated_at_unix={generated_at_unix}\n{BUNDLE_WARNING}\n\n=== diagnostics ===\n{diagnostics}\n\n=== yadiskd journal ===\n{}\n",
        redact_links(daemon_logs)
    ))
}

fn write_support_bundle(path: &Path, content: String) -> Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?
        .write_all(content.as_bytes())?;
    Ok(())
}

/// Keeps only the server of every link. Older versions of the daemon logged
/// signed links, which give access to the file without a password.
pub fn redact_links(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(scheme) = rest.find("://") {
        let host = scheme + 3;
        let is_end = |c: char| c.is_whitespace() || matches!(c, '"' | '\'' | ')' | '<' | '>');
        let end = rest[host..].find(is_end).map_or(rest.len(), |at| host + at);
        let path = rest[host..end].find(['/', '?', '#']);
        out.push_str(&rest[..path.map_or(end, |at| host + at)]);
        if path.is_some() {
            out.push_str("/…");
        }
        rest = &rest[end..];
    }
    out.push_str(rest);
    out
}

fn support_bundle_export_path(
    download_dir: Option<PathBuf>,
    home_dir: Option<PathBuf>,
    timestamp: u64,
) -> PathBuf {
    let base_dir = download_dir.or(home_dir).unwrap_or_else(std::env::temp_dir);
    base_dir.join(format!("{SUPPORT_BUNDLE_PREFIX}-{timestamp}.txt"))
}

fn current_unix_timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn support_bundle_contains_diagnostics_and_journal_sections() {
        let integrations = IntegrationStatus {
            nautilus_extension_installed: true,
            fuse_helper_installed: false,
            emblems_installed: true,
        };
        let settings = SettingsSnapshot {
            sync_root: "/tmp/Yandex Disk".to_string(),
            cache_root: "/tmp/cache".to_string(),
            remote_root: "disk:/".to_string(),
            cloud_poll_secs: 15,
            worker_loop_ms: 500,
            local_watcher_enabled: true,
            autostart: "enabled".to_string(),
        };
        let content = support_bundle_text(
            None,
            Some(&ServiceStatus {
                state: "active".to_string(),
            }),
            &integrations,
            settings,
            "2026-03-24T00:00:00+00:00 host yadiskd[1]: started",
            42,
        )
        .unwrap();

        assert!(content.contains("generated_at_unix=42"));
        assert!(content.contains("=== diagnostics ==="));
        assert!(content.contains("\"service_state\": \"active\""));
        assert!(content.contains("=== yadiskd journal ==="));
        assert!(content.contains("host yadiskd[1]: started"));
    }

    #[test]
    fn links_are_reduced_to_the_server() {
        assert_eq!(
            redact_links("a (https://up1.disk.yandex.net:443/upload/x?sign=1): b http://h c"),
            "a (https://up1.disk.yandex.net:443/…): b http://h c"
        );
    }

    #[test]
    fn support_bundle_is_readable_only_for_the_user() {
        use std::os::unix::fs::PermissionsExt;
        let path = std::env::temp_dir().join(format!("yadisk-bundle-{}", std::process::id()));
        write_support_bundle(&path, "x".to_string()).unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        assert!(write_support_bundle(&path, "y".to_string()).is_err());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn support_bundle_path_prefers_downloads_dir() {
        let path = support_bundle_export_path(
            Some(PathBuf::from("/tmp/downloads")),
            Some(PathBuf::from("/tmp/home")),
            123,
        );
        assert_eq!(path, PathBuf::from("/tmp/downloads/yadisk-support-123.txt"));
    }

    #[test]
    fn support_bundle_path_falls_back_to_home_dir() {
        let path = support_bundle_export_path(None, Some(PathBuf::from("/tmp/home")), 123);
        assert_eq!(path, PathBuf::from("/tmp/home/yadisk-support-123.txt"));
    }
}
