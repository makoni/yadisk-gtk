use std::path::{Path, PathBuf};

use anyhow::Context;
use ksni::TrayMethods;
use tokio::sync::mpsc;
use yadisk_integrations::components::{find_program, is_flatpak};
use yadisk_integrations::i18n::{product_name, sync_with_saved_language, tr};
use yadisk_integrations::ids::{APP_ID_GTK, DBUS_NAME_SYNC};

use crate::daemon::resolve_sync_root_from_env;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TraySyncState {
    Normal,
    Syncing,
    Error,
}

impl TraySyncState {
    fn icon_name(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Syncing => "syncing",
            Self::Error => "error",
        }
    }
}

/// Shows the tray icon and keeps it up to date until the sender is dropped.
pub async fn run_status_tray(
    quit_tx: mpsc::UnboundedSender<()>,
    mut states: mpsc::UnboundedReceiver<TraySyncState>,
) -> anyhow::Result<()> {
    if read_bool_env("YADISK_DISABLE_STATUS_TRAY", false) {
        return Ok(());
    }

    let icon_dir = status_icon_dir().context("failed to prepare tray icons")?;
    let icon_theme_path = icon_dir.to_string_lossy().to_string();

    let tray = YadiskTray {
        state: TraySyncState::Normal,
        icon_theme_path,
        quit_tx,
    };
    // The desktop may start its tray later than the daemon, or restart it.
    let handle = tray
        .assume_sni_available(true)
        .disable_dbus_name(is_flatpak())
        .spawn()
        .await?;
    while let Some(state) = states.recv().await {
        handle.update(|tray| tray.state = state).await;
    }
    Ok(())
}

fn status_icon_dir() -> anyhow::Result<PathBuf> {
    if let Ok(path) = std::env::var("YADISK_STATUS_ICON_DIR")
        && !path.trim().is_empty()
    {
        return Ok(PathBuf::from(path));
    }

    if let Ok(exe) = std::env::current_exe()
        && let Some(exe_dir) = exe.parent()
    {
        let candidate = exe_dir.join("../share/yadiskd/icons/status");
        if candidate.is_dir() {
            return Ok(candidate);
        }
    }
    let dir = dirs::cache_dir()
        .unwrap_or_else(std::env::temp_dir)
        .join("yadisk-gtk/tray-icons");
    write_status_icons(&dir)?;
    Ok(dir)
}

/// The tray needs files, so the built-in icons are unpacked.
fn write_status_icons(dir: &Path) -> anyhow::Result<()> {
    std::fs::create_dir_all(dir)?;
    for (state, icon) in [
        (
            TraySyncState::Normal,
            include_str!("../assets/status/normal.svg"),
        ),
        (
            TraySyncState::Syncing,
            include_str!("../assets/status/syncing.svg"),
        ),
        (
            TraySyncState::Error,
            include_str!("../assets/status/error.svg"),
        ),
    ] {
        std::fs::write(dir.join(format!("{}.svg", state.icon_name())), icon)?;
    }
    Ok(())
}

fn read_bool_env(name: &str, default: bool) -> bool {
    std::env::var(name)
        .ok()
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(default)
}

struct YadiskTray {
    state: TraySyncState,
    icon_theme_path: String,
    quit_tx: mpsc::UnboundedSender<()>,
}

impl ksni::Tray for YadiskTray {
    fn id(&self) -> String {
        DBUS_NAME_SYNC.to_string()
    }

    fn title(&self) -> String {
        sync_with_saved_language();
        product_name().to_string()
    }

    fn icon_name(&self) -> String {
        self.state.icon_name().to_string()
    }

    fn icon_theme_path(&self) -> String {
        self.icon_theme_path.clone()
    }

    fn menu(&self) -> Vec<ksni::menu::MenuItem<Self>> {
        use ksni::menu::StandardItem;
        sync_with_saved_language();
        vec![
            StandardItem {
                label: tr("Open Yandex Disk"),
                activate: Box::new(|_tray: &mut Self| {
                    std::thread::spawn(launch_ui_from_tray);
                }),
                ..Default::default()
            }
            .into(),
            StandardItem {
                label: tr("Open Yandex Disk Folder"),
                activate: Box::new(|_tray: &mut Self| {
                    open_sync_root_from_tray();
                }),
                ..Default::default()
            }
            .into(),
            StandardItem {
                label: tr("Quit"),
                activate: Box::new(|tray: &mut Self| {
                    let _ = tray.quit_tx.send(());
                }),
                ..Default::default()
            }
            .into(),
        ]
    }
}

/// Without this a finished process stays in the process table.
fn reap(mut child: std::process::Child) {
    std::thread::spawn(move || child.wait());
}

/// systemd ends all processes of the service when it restarts, so programs for
/// the user get a scope of their own.
fn outside_of_service(program: &Path) -> std::process::Command {
    let is_service = std::env::var_os("INVOCATION_ID").is_some();
    if is_service && find_program("systemd-run").is_some() {
        let mut command = std::process::Command::new("systemd-run");
        command
            .args(["--user", "--scope", "--quiet", "--collect", "--"])
            .arg(program);
        return command;
    }
    std::process::Command::new(program)
}

fn launch_ui_from_tray() {
    if activate_running_ui_from_tray() {
        return;
    }

    let mut last_error: Option<String> = None;
    for candidate in ui_launch_candidates() {
        // Keeps an absolute path as it is.
        if find_program(&candidate.to_string_lossy()).is_none() {
            last_error = Some(format!("launch target not found: {}", candidate.display()));
            continue;
        }
        match outside_of_service(&candidate).spawn() {
            Ok(child) => return reap(child),
            Err(err) => {
                eprintln!(
                    "[yadiskd] warning: failed to launch UI from tray via {}: {err}",
                    candidate.display()
                );
                return;
            }
        }
    }

    if let Some(err) = last_error {
        eprintln!("[yadiskd] warning: failed to launch UI from tray: {err}");
    }
}

fn activate_running_ui_from_tray() -> bool {
    match std::process::Command::new("gapplication")
        .arg("launch")
        .arg(APP_ID_GTK)
        .status()
    {
        Ok(status) if status.success() => true,
        Ok(status) => {
            eprintln!(
                "[yadiskd] warning: gapplication launch {} exited with status {status}",
                APP_ID_GTK
            );
            false
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
        Err(err) => {
            eprintln!(
                "[yadiskd] warning: failed to activate UI via gapplication for {}: {err}",
                APP_ID_GTK
            );
            false
        }
    }
}

fn ui_launch_candidates() -> Vec<PathBuf> {
    let mut candidates = Vec::new();
    let mut push_candidate = |candidate: PathBuf| {
        if !candidate.as_os_str().is_empty()
            && !candidates.iter().any(|existing| existing == &candidate)
        {
            candidates.push(candidate);
        }
    };

    if let Ok(path) = std::env::var("YADISK_UI_BIN")
        && !path.trim().is_empty()
    {
        push_candidate(PathBuf::from(path));
    }
    if let Ok(exe) = std::env::current_exe()
        && let Some(exe_dir) = exe.parent()
    {
        push_candidate(exe_dir.join("yadisk-ui"));
    }
    push_candidate(PathBuf::from("yadisk-ui"));
    candidates
}

fn open_sync_root_from_tray() {
    let path = match resolve_sync_root_from_env() {
        Ok(path) => path,
        Err(err) => {
            eprintln!("[yadiskd] warning: failed to resolve sync root for tray: {err}");
            return;
        }
    };
    if !path.exists() {
        eprintln!(
            "[yadiskd] warning: tray sync root does not exist: {}",
            path.display()
        );
        return;
    }
    match outside_of_service(Path::new("xdg-open")).arg(&path).spawn() {
        Ok(child) => reap(child),
        Err(err) => eprintln!(
            "[yadiskd] warning: failed to open sync root from tray ({}): {err}",
            path.display()
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_state_to_icon_name() {
        assert_eq!(TraySyncState::Normal.icon_name(), "normal");
        assert_eq!(TraySyncState::Syncing.icon_name(), "syncing");
        assert_eq!(TraySyncState::Error.icon_name(), "error");
    }

    #[test]
    fn built_in_icons_are_unpacked() {
        let dir = tempfile::tempdir().unwrap();
        write_status_icons(dir.path()).unwrap();
        for name in ["normal", "syncing", "error"] {
            let icon = std::fs::read_to_string(dir.path().join(format!("{name}.svg"))).unwrap();
            assert!(icon.contains("<svg"));
        }
    }

    #[test]
    fn ui_launch_candidates_include_path_fallback() {
        assert!(
            ui_launch_candidates()
                .iter()
                .any(|candidate| candidate == &PathBuf::from("yadisk-ui"))
        );
    }
}
