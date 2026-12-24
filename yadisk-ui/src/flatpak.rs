//! Runs the daemon inside Flatpak, where neither systemd nor its units can be
//! reached.

use std::collections::HashMap;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use yadisk_integrations::i18n::tr;
use yadisk_integrations::ids::{
    DBUS_INTERFACE_CONTROL, DBUS_NAME_CONTROL, DBUS_OBJECT_PATH_CONTROL,
};
use zbus::blocking::{Connection, Proxy, fdo::DBusProxy};
use zbus::zvariant::{OwnedValue, Value};

use crate::service_control::ServiceAction;

const STOP_TIMEOUT: Duration = Duration::from_secs(15);
const PORTAL_NAME: &str = "org.freedesktop.portal.Desktop";
const PORTAL_PATH: &str = "/org/freedesktop/portal/desktop";

pub fn is_daemon_running() -> Result<bool> {
    is_running(&Connection::session()?)
}

fn is_running(connection: &Connection) -> Result<bool> {
    Ok(DBusProxy::new(connection)?.name_has_owner(DBUS_NAME_CONTROL.try_into()?)?)
}

pub fn run_action(action: ServiceAction) -> Result<()> {
    match action {
        ServiceAction::Start => start(),
        ServiceAction::Stop => stop(),
        ServiceAction::Restart => stop().and_then(|()| start()),
        ServiceAction::EnableAutostart => set_autostart(true),
        ServiceAction::DisableAutostart => set_autostart(false),
    }
}

fn start() -> Result<()> {
    if is_daemon_running()? {
        return Ok(());
    }
    // A sandbox of its own, so that closing the window does not stop it.
    let mut child = Command::new("flatpak-spawn")
        .arg("yadiskd")
        .stdin(Stdio::null())
        .spawn()
        .context("failed to run flatpak-spawn")?;
    std::thread::spawn(move || child.wait());
    Ok(())
}

fn stop() -> Result<()> {
    let connection = Connection::session()?;
    if !is_running(&connection)? {
        return Ok(());
    }
    Proxy::new(
        &connection,
        DBUS_NAME_CONTROL,
        DBUS_OBJECT_PATH_CONTROL,
        DBUS_INTERFACE_CONTROL,
    )?
    .call::<_, _, ()>("Quit", &())
    .context("Quit failed")?;
    let deadline = Instant::now() + STOP_TIMEOUT;
    while is_running(&connection)? {
        anyhow::ensure!(Instant::now() < deadline, "the sync service did not stop");
        std::thread::sleep(Duration::from_millis(100));
    }
    Ok(())
}

/// The portal does not tell the current state, so the answer is remembered.
fn autostart_marker() -> Result<PathBuf> {
    Ok(dirs::config_dir()
        .context("failed to resolve user config directory")?
        .join("yadisk-gtk/autostart"))
}

pub fn autostart_state() -> &'static str {
    match autostart_marker() {
        Ok(marker) if marker.is_file() => "enabled",
        _ => "disabled",
    }
}

fn set_autostart(enabled: bool) -> Result<()> {
    let connection = Connection::session()?;
    let token = format!("yadisk{}", std::process::id());
    let sender = connection
        .unique_name()
        .context("no name on the session bus")?
        .trim_start_matches(':')
        .replace('.', "_");
    // Subscribe first: the answer may arrive before the call returns.
    let request = Proxy::new(
        &connection,
        PORTAL_NAME,
        format!("{PORTAL_PATH}/request/{sender}/{token}"),
        "org.freedesktop.portal.Request",
    )?;
    let mut responses = request.receive_signal("Response")?;
    let options = HashMap::from([
        ("handle_token", Value::from(token.as_str())),
        (
            "reason",
            Value::from(tr("Keep the folder synchronized with Yandex Disk")),
        ),
        ("autostart", Value::from(enabled)),
        ("commandline", Value::from(vec!["yadiskd"])),
    ]);
    Proxy::new(
        &connection,
        PORTAL_NAME,
        PORTAL_PATH,
        "org.freedesktop.portal.Background",
    )?
    .call_method("RequestBackground", &("", options))
    .context("RequestBackground failed")?;
    let response = responses.next().context("the portal did not answer")?;
    let (code, results): (u32, HashMap<String, OwnedValue>) = response.body().deserialize()?;
    let granted = results
        .get("autostart")
        .is_some_and(|value| bool::try_from(value).unwrap_or(false));
    anyhow::ensure!(
        code == 0 && granted == enabled,
        tr("The desktop did not allow to change autostart")
    );
    let marker = autostart_marker()?;
    if enabled {
        if let Some(dir) = marker.parent() {
            std::fs::create_dir_all(dir)?;
        }
        std::fs::write(marker, "")?;
    } else if marker.exists() {
        std::fs::remove_file(marker)?;
    }
    Ok(())
}
