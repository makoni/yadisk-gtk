use yadisk_integrations::i18n;
use yadisk_integrations::ids::{
    DBUS_INTERFACE_CONTROL, DBUS_NAME_CONTROL, DBUS_OBJECT_PATH_CONTROL,
};
use yadiskd::daemon::{DaemonConfig, DaemonRuntime};
use yadiskd::storage::TokenStorage;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CliMode {
    Run,
    Logout,
    Help,
}

fn parse_cli_mode<I>(args: I) -> anyhow::Result<CliMode>
where
    I: IntoIterator<Item = String>,
{
    let mut mode = CliMode::Run;
    for arg in args.into_iter().skip(1) {
        match arg.as_str() {
            "--logout" => mode = CliMode::Logout,
            "--help" | "-h" => mode = CliMode::Help,
            other => anyhow::bail!("unknown argument: {other}"),
        }
    }
    Ok(mode)
}

async fn logout_running_daemon() -> anyhow::Result<bool> {
    let Ok(connection) = zbus::Connection::session().await else {
        return Ok(false);
    };
    let bus = zbus::fdo::DBusProxy::new(&connection).await?;
    if !bus.name_has_owner(DBUS_NAME_CONTROL.try_into()?).await? {
        return Ok(false);
    }
    connection
        .call_method(
            Some(DBUS_NAME_CONTROL),
            DBUS_OBJECT_PATH_CONTROL,
            Some(DBUS_INTERFACE_CONTROL),
            "Logout",
            &(),
        )
        .await?;
    Ok(true)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Only for development. An installed daemon would read `~/.env`, which may
    // belong to anything.
    #[cfg(debug_assertions)]
    dotenvy::from_path(std::path::Path::new(".env")).ok();
    // systemd reads this file as well, but nobody does it in Flatpak.
    if let Some(dir) = dirs::config_dir() {
        dotenvy::from_path(dir.join("yadisk-gtk/oauth.env")).ok();
    }
    match parse_cli_mode(std::env::args())? {
        CliMode::Logout => {
            // A running daemon must stop using the token as well.
            if !logout_running_daemon().await? {
                TokenStorage::new().await?.delete_token()?;
            }
            eprintln!("[yadiskd] saved token removed");
            return Ok(());
        }
        CliMode::Help => {
            println!("Usage: yadiskd [--logout]");
            println!("  --logout   Remove saved OAuth token and exit");
            return Ok(());
        }
        CliMode::Run => {}
    }
    i18n::init();
    let config = DaemonConfig::from_env()?;
    let daemon = DaemonRuntime::bootstrap(config).await?;
    daemon.run().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_cli_mode_defaults_to_run() {
        let mode = parse_cli_mode(vec!["yadiskd".to_string()]).unwrap();
        assert_eq!(mode, CliMode::Run);
    }

    #[test]
    fn parse_cli_mode_supports_logout() {
        let mode = parse_cli_mode(vec!["yadiskd".to_string(), "--logout".to_string()]).unwrap();
        assert_eq!(mode, CliMode::Logout);
    }

    #[test]
    fn parse_cli_mode_supports_help() {
        let mode = parse_cli_mode(vec!["yadiskd".to_string(), "--help".to_string()]).unwrap();
        assert_eq!(mode, CliMode::Help);
    }
}
