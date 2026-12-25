use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use anyhow::{Context, Result};
use yadisk_integrations::components::{FUSE_UNIT_NAME, find_program, is_flatpak};
use yadisk_integrations::i18n::tr;

use crate::integration_control::source_root;

const USER_SERVICE_NAME: &str = "yadiskd.service";
const SERVICE_TEMPLATE: &str = include_str!("../../packaging/systemd/yadiskd.service");
const DAEMON_BIN_NAME: &str = "yadiskd";
const DAEMON_BIN_ENV: &str = "YADISK_DAEMON_BIN";
const APP_CONFIG_DIR: &str = "yadisk-gtk";
const OAUTH_ENV_FILENAME: &str = "oauth.env";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceAction {
    Start,
    Stop,
    Restart,
    EnableAutostart,
    DisableAutostart,
}

impl ServiceAction {
    fn as_systemctl_action(self) -> &'static str {
        match self {
            ServiceAction::Start => "start",
            ServiceAction::Stop => "stop",
            ServiceAction::Restart => "restart",
            ServiceAction::EnableAutostart => "enable",
            ServiceAction::DisableAutostart => "disable",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceStatus {
    pub state: String,
}

impl ServiceStatus {
    pub fn normalized(&self) -> &str {
        self.state.as_str()
    }
}

pub fn query_daemon_service_status() -> Result<ServiceStatus> {
    if is_flatpak() {
        let running = crate::flatpak::is_daemon_running()?;
        return Ok(ServiceStatus {
            state: if running { "active" } else { "inactive" }.to_string(),
        });
    }
    let output = Command::new("systemctl")
        .args(["--user", "is-active", USER_SERVICE_NAME])
        .output()
        .context("failed to run systemctl --user is-active")?;
    let state = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if state.is_empty() {
        return Ok(ServiceStatus {
            state: "unknown".to_string(),
        });
    }
    Ok(ServiceStatus { state })
}

pub fn run_service_action(action: ServiceAction) -> Result<()> {
    if is_flatpak() {
        return crate::flatpak::run_action(action);
    }
    if matches!(
        action,
        ServiceAction::Start | ServiceAction::Restart | ServiceAction::EnableAutostart
    ) {
        ensure_user_service()?;
    }
    run_systemctl(&[action.as_systemctl_action(), USER_SERVICE_NAME])?;
    if matches!(action, ServiceAction::Start | ServiceAction::Restart) {
        // Units written by older versions do not start the mount. Without the
        // unit this fails, which the status shows as a missing component.
        let _ = run_systemctl(&["start", FUSE_UNIT_NAME]);
    }
    Ok(())
}

pub fn recent_daemon_journal(limit: usize) -> Result<String> {
    anyhow::ensure!(
        !is_flatpak(),
        "the journal cannot be read from the Flatpak sandbox"
    );
    let limit = limit.max(1).to_string();
    let output = Command::new("journalctl")
        .args([
            "--user",
            "-u",
            USER_SERVICE_NAME,
            "-n",
            &limit,
            "--no-pager",
            "-o",
            "short-iso",
        ])
        .output()
        .context("failed to run journalctl for yadiskd.service")?;
    if !output.status.success() {
        anyhow::bail!(
            "journalctl --user -u {} failed: {}",
            USER_SERVICE_NAME,
            command_output(&output)
        );
    }
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if stdout.is_empty() {
        return Ok("No yadiskd.service journal entries found.".to_string());
    }
    Ok(stdout)
}

pub fn configure_oauth_credentials(client_id: &str, client_secret: &str) -> Result<()> {
    // The redirect address is only set by hand, so do not lose it.
    let redirect_uri = read_oauth_from_env_file(&oauth_env_path()?)
        .ok()
        .flatten()
        .and_then(|(_, _, redirect_uri)| redirect_uri);
    configure_oauth_credentials_with_redirect(client_id, client_secret, redirect_uri.as_deref())
}

pub fn configure_oauth_credentials_with_redirect(
    client_id: &str,
    client_secret: &str,
    redirect_uri: Option<&str>,
) -> Result<()> {
    let client_id = client_id.trim();
    let client_secret = client_secret.trim();
    if client_id.is_empty() || client_secret.is_empty() {
        anyhow::bail!("OAuth client_id and client_secret must not be empty");
    }
    let redirect_uri = redirect_uri
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let env_file = oauth_env_path()?;
    let config_dir = env_file
        .parent()
        .ok_or_else(|| anyhow::anyhow!("failed to resolve oauth env parent directory"))?
        .to_path_buf();
    std::fs::create_dir_all(&config_dir)
        .with_context(|| format!("failed to create {}", config_dir.display()))?;
    let mut payload = format!(
        "YADISK_CLIENT_ID={}\nYADISK_CLIENT_SECRET={}\n",
        quote_env_value(client_id),
        quote_env_value(client_secret)
    );
    if let Some(redirect_uri) = redirect_uri {
        payload.push_str(&format!(
            "YADISK_REDIRECT_URI={}\n",
            quote_env_value(redirect_uri)
        ));
    }
    write_private_file(&env_file, &payload)
        .with_context(|| format!("failed to write {}", env_file.display()))?;
    run_service_action(ServiceAction::Restart)
}

/// Replaces a file without other users being able to read it at any moment.
fn write_private_file(path: &Path, content: &str) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let temp = path.with_extension(format!("{}.tmp", std::process::id()));
    let _ = std::fs::remove_file(&temp);
    let result = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temp)
        .and_then(|mut file| {
            file.write_all(content.as_bytes())?;
            file.sync_all()
        })
        .and_then(|()| std::fs::rename(&temp, path));
    if result.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    result
}

pub fn oauth_credentials_configured() -> bool {
    let Ok(path) = oauth_env_path() else {
        return false;
    };
    let Ok(content) = std::fs::read_to_string(path) else {
        return false;
    };
    content.contains("YADISK_CLIENT_ID=") && content.contains("YADISK_CLIENT_SECRET=")
}

pub fn auto_import_oauth_credentials() -> Result<bool> {
    if oauth_credentials_configured() {
        return Ok(false);
    }
    if let Some((client_id, client_secret, redirect_uri)) = oauth_from_process_env() {
        configure_oauth_credentials_with_redirect(
            &client_id,
            &client_secret,
            redirect_uri.as_deref(),
        )?;
        return Ok(true);
    }
    for candidate in dotenv_candidate_paths() {
        if let Some((client_id, client_secret, redirect_uri)) =
            read_oauth_from_env_file(&candidate)?
        {
            configure_oauth_credentials_with_redirect(
                &client_id,
                &client_secret,
                redirect_uri.as_deref(),
            )?;
            return Ok(true);
        }
    }
    Ok(false)
}

/// Creates the service unit if there is none. An existing one is never changed:
/// it belongs to a package, to the install script or to the user.
fn ensure_user_service() -> Result<()> {
    let known = Command::new("systemctl")
        .args(["--user", "show", "--property=LoadState", USER_SERVICE_NAME])
        .output()
        .context("failed to run systemctl --user show")?;
    // Without systemd nobody knows whether there is a unit, and a new one would
    // take precedence over that of the package.
    anyhow::ensure!(
        known.status.success(),
        "systemd is not available for this user: {}",
        command_output(&known)
    );
    if String::from_utf8_lossy(&known.stdout).trim() != "LoadState=not-found" {
        return Ok(());
    }
    let unit_path = dirs::config_dir()
        .context("failed to resolve user config directory")?
        .join("systemd/user")
        .join(USER_SERVICE_NAME);
    if !unit_path.exists() {
        let unit = rewrite_exec_start(SERVICE_TEMPLATE, &find_daemon_binary()?);
        if let Some(dir) = unit_path.parent() {
            std::fs::create_dir_all(dir)
                .with_context(|| format!("failed to create {}", dir.display()))?;
        }
        std::fs::write(&unit_path, unit)
            .with_context(|| format!("failed to write {}", unit_path.display()))?;
    }
    run_systemctl(&["daemon-reload"])
}

fn find_daemon_binary() -> Result<PathBuf> {
    if let Some(path) = std::env::var_os(DAEMON_BIN_ENV) {
        let path = PathBuf::from(path);
        anyhow::ensure!(path.is_file(), "{DAEMON_BIN_ENV} points to a missing file");
        return Ok(path);
    }
    let sibling = std::env::current_exe()
        .ok()
        .map(|exe| exe.with_file_name(DAEMON_BIN_NAME))
        .filter(|path| path.is_file());
    find_program(DAEMON_BIN_NAME).or(sibling).with_context(|| {
        tr("yadiskd is not installed. Install the package or run packaging/host/install-app.sh.")
    })
}

fn run_systemctl(args: &[&str]) -> Result<()> {
    let command = format!("systemctl --user {}", args.join(" "));
    let output = Command::new("systemctl")
        .arg("--user")
        .args(args)
        .output()
        .with_context(|| format!("failed to run {command}"))?;
    if !output.status.success() {
        anyhow::bail!("{command} failed: {}", command_output(&output));
    }
    Ok(())
}

fn rewrite_exec_start(template: &str, binary: &Path) -> String {
    let binary = binary
        .to_string_lossy()
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        // systemd does not expand variables in the program path, so `$` stays.
        .replace('%', "%%");
    template
        .lines()
        .map(|line| {
            if line.starts_with("ExecStart=") {
                format!("ExecStart=\"{binary}\"\n")
            } else {
                format!("{line}\n")
            }
        })
        .collect()
}

fn oauth_env_path() -> Result<PathBuf> {
    let base = dirs::config_dir()
        .ok_or_else(|| anyhow::anyhow!("failed to resolve user config directory"))?;
    Ok(base.join(APP_CONFIG_DIR).join(OAUTH_ENV_FILENAME))
}

fn oauth_from_process_env() -> Option<(String, String, Option<String>)> {
    let client_id = std::env::var("YADISK_CLIENT_ID").ok()?;
    let client_secret = std::env::var("YADISK_CLIENT_SECRET").ok()?;
    let client_id = client_id.trim().to_string();
    let client_secret = client_secret.trim().to_string();
    if client_id.is_empty() || client_secret.is_empty() {
        return None;
    }
    let redirect_uri = std::env::var("YADISK_REDIRECT_URI")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    Some((client_id, client_secret, redirect_uri))
}

fn dotenv_candidate_paths() -> Vec<PathBuf> {
    let mut paths = Vec::new();
    // An application started from the desktop runs in the home folder, whose
    // `.env` may belong to anything.
    if let Ok(cwd) = std::env::current_dir()
        && Some(&cwd) != dirs::home_dir().as_ref()
    {
        paths.push(cwd.join(".env"));
    }
    if let Some(source_env) = source_root().map(|root| root.join(".env"))
        && !paths.contains(&source_env)
    {
        paths.push(source_env);
    }
    paths
}

fn read_oauth_from_env_file(path: &Path) -> Result<Option<(String, String, Option<String>)>> {
    if !path.is_file() {
        return Ok(None);
    }
    let content = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read {}", path.display()))?;
    let mut client_id = None::<String>;
    let mut client_secret = None::<String>;
    let mut redirect_uri = None::<String>;
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let trimmed = trimmed.strip_prefix("export ").unwrap_or(trimmed);
        let Some((key, value)) = trimmed.split_once('=') else {
            continue;
        };
        let key = key.trim();
        let value = parse_env_value(value.trim());
        if value.is_empty() {
            continue;
        }
        match key {
            "YADISK_CLIENT_ID" => client_id = Some(value),
            "YADISK_CLIENT_SECRET" => client_secret = Some(value),
            "YADISK_REDIRECT_URI" => redirect_uri = Some(value),
            _ => {}
        }
    }
    match (client_id, client_secret) {
        (Some(client_id), Some(client_secret)) => {
            Ok(Some((client_id, client_secret, redirect_uri)))
        }
        _ => Ok(None),
    }
}

fn parse_env_value(raw: &str) -> String {
    if raw.len() >= 2 && raw.starts_with('"') && raw.ends_with('"') {
        let inner = &raw[1..raw.len() - 1];
        let mut result = String::with_capacity(inner.len());
        let mut chars = inner.chars();
        while let Some(ch) = chars.next() {
            if ch == '\\' {
                match chars.next() {
                    Some('\\') => result.push('\\'),
                    Some('"') => result.push('"'),
                    Some(other) => {
                        result.push('\\');
                        result.push(other);
                    }
                    None => result.push('\\'),
                }
            } else {
                result.push(ch);
            }
        }
        return result;
    }
    if raw.len() >= 2 && raw.starts_with('\'') && raw.ends_with('\'') {
        return raw[1..raw.len() - 1].to_string();
    }
    raw.split('#').next().unwrap_or_default().trim().to_string()
}

fn quote_env_value(value: &str) -> String {
    format!(
        "\"{}\"",
        value
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace(['\n', '\r'], "")
    )
}

fn command_output(output: &Output) -> String {
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    match (stdout.is_empty(), stderr.is_empty()) {
        (true, true) => format!("exit status {}", output.status),
        (false, true) => stdout,
        (true, false) => stderr,
        (false, false) => format!("{stderr}; {stdout}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn action_to_systemctl_name_matches_expected_values() {
        assert_eq!(ServiceAction::Start.as_systemctl_action(), "start");
        assert_eq!(ServiceAction::Stop.as_systemctl_action(), "stop");
        assert_eq!(ServiceAction::Restart.as_systemctl_action(), "restart");
        assert_eq!(
            ServiceAction::EnableAutostart.as_systemctl_action(),
            "enable"
        );
        assert_eq!(
            ServiceAction::DisableAutostart.as_systemctl_action(),
            "disable"
        );
    }

    #[test]
    fn unit_starts_the_given_binary() {
        let unit = rewrite_exec_start(SERVICE_TEMPLATE, Path::new("/opt/my $apps/100%/yadiskd"));
        assert!(unit.contains("\nExecStart=\"/opt/my $apps/100%%/yadiskd\"\n"));
        assert_eq!(unit.matches("ExecStart=").count(), 1);
        assert_eq!(unit.lines().count(), SERVICE_TEMPLATE.lines().count());
    }

    #[test]
    fn quote_env_value_escapes_special_chars() {
        let value = quote_env_value("ab\"c\\d");
        assert_eq!(value, "\"ab\\\"c\\\\d\"");
    }

    #[test]
    fn parse_env_value_handles_quotes_and_comments() {
        assert_eq!(parse_env_value("\"abc\""), "abc");
        assert_eq!(parse_env_value("'xyz'"), "xyz");
        assert_eq!(parse_env_value("abc # comment"), "abc");
    }

    #[test]
    fn parse_env_value_round_trips_with_quote_env_value() {
        let original = r#"ab"c\d"#;
        let quoted = quote_env_value(original);
        let parsed = parse_env_value(&quoted);
        assert_eq!(
            parsed, original,
            "round-trip through quote/parse must preserve value"
        );
    }

    #[test]
    fn reads_oauth_credentials_from_env_file() {
        let path = std::env::temp_dir().join(format!("yadisk-ui-oauth-{}.env", std::process::id()));
        std::fs::write(
            &path,
            "FOO=bar\nYADISK_CLIENT_ID=\"client-id\"\nYADISK_CLIENT_SECRET='secret'\n",
        )
        .unwrap();
        let creds = read_oauth_from_env_file(&path).unwrap();
        assert_eq!(
            creds,
            Some(("client-id".to_string(), "secret".to_string(), None))
        );
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn private_file_replaces_a_readable_one() {
        use std::os::unix::fs::PermissionsExt;
        let path = std::env::temp_dir().join(format!("yadisk-ui-private-{}", std::process::id()));
        std::fs::write(&path, "old").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        write_private_file(&path, "new").unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "new");
        std::fs::remove_file(path).unwrap();
    }
}
