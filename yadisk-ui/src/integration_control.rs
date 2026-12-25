use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result};
use yadisk_integrations::components::{
    EMBLEM_DIR, FUSE_BIN_NAME, FUSE_UNIT_NAME, NAUTILUS_LIB_NAME, flatpak_note, is_flatpak,
    nautilus_extension_dir, nautilus_extension_dirs,
};
use yadisk_integrations::i18n::tr;

const REPOSITORY: &str = "https://github.com/makoni/yadisk-gtk";
const NAUTILUS_SCRIPT: &str = "packaging/host/install-nautilus-extension.sh";
const FUSE_SCRIPT: &str = "packaging/host/install-yadisk-fuse.sh";
const ICON_NAMES: [&str; 3] = [
    "check-round-outline-symbolic.svg",
    "cloud-outline-thin-symbolic.svg",
    "update-symbolic.svg",
];

pub fn guided_install_instructions() -> Vec<String> {
    if is_flatpak() {
        return vec![flatpak_note()];
    }
    let commands = guided_install_commands();
    vec![
        "Guided integration setup:".to_string(),
        format!("1) Install/update Nautilus extension: {}", commands[0]),
        format!("2) Install/update FUSE helper: {}", commands[1]),
        format!("3) Restart Files: {}", commands[2]),
        format!("4) Re-check status: {}", commands[3]),
    ]
}

/// The repository this app was built from, if it runs from there. The
/// integration components are built from source.
pub fn source_root() -> Option<PathBuf> {
    let is_source = |dir: &Path| dir.join(NAUTILUS_SCRIPT).is_file();
    if let Some(path) = std::env::var_os("YADISK_SOURCE_DIR") {
        return Some(PathBuf::from(path)).filter(|path| is_source(path));
    }
    let exe = std::env::current_exe().ok()?;
    exe.ancestors()
        .chain([Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/.."))])
        .find(|dir| is_source(dir))
        .map(|dir| dir.canonicalize().unwrap_or_else(|_| dir.to_path_buf()))
}

pub fn guided_install_commands() -> Vec<String> {
    let (prefix, root) = match source_root() {
        Some(root) => (String::new(), root),
        None => (
            format!("git clone {REPOSITORY} && "),
            PathBuf::from("yadisk-gtk"),
        ),
    };
    let script = |name: &str| format!("bash '{}'", root.join(name).display());
    vec![
        format!("{prefix}{}", script(NAUTILUS_SCRIPT)),
        script(FUSE_SCRIPT),
        "nautilus -q".to_string(),
        "yadisk-ui --check-integrations".to_string(),
    ]
}

pub fn run_auto_install() -> Result<()> {
    anyhow::ensure!(!is_flatpak(), flatpak_note());
    let root = source_root().with_context(|| {
        tr("The components are built from source, which was not found. Use Guided Install instead.")
    })?;
    run_script(root.join(NAUTILUS_SCRIPT))?;
    run_script(root.join(FUSE_SCRIPT))
}

pub fn ensure_auto_install_permissions() -> Result<()> {
    let ext_dir = nautilus_extension_dir();
    if is_dir_writable(&ext_dir) {
        return Ok(());
    }
    if command_exists("pkexec") || command_exists("sudo") {
        return Ok(());
    }
    anyhow::bail!(
        "not enough permissions for {} and no pkexec/sudo available",
        ext_dir.display()
    );
}

/// Removes what the install scripts have put there. Files of a package stay.
pub fn run_auto_uninstall() -> Result<()> {
    let mut packaged = Vec::new();
    for base in nautilus_extension_dirs() {
        let path = base.join(NAUTILUS_LIB_NAME);
        if path.is_file() && belongs_to_package(&path) {
            packaged.push(path);
        } else {
            remove_if_exists(path)?;
        }
    }
    if let Some(dir) = dirs::config_dir() {
        let unit = dir.join("systemd/user").join(FUSE_UNIT_NAME);
        // Otherwise the unit of the package would be stopped.
        if unit.is_file() {
            let _ = Command::new("systemctl")
                .args(["--user", "disable", "--now", FUSE_UNIT_NAME])
                .output();
        }
        remove_if_exists(unit)?;
    }
    if let Some(home) = dirs::home_dir() {
        remove_if_exists(home.join(".local/bin").join(FUSE_BIN_NAME))?;
    }
    if let Some(dir) = dirs::data_dir() {
        for icon in ICON_NAMES {
            remove_if_exists(dir.join(EMBLEM_DIR).join(icon))?;
        }
    }
    if let Some(path) = packaged.first() {
        anyhow::bail!(
            "{}\n{}",
            tr("This file belongs to an installed package. Remove the package instead:"),
            path.display()
        );
    }
    Ok(())
}

fn belongs_to_package(path: &Path) -> bool {
    [("dpkg", "-S"), ("rpm", "-qf"), ("pacman", "-Qo")]
        .iter()
        .any(|(program, option)| {
            Command::new(program)
                .arg(option)
                .arg(path)
                .output()
                .is_ok_and(|output| output.status.success())
        })
}

fn run_script(path: PathBuf) -> Result<()> {
    let output = Command::new("bash")
        .arg(&path)
        .stdin(std::process::Stdio::null())
        .output()
        .with_context(|| format!("failed to run {}", path.display()))?;
    let text = [output.stdout, output.stderr]
        .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
        .concat();
    eprint!("{text}");
    if output.status.success() {
        return Ok(());
    }
    anyhow::bail!(
        "{} ({})\n\n{}",
        path.display(),
        output.status,
        last_lines(&text, 12)
    );
}

fn last_lines(text: &str, count: usize) -> String {
    let lines: Vec<_> = text
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    lines[lines.len().saturating_sub(count)..].join("\n")
}

fn remove_if_exists(path: PathBuf) -> Result<()> {
    if path.is_file() {
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
                if !remove_with_privileges(&path)? {
                    return Err(err)
                        .with_context(|| format!("failed to remove {}", path.display()));
                }
            }
            Err(err) => {
                return Err(err).with_context(|| format!("failed to remove {}", path.display()));
            }
        }
    }
    Ok(())
}

fn remove_with_privileges(path: &Path) -> Result<bool> {
    if command_exists("pkexec")
        && (std::env::var_os("DISPLAY").is_some() || std::env::var_os("WAYLAND_DISPLAY").is_some())
    {
        let status = Command::new("pkexec")
            .arg("rm")
            .arg("-f")
            .arg(path)
            .status()
            .with_context(|| format!("failed to run pkexec rm for {}", path.display()))?;
        if status.success() {
            return Ok(true);
        }
    }
    if command_exists("sudo")
        && let Ok(status) = Command::new("sudo")
            .arg("-n")
            .arg("rm")
            .arg("-f")
            .arg(path)
            .status()
        && status.success()
    {
        return Ok(true);
    }
    Ok(false)
}

fn command_exists(name: &str) -> bool {
    std::env::var_os("PATH")
        .is_some_and(|paths| std::env::split_paths(&paths).any(|path| path.join(name).is_file()))
}

fn is_dir_writable(path: &Path) -> bool {
    if path.exists() && path.is_dir() {
        return can_create_probe_file(path);
    }
    path.parent().is_some_and(can_create_probe_file)
}

fn can_create_probe_file(dir: &Path) -> bool {
    let probe = dir.join(format!(".yadisk-write-check-{}", std::process::id()));
    match std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&probe)
    {
        Ok(_) => {
            let _ = std::fs::remove_file(probe);
            true
        }
        Err(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_script_tells_the_reason() {
        let script = std::env::temp_dir().join(format!("yadisk-script-{}", std::process::id()));
        std::fs::write(&script, "echo start; echo no compiler >&2; exit 3").unwrap();
        let err = run_script(script.clone()).unwrap_err().to_string();
        assert!(err.contains("no compiler"), "{err}");
        std::fs::remove_file(script).unwrap();
        assert_eq!(last_lines("a\n\nb\nc\n", 2), "b\nc");
    }

    #[test]
    fn source_is_found_from_a_build_in_the_repository() {
        let root = source_root().unwrap();
        assert!(root.join(FUSE_SCRIPT).is_file());
        let commands = guided_install_commands();
        assert!(commands[0].contains(&root.join(NAUTILUS_SCRIPT).display().to_string()));
    }
}
