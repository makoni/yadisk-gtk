//! Finds the installed parts of the Files integration.

use std::path::{Path, PathBuf};
use std::process::Command;

use crate::i18n::tr;

pub const NAUTILUS_LIB_NAME: &str = "libyadisk_nautilus.so";
pub const FUSE_BIN_NAME: &str = "yadisk-fuse";
pub const FUSE_UNIT_NAME: &str = "yadisk-fuse.service";
pub const EMBLEM_DIR: &str = "icons/hicolor/scalable/emblems";
const EMBLEM_NAME: &str = "cloud-outline-thin-symbolic.svg";

/// Whether this process runs in a Flatpak sandbox.
pub fn is_flatpak() -> bool {
    Path::new("/.flatpak-info").exists()
}

pub fn flatpak_note() -> String {
    tr(
        "The Flatpak version cannot install components into Files. Use the deb, rpm or Arch Linux package for them.",
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntegrationStatus {
    pub nautilus_extension_installed: bool,
    pub fuse_helper_installed: bool,
    pub emblems_installed: bool,
}

impl IntegrationStatus {
    pub fn detect() -> Self {
        Self {
            nautilus_extension_installed: nautilus_extension_dir()
                .join(NAUTILUS_LIB_NAME)
                .is_file(),
            fuse_helper_installed: user_unit_dirs()
                .iter()
                .map(|dir| dir.join(FUSE_UNIT_NAME))
                // Only the first unit counts for systemd, even if its program is
                // gone.
                .find(|unit| unit.is_file())
                .is_some_and(|unit| unit_starts_existing_program(&unit)),
            emblems_installed: data_dirs()
                .iter()
                .any(|dir| dir.join(EMBLEM_DIR).join(EMBLEM_NAME).is_file()),
        }
    }

    pub fn missing(&self) -> Vec<&'static str> {
        [
            (self.nautilus_extension_installed, "nautilus_extension"),
            (self.fuse_helper_installed, "fuse_helper"),
            (self.emblems_installed, "emblems"),
        ]
        .into_iter()
        .filter(|(installed, _)| !installed)
        .map(|(_, name)| name)
        .collect()
    }

    pub fn summary_state(&self) -> &'static str {
        if self.missing().is_empty() {
            "ok"
        } else {
            "needs_setup"
        }
    }

    pub fn summary_message(&self) -> String {
        if is_flatpak() {
            return flatpak_note();
        }
        let missing: Vec<_> = self
            .missing()
            .into_iter()
            .map(|name| match name {
                "nautilus_extension" => tr("Nautilus extension"),
                "fuse_helper" => tr("FUSE helper"),
                _ => tr("Emblems"),
            })
            .collect();
        if missing.is_empty() {
            return tr("All integration components are present");
        }
        format!("{}: {}", tr("Missing components"), missing.join(", "))
    }
}

/// The folder Files loads extensions from.
pub fn nautilus_extension_dir() -> PathBuf {
    if let Some(path) = std::env::var_os("YADISK_NAUTILUS_EXT_DIR") {
        return PathBuf::from(path);
    }
    pkg_config_extension_dir()
        .or_else(|| {
            // Without development packages `pkg-config` knows nothing.
            system_extension_dirs().into_iter().find(|dir| dir.is_dir())
        })
        .unwrap_or_else(home_extension_dir)
}

/// All folders the extension may have been installed to.
pub fn nautilus_extension_dirs() -> Vec<PathBuf> {
    let mut dirs = system_extension_dirs();
    dirs.push(nautilus_extension_dir());
    dirs.push(home_extension_dir());
    dirs.sort();
    dirs.dedup();
    dirs
}

fn system_extension_dirs() -> Vec<PathBuf> {
    let multiarch = format!("/usr/lib/{}-linux-gnu", std::env::consts::ARCH);
    [multiarch.as_str(), "/usr/lib64", "/usr/lib"]
        .iter()
        .map(|lib| Path::new(lib).join("nautilus/extensions-4"))
        .collect()
}

fn home_extension_dir() -> PathBuf {
    dirs::home_dir()
        .unwrap_or_default()
        .join(".local/lib/nautilus/extensions-4")
}

fn pkg_config_extension_dir() -> Option<PathBuf> {
    let output = Command::new("pkg-config")
        .args(["--variable=extensiondir", "libnautilus-extension-4"])
        .output()
        .ok()
        .filter(|output| output.status.success())?;
    let value = String::from_utf8_lossy(&output.stdout).trim().to_string();
    (!value.is_empty()).then(|| PathBuf::from(value))
}

/// Looks in `~/.local/bin`, which services often lack in `PATH`, and in `PATH`.
pub fn find_program(name: &str) -> Option<PathBuf> {
    let local = dirs::home_dir().map(|home| home.join(".local/bin"));
    let path = std::env::var_os("PATH").unwrap_or_default();
    local
        .into_iter()
        .chain(std::env::split_paths(&path))
        .map(|dir| dir.join(name))
        .find(|candidate| candidate.is_file())
}

/// Older versions leave units for programs that have been removed since.
fn unit_starts_existing_program(unit: &Path) -> bool {
    let Ok(content) = std::fs::read_to_string(unit) else {
        return false;
    };
    let Some(command) = content
        .lines()
        .find_map(|line| line.trim().strip_prefix("ExecStart="))
    else {
        return false;
    };
    let program = match command.trim().strip_prefix('"') {
        Some(quoted) => quoted.split('"').next(),
        None => command.split_whitespace().next(),
    };
    let home = dirs::home_dir().unwrap_or_default();
    program.is_some_and(|program| {
        Path::new(
            &program
                .replace("%h", &home.to_string_lossy())
                .replace("%%", "%"),
        )
        .is_file()
    })
}

pub fn user_unit_dirs() -> Vec<PathBuf> {
    [dirs::config_dir(), dirs::data_dir()]
        .into_iter()
        .flatten()
        .chain(["/etc", "/usr/local/lib", "/usr/lib"].map(PathBuf::from))
        .map(|dir| dir.join("systemd/user"))
        .collect()
}

fn data_dirs() -> Vec<PathBuf> {
    let system = std::env::var_os("XDG_DATA_DIRS")
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "/usr/local/share:/usr/share".into());
    dirs::data_dir()
        .into_iter()
        .chain(std::env::split_paths(&system))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_lists_exactly_the_missing_components() {
        let mut status = IntegrationStatus {
            nautilus_extension_installed: false,
            fuse_helper_installed: true,
            emblems_installed: false,
        };
        assert_eq!(status.missing(), ["nautilus_extension", "emblems"]);
        assert_eq!(status.summary_state(), "needs_setup");
        let message = status.summary_message();
        assert!(message.contains(&tr("Nautilus extension")) && message.contains(&tr("Emblems")));
        status.nautilus_extension_installed = true;
        status.emblems_installed = true;
        assert_eq!(status.summary_state(), "ok");
    }

    #[test]
    fn unit_of_a_removed_program_does_not_count() {
        let unit = std::env::temp_dir().join(format!("yadisk-unit-{}", std::process::id()));
        for (command, expected) in [
            ("/bin/sh", true),
            ("\"/bin/sh\" -c true", true),
            ("%h/no-such-program", false),
        ] {
            std::fs::write(&unit, format!("[Service]\nExecStart={command}\n")).unwrap();
            assert_eq!(unit_starts_existing_program(&unit), expected, "{command}");
        }
        std::fs::remove_file(unit).unwrap();
    }

    #[test]
    fn finds_programs_in_path() {
        assert!(find_program("sh").is_some());
        assert_eq!(find_program("yadisk-no-such-program"), None);
    }
}
