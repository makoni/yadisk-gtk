pub mod components;
pub mod i18n;
pub mod ids;
pub mod preferences;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncUiState {
    CloudOnly,
    Cached,
    Syncing,
    Error,
}

pub fn adwaita_symbolic_icon(state: SyncUiState) -> &'static str {
    match state {
        SyncUiState::CloudOnly => "cloud-outline-thin-symbolic",
        SyncUiState::Cached => "check-round-outline-symbolic",
        SyncUiState::Syncing => "update-symbolic",
        SyncUiState::Error => "dialog-error-symbolic",
    }
}

pub struct NautilusExtensionMvp;

impl NautilusExtensionMvp {
    pub fn emblems_for_state(state: SyncUiState) -> Vec<&'static str> {
        vec![adwaita_symbolic_icon(state)]
    }

    pub fn context_actions() -> Vec<&'static str> {
        vec!["Download", "Pin", "Evict"]
    }

    pub fn state_badge_label(state: SyncUiState) -> &'static str {
        match state {
            SyncUiState::CloudOnly => "Only in cloud",
            SyncUiState::Cached => "Available offline",
            SyncUiState::Syncing => "Syncing",
            SyncUiState::Error => "Sync error",
        }
    }

    pub fn primary_action_for_state(state: SyncUiState) -> Option<&'static str> {
        match state {
            SyncUiState::CloudOnly => Some("Save Offline"),
            SyncUiState::Cached => Some("Remove Offline Copy"),
            SyncUiState::Syncing => None,
            SyncUiState::Error => Some("Save Offline"),
        }
    }

    pub fn context_actions_for_state(state: SyncUiState) -> Vec<&'static str> {
        match state {
            SyncUiState::CloudOnly => vec!["Save Offline", "Download", "Pin"],
            SyncUiState::Cached => vec!["Remove Offline Copy", "Evict"],
            SyncUiState::Syncing => vec![],
            SyncUiState::Error => vec!["Save Offline"],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids;

    #[test]
    fn uses_default_adwaita_icons() {
        assert_eq!(
            adwaita_symbolic_icon(SyncUiState::CloudOnly),
            "cloud-outline-thin-symbolic"
        );
        assert_eq!(
            adwaita_symbolic_icon(SyncUiState::Cached),
            "check-round-outline-symbolic"
        );
        assert_eq!(
            adwaita_symbolic_icon(SyncUiState::Syncing),
            "update-symbolic"
        );
        assert_eq!(
            adwaita_symbolic_icon(SyncUiState::Error),
            "dialog-error-symbolic"
        );
    }

    #[test]
    fn context_actions_cover_mvp_commands() {
        assert_eq!(
            NautilusExtensionMvp::context_actions(),
            vec!["Download", "Pin", "Evict"]
        );
        assert_eq!(
            NautilusExtensionMvp::context_actions_for_state(SyncUiState::CloudOnly),
            vec!["Save Offline", "Download", "Pin"]
        );
        assert_eq!(
            NautilusExtensionMvp::context_actions_for_state(SyncUiState::Cached),
            vec!["Remove Offline Copy", "Evict"]
        );
        assert_eq!(
            NautilusExtensionMvp::primary_action_for_state(SyncUiState::CloudOnly),
            Some("Save Offline")
        );
        assert_eq!(
            NautilusExtensionMvp::state_badge_label(SyncUiState::Cached),
            "Available offline"
        );
    }

    #[test]
    fn ids_are_consistent() {
        assert_eq!(ids::DBUS_NAME_SYNC, ids::DBUS_INTERFACE_SYNC);
        assert_eq!(ids::KEYRING_SERVICE, ids::APP_ID_BASE);
    }
}
