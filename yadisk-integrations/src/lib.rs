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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AccountHealth {
    Online,
    Offline,
    Error,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudProviderAccount {
    pub id: String,
    pub display_name: String,
    pub sync_root: String,
    pub health: AccountHealth,
}

impl CloudProviderAccount {
    pub fn sidebar_label(&self) -> String {
        format!("{} ({})", self.display_name, self.sync_root)
    }

    pub fn apply_health_from_state(&mut self, state: &str) {
        self.health = match state {
            "online" => AccountHealth::Online,
            "offline" => AccountHealth::Offline,
            _ => AccountHealth::Error,
        };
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
    fn cloud_provider_account_syncs_health() {
        let mut account = CloudProviderAccount {
            id: "acc-1".into(),
            display_name: "Yandex Disk".into(),
            sync_root: "/home/user/YandexDisk".into(),
            health: AccountHealth::Offline,
        };
        account.apply_health_from_state("online");
        assert_eq!(account.health, AccountHealth::Online);
        account.apply_health_from_state("broken");
        assert_eq!(account.health, AccountHealth::Error);
    }

    #[test]
    fn ids_are_consistent() {
        assert_eq!(ids::DBUS_NAME_SYNC, ids::DBUS_INTERFACE_SYNC);
        assert_eq!(ids::KEYRING_SERVICE, ids::APP_ID_BASE);
    }
}
