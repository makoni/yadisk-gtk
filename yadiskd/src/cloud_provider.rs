//! Shows the sync folder and its state in the sidebar of Files through the
//! D-Bus interfaces of libcloudproviders.

use std::path::Path;

use yadisk_integrations::i18n::tr;
use yadisk_integrations::ids::{APP_ID_GTK, DBUS_OBJECT_PATH_CLOUD_PROVIDERS};
use yadisk_integrations::preferences::product_name_for_language;
use zbus::{Connection, interface};

use crate::sync::engine::AuthStatus;
use crate::tray::TraySyncState;

const ACCOUNT_OBJECT: &str = "account";

/// Values of `CloudProvidersAccountStatus`. An account with an unknown status
/// is not shown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
enum Status {
    Unknown = 0,
    Idle = 1,
    Syncing = 2,
    Error = 3,
}

struct Provider {
    name: String,
}

#[interface(name = "org.freedesktop.CloudProviders.Provider")]
impl Provider {
    #[zbus(property)]
    fn name(&self) -> &str {
        &self.name
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Account {
    name: String,
    path: String,
    status: Status,
    details: String,
}

#[interface(name = "org.freedesktop.CloudProviders.Account")]
impl Account {
    #[zbus(property)]
    fn name(&self) -> &str {
        &self.name
    }

    #[zbus(property)]
    fn path(&self) -> &str {
        &self.path
    }

    #[zbus(property)]
    fn icon(&self) -> &str {
        APP_ID_GTK
    }

    #[zbus(property)]
    fn status(&self) -> i32 {
        self.status as i32
    }

    #[zbus(property)]
    fn status_details(&self) -> &str {
        &self.details
    }
}

impl Account {
    fn new(sync_root: &Path, language: &str, auth: AuthStatus, sync: TraySyncState) -> Self {
        let (status, details) = match (auth, sync) {
            (AuthStatus::SignedOut, _) => (Status::Unknown, tr("Not signed in")),
            (AuthStatus::SignedIn, TraySyncState::Normal) => (Status::Idle, tr("Up to date")),
            (AuthStatus::SignedIn, TraySyncState::Syncing) => {
                (Status::Syncing, tr("Synchronizing"))
            }
            _ => (Status::Error, tr("Synchronization needs attention")),
        };
        Self {
            name: product_name_for_language(language).to_string(),
            path: sync_root.to_string_lossy().into_owned(),
            status,
            details,
        }
    }
}

/// The exported account. Nothing is sent while it stays the same.
pub struct CloudProvider {
    connection: Connection,
    shown: Option<Account>,
}

impl CloudProvider {
    pub fn new(connection: Connection) -> Self {
        Self {
            connection,
            shown: None,
        }
    }

    pub async fn update(
        &mut self,
        sync_root: &Path,
        language: &str,
        auth: AuthStatus,
        sync: TraySyncState,
    ) -> zbus::Result<()> {
        let account = Account::new(sync_root, language, auth, sync);
        if self.shown.as_ref() == Some(&account) {
            return Ok(());
        }
        let server = self.connection.object_server();
        let account_path = format!("{DBUS_OBJECT_PATH_CLOUD_PROVIDERS}/{ACCOUNT_OBJECT}");
        if self.shown.is_none() {
            let provider = Provider {
                name: account.name.clone(),
            };
            server
                .at(DBUS_OBJECT_PATH_CLOUD_PROVIDERS, zbus::fdo::ObjectManager)
                .await?;
            server
                .at(DBUS_OBJECT_PATH_CLOUD_PROVIDERS, provider)
                .await?;
            server.at(account_path, account.clone()).await?;
        } else {
            let exported = server.interface::<_, Account>(account_path).await?;
            let mut current = exported.get_mut().await;
            *current = account.clone();
            let emitter = exported.signal_emitter();
            current.name_changed(emitter).await?;
            current.status_details_changed(emitter).await?;
            current.status_changed(emitter).await?;
        }
        self.shown = Some(account);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_status_follows_sign_in_and_synchronization() {
        let status = |auth, sync| Account::new(Path::new("/d"), "en", auth, sync).status;
        use TraySyncState::{Error, Normal, Syncing};
        assert_eq!(status(AuthStatus::SignedIn, Normal), Status::Idle);
        assert_eq!(status(AuthStatus::SignedIn, Syncing), Status::Syncing);
        assert_eq!(status(AuthStatus::SignedIn, Error), Status::Error);
        assert_eq!(status(AuthStatus::Rejected, Normal), Status::Error);
        assert_eq!(status(AuthStatus::OtherAccount, Normal), Status::Error);
        assert_eq!(status(AuthStatus::SignedOut, Error), Status::Unknown);
    }
}
