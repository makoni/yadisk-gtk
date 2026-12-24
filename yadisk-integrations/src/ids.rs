pub const APP_ID_BASE: &str = "me.spaceinbox.yadisk";
pub const APP_ID_GTK: &str = "me.spaceinbox.yadisk.Gtk";

pub const DBUS_NAME_SYNC: &str = "me.spaceinbox.yadisk.Sync1";
pub const DBUS_INTERFACE_SYNC: &str = "me.spaceinbox.yadisk.Sync1";
pub const DBUS_OBJECT_PATH_SYNC: &str = "/me/spaceinbox/yadisk/Sync1";
pub const DBUS_NAME_CONTROL: &str = DBUS_NAME_SYNC;
pub const DBUS_INTERFACE_CONTROL: &str = "me.spaceinbox.yadisk.Control1";
pub const DBUS_OBJECT_PATH_CONTROL: &str = "/me/spaceinbox/yadisk/Control1";
/// A name of its own: Files must not start the daemon through D-Bus activation.
pub const DBUS_NAME_CLOUD_PROVIDERS: &str = "me.spaceinbox.yadisk.CloudProviders";
pub const DBUS_OBJECT_PATH_CLOUD_PROVIDERS: &str = "/me/spaceinbox/yadisk/CloudProviders";

pub const DBUS_ERROR_NOT_FOUND: &str = "me.spaceinbox.yadisk.Sync1.Error.NotFound";
pub const DBUS_ERROR_BUSY: &str = "me.spaceinbox.yadisk.Sync1.Error.Busy";
pub const DBUS_ERROR_INVALID_PATH: &str = "me.spaceinbox.yadisk.Sync1.Error.InvalidPath";
pub const DBUS_ERROR_FAILED: &str = "me.spaceinbox.yadisk.Sync1.Error.Failed";

pub const KEYRING_SERVICE: &str = APP_ID_BASE;
/// Name of the FUSE mount in the system mount table.
pub const FUSE_MOUNT_NAME: &str = "yadisk-fuse";
/// Folder inside the cache for content written through the mount.
pub const FUSE_STAGING_DIR: &str = "mount-staging";
