# yadisk-gtk

Native GNOME client for Yandex Disk (Rust, REST API, Flatpak)

## License

This project is open source under the `MIT` license. See [`LICENSE`](LICENSE).

> [!WARNING]
> This is an unofficial client at an early stage. It has automated tests with a fake cloud disk, but
> little use with real accounts. Try it with a separate Yandex account or keep a copy of your files.

![Main window](docs/screenshots/sync.png)

## Overview

- **Folder** (`~/Yandex Disk`): a FUSE mount with everything that is in the cloud. Files are
  downloaded when they are opened, changes are uploaded in the background.
- **Offline files**: *Make Available Offline* in Files keeps a file or folder on the computer. Other opened files
  are removed from the cache when it grows over 2 GB, the longest unused first.
- **Files (Nautilus) extension**: state emblems and context menu actions.
- **Sidebar entry in Files** through libcloudproviders, if the distribution builds Files with it
  (Ubuntu does not).
- **Settings application** and a tray icon.

## Architecture

```
 yadisk-ui        Nautilus extension        yadisk-fuse
     │                    │                      │
     └────────── D-Bus ───┴──────────────────────┤ reads the index
                          │                      │
                      yadiskd ── SQLite index, queue, cache
                          │
                   Yandex Disk REST API
```

Only the daemon changes the index and talks to Yandex Disk.

### Crates

| Crate | Description |
|-------|-------------|
| `yadisk-core` | REST API client + OAuth flow (no GNOME specifics) |
| `yadiskd` | Daemon: D-Bus API, SQLite index, sync engine |
| `yadisk-fuse` | FUSE mount |
| `yadisk-integrations` | Shared names, translations and preferences |
| `yadisk-nautilus` | Nautilus extension (cdylib) |
| `yadisk-ui` | Settings application and command line |

## Requirements

- Rust 1.94+
- GTK 4 and libadwaita development files (for `yadisk-ui`)
- D-Bus development files, a running session bus and systemd
- `fuse3` for the mount

## Build & Run

```bash
# Build all crates
cargo build --workspace

# Run tests
cargo test --workspace

# Lint (no warnings allowed)
cargo clippy --workspace --all-targets -- -D warnings

# Format
cargo fmt --all

# Build deb, rpm and Arch Linux packages into target/packages (needs nfpm or Docker)
packaging/build-packages.sh

# Or install the daemon and the app for the current user, or update them
bash packaging/host/install-app.sh

# Run daemon with token
YADISK_TOKEN=<your_token> cargo run -p yadiskd

# Build with a shared OAuth application, so that users need not register their own
YADISK_OAUTH_CLIENT_ID=<client_id> packaging/build-packages.sh

# Run daemon via OAuth flow with your own application
# 1. Register app at https://oauth.yandex.ru/
# 2. Set env vars:
export YADISK_CLIENT_ID=<client_id>
export YADISK_CLIENT_SECRET=<client_secret>
cargo run -p yadiskd
# For systemd --user service mode, store the same values in:
#   ~/.config/yadisk-gtk/oauth.env
# with lines:
#   YADISK_CLIENT_ID="..."
#   YADISK_CLIENT_SECRET="..."
#   # optional if your OAuth app requires a fixed callback URL
#   YADISK_REDIRECT_URI="https://your-registered-callback"
# yadisk-ui can auto-import these keys from project .env on first Start Auth.
# yadiskd itself is non-interactive in service mode.
# OAuth browser/code UX is handled by yadisk-ui (Start Auth + Submit code).

# Logout (remove saved OAuth token and force new auth on next start)
cargo run -p yadiskd -- --logout
```

### `yadisk-ui` orchestration CLI (MVP)

```bash
# auth + daemon control
cargo run -p yadisk-ui -- --start-auth
cargo run -p yadisk-ui -- --start-daemon
cargo run -p yadisk-ui -- --restart-daemon
cargo run -p yadisk-ui -- --enable-autostart

# integrations
cargo run -p yadisk-ui -- --check-integrations
cargo run -p yadisk-ui -- --install-integrations-guided

# diagnostics/settings snapshots (JSON)
cargo run -p yadisk-ui -- --show-settings
cargo run -p yadisk-ui -- --diagnostics

# GTK/libadwaita shell (MVP)
cargo run -p yadisk-ui        # default: launches GTK window
cargo run -p yadisk-ui -- --gtk

# force CLI status mode
cargo run -p yadisk-ui -- --status

# open specific tab directly
cargo run -p yadisk-ui -- --tab-welcome
cargo run -p yadisk-ui -- --tab-sync
cargo run -p yadisk-ui -- --tab-integrations
cargo run -p yadisk-ui -- --tab-settings
cargo run -p yadisk-ui -- --tab-diagnostics
```

### GNOME status tray icon (indicator)

`yadiskd` now starts a status tray indicator (StatusNotifier/AppIndicator).
GNOME shows it only with an extension such as AppIndicator Support. The same status is on the Sync page of the app.

- states:
  - `normal` → everything synchronized
  - `syncing` → sync in progress
  - `error` → sync failed
- icons from `yadiskd/assets/status/` are built into the daemon

Optional env:

```bash
# disable tray icon
export YADISK_DISABLE_STATUS_TRAY=1

# override icon directory
export YADISK_STATUS_ICON_DIR=/path/to/status/icons
```

## Native Nautilus extension (Rust, GNOME 49 baseline)

Install host extension:

```bash
bash packaging/host/install-nautilus-extension.sh
nautilus -q
```

It goes to the folder that Files reports through `pkg-config`, usually a system one, so the script may
ask for the administrator password.

What it provides in Files (Nautilus):
- state emblems (`cloud_only` / `cached` / `syncing` / `error`)
- state-aware context menu:
  - `Download`
  - `Remove Offline Copy`
  - `Retry Sync`
- D-Bus actions via `me.spaceinbox.yadisk.Sync1` (`Download`, `Evict`, `Retry`)
- live status refresh from daemon signals

Optional smoke check:

```bash
bash packaging/host/nautilus-extension-smoke.sh
```

Requirements:
- GNOME Files 49 + `libnautilus-extension` development/runtime package on host
- running `yadiskd` daemon in user session

For custom/non-standard extension path, set:

```bash
export YADISK_NAUTILUS_EXT_DIR=/path/to/nautilus/extensions-4
```

## The mount

`install-app.sh` and the packages install it, and it starts and stops together with
`yadiskd.service`. To update only this part from source:

```bash
bash packaging/host/install-yadisk-fuse.sh   # also installs fuse3 if it is missing
systemctl --user restart yadiskd.service
```

- Reading a file downloads it and waits, other requests go on meanwhile.
- All changes are made by the daemon.
- Before mounting, the daemon empties the sync folder: downloaded copies stay in the cache. If
  there are files that are not uploaded yet, they are uploaded first.
- Owner, permissions and modification time are not saved. Links are not supported.
- Changes that could not be saved when the mount was stopped come back as `name (recovered …)`.

## Trying a build from source

```bash
sudo apt install -y libnautilus-extension-dev libgtk-4-dev libadwaita-1-dev libdbus-1-dev fuse3 pkg-config

bash packaging/host/install-app.sh                  # daemon, mount and application
bash packaging/host/install-nautilus-extension.sh   # extension for Files
nautilus -q

~/.local/bin/yadisk-ui                              # sign in and start the service
bash packaging/host/nautilus-extension-smoke.sh     # checks the extension and D-Bus
```

Then in Files: the menu of a file has *Make Available Offline*, *Remove Offline Copy* and *Retry Sync*, emblems
show the state, and a double click opens the real content.

## Settings

Put these into `~/.config/yadisk-gtk/oauth.env` and restart `yadiskd.service`:

- `YADISK_CACHE_MAX_BYTES`: size limit for opened files that are not kept offline.
- `YADISK_PLAIN_FOLDER=1`: use a plain folder instead of a mount. Files that are not downloaded are
  then empty placeholders, and nothing is removed from the cache. Flatpak always works this way.

A plain folder of an older version turns into a mount as soon as everything in it is uploaded.

## Packages

Every CI run builds packages, see the `packages` artifact of the
[CI workflow](https://github.com/makoni/yadisk-gtk/actions/workflows/ci.yml). They contain
everything: daemon, application, mount and the Files extension.

If you used `install-app.sh` before, run `bash packaging/host/uninstall-app.sh` first. Otherwise its
files in `~/.local/bin` and `~/.config/systemd/user` are used instead of the package.

Installing a newer package restarts the running services. To remove everything:

```bash
sudo apt remove yadisk-gtk      # or: sudo dnf remove, sudo pacman -R
```

This stops the services. Your settings in `~/.config/yadisk-gtk`, the index in
`~/.local/share/yadisk-gtk` and the cache in `~/.cache/yadisk-gtk` stay. Before you delete the cache,
make sure that everything is uploaded: with a mount it has the only copy of new changes.

### Releases

Packages built between releases have versions like `0.1.0+123.gabcdef12`. To release, set `version` in
the workspace `Cargo.toml`, merge it and push the tag `v<version>`: the CI publishes the packages.

### Flatpak

```bash
flatpak install flathub org.gnome.Sdk//51 org.freedesktop.Sdk.Extension.rust-stable//26.08
flatpak-builder --user --install --force-clean ~/.cache/yadisk-flatpak packaging/flatpak/me.spaceinbox.yadisk.Gtk.json
```

It contains the daemon and the application. The FUSE mount and the Files extension cannot be part of
a Flatpak. Do not run it together with an installed package. The build downloads the Rust
dependencies, so the manifest is not ready for Flathub yet.

### Shared OAuth application

The packages of the CI contain the client ID from the repository variable `YADISK_OAUTH_CLIENT_ID`.
Until it is set, every user has to register an application. To set it:

1. Create an application at <https://oauth.yandex.ru/client/new> with the redirect URI
   `https://oauth.yandex.ru/verification_code` and the Yandex Disk permissions to read and write
   everything and to read information about the Disk.
2. Run `gh variable set YADISK_OAUTH_CLIENT_ID --body <client_id>`.

Only the ID is needed. It is public, sign-in is protected by PKCE. Never add the client secret.

## Status

Open problems are tracked in [issues](https://github.com/makoni/yadisk-gtk/issues).
`TODO.md` is the original plan.
