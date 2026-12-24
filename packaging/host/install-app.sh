#!/usr/bin/env bash
# Builds the daemon, the mount and the app and installs them for the current user.
# Run it again to update. An existing service unit is kept.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${repo_root}"

bin_dir="${HOME}/.local/bin"
data_dir="${XDG_DATA_HOME:-$HOME/.local/share}"
unit_dir="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"

packaging/host/install-yadisk-fuse.sh

echo "[install] building yadiskd and yadisk-ui"
cargo build --release --locked -p yadiskd -p yadisk-ui
target_dir="${CARGO_TARGET_DIR:-target}"

for name in yadiskd yadisk-ui; do
  install -D -m 0755 "${target_dir}/release/${name}" "${bin_dir}/${name}"
done
install -D -m 0644 packaging/dbus/me.spaceinbox.yadisk.Sync1.service \
  "${data_dir}/dbus-1/services/me.spaceinbox.yadisk.Sync1.service"
install -D -m 0644 packaging/share/applications/me.spaceinbox.yadisk.Gtk.desktop \
  "${data_dir}/applications/me.spaceinbox.yadisk.Gtk.desktop"
for icon in scalable/apps/me.spaceinbox.yadisk.Gtk.svg symbolic/apps/me.spaceinbox.yadisk.Gtk-symbolic.svg; do
  install -D -m 0644 "packaging/icons/hicolor/${icon}" "${data_dir}/icons/hicolor/${icon}"
done

unit="${unit_dir}/yadiskd.service"
if [[ ! -e "${unit}" ]]; then
  install -D -m 0644 packaging/systemd/yadiskd.service "${unit}"
elif ! cmp -s packaging/systemd/yadiskd.service "${unit}"; then
  echo "[install] kept the existing unit, compare it with packaging/systemd/yadiskd.service: ${unit}"
fi

if systemctl --user daemon-reload; then
  # Switches a running daemon to the new version.
  systemctl --user try-restart yadiskd.service
fi

echo "[install] installed to ${bin_dir}. Start: ${bin_dir}/yadisk-ui"
