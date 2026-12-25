#!/usr/bin/env bash
# Removes what install-app.sh has installed for the current user. The files in
# the sync folder, the settings and the saved sign-in stay.
set -euo pipefail

bin_dir="${HOME:?}/.local/bin"
data_dir="${XDG_DATA_HOME:-${HOME:?}/.local/share}"
unit_dir="${XDG_CONFIG_HOME:-${HOME:?}/.config}/systemd/user"

# Fails if the services were never installed or there is no user session.
systemctl --user disable --now yadisk-fuse.service yadiskd.service 2>/dev/null || true

files=(
  "${bin_dir:?}/yadiskd"
  "${bin_dir:?}/yadisk-ui"
  "${bin_dir:?}/yadisk-fuse"
  "${unit_dir:?}/yadiskd.service"
  "${unit_dir:?}/yadisk-fuse.service"
  "${unit_dir:?}/yadiskd.service.wants/yadisk-fuse.service"
  "${unit_dir:?}/default.target.wants/yadiskd.service"
  "${data_dir:?}/dbus-1/services/me.spaceinbox.yadisk.Sync1.service"
  "${data_dir:?}/applications/me.spaceinbox.yadisk.Gtk.desktop"
  "${data_dir:?}/icons/hicolor/scalable/apps/me.spaceinbox.yadisk.Gtk.svg"
  "${data_dir:?}/icons/hicolor/symbolic/apps/me.spaceinbox.yadisk.Gtk-symbolic.svg"
)
for file in "${files[@]}"; do
  if [[ -f "${file}" || -L "${file}" ]]; then
    unlink "${file}"
  fi
done
systemctl --user daemon-reload 2>/dev/null || true

echo "[uninstall] done. Not removed: the sync folder, ~/.config/yadisk-gtk, ~/.cache/yadisk-gtk"
echo "[uninstall] the Files extension: remove libyadisk_nautilus.so from its extensions-4 folder"
