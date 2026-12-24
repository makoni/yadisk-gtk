#!/bin/sh
# Installs the package from /packages in a clean container and checks it.
# Usage: docker run --rm -v "$PWD:/src:ro" <image> sh /src/packaging/test-package.sh
set -eu

packages=/src/target/packages
if command -v apt-get >/dev/null; then
  apt-get update -qq
  DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends "${packages}"/*.deb >/tmp/log || { cat /tmp/log; exit 1; }
elif command -v dnf >/dev/null; then
  dnf install -y -q --setopt=install_weak_deps=False "${packages}"/*.rpm
else
  pacman -Syu --noconfirm >/tmp/log 2>&1 || { cat /tmp/log; exit 1; }
  pacman -U --noconfirm "${packages}"/*.pkg.tar.zst
fi

for name in yadiskd yadisk-ui yadisk-fuse; do
  if ldd "/usr/bin/${name}" | grep "not found"; then
    exit 1
  fi
done
# Finds the extension, the unit and the emblems where the desktop looks for them.
yadisk-ui --check-integrations | tee /tmp/status
grep -q "^Integrations: state=ok" /tmp/status
test -f /usr/share/icons/hicolor/scalable/apps/me.spaceinbox.yadisk.Gtk.svg
grep -q "^ExecStart=/usr/bin/yadiskd$" /usr/lib/systemd/user/yadiskd.service
grep -q "^Exec=/usr/bin/yadiskd$" /usr/share/dbus-1/services/me.spaceinbox.yadisk.Sync1.service
