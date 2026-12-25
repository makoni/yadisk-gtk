#!/bin/sh
# Stops the services before their programs disappear. Not needed for an update.
set -u
case "${1:-}" in
  upgrade | 1) exit 0 ;;
esac
command -v systemctl >/dev/null 2>&1 || exit 0
[ -d /run/systemd/system ] || exit 0
for dir in /run/user/*; do
  [ -S "${dir}/systemd/private" ] || continue
  timeout 60 systemctl --user --machine="${dir##*/}@.host" stop yadiskd.service >/dev/null 2>&1 || true
done
exit 0
