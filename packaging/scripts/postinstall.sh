#!/bin/sh
# Switches the running services of every user who is signed in to this version.
set -u
command -v systemctl >/dev/null 2>&1 || exit 0
[ -d /run/systemd/system ] || exit 0
for dir in /run/user/*; do
  [ -S "${dir}/systemd/private" ] || continue
  user="${dir##*/}@.host"
  timeout 20 systemctl --user --machine="${user}" daemon-reload >/dev/null 2>&1 || continue
  timeout 60 systemctl --user --machine="${user}" try-restart yadiskd.service >/dev/null 2>&1 || true
done
exit 0
