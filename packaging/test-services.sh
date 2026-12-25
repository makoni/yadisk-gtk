#!/usr/bin/env bash
# Runs the services of the deb package in a container with systemd: a clean
# installation, an update while they run, leftovers of older versions, removal.
# Usage: packaging/test-services.sh [image], where the image matches the build.
set -euo pipefail

if [[ "${1:-}" != "--inside" ]]; then
  repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
  image="${1:-ubuntu:24.04}"
  docker build --network=host -q -t yadisk-test-services - <<DOCKERFILE
FROM ${image}
RUN apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends \
  systemd systemd-sysv dbus dbus-user-session libpam-systemd >/dev/null
RUN useradd -m -u 1500 tester
STOPSIGNAL SIGRTMIN+3
CMD ["/sbin/init"]
DOCKERFILE
  container="$(docker run -d --rm --privileged --cgroupns=private \
    -v "${repo_root}/packaging:/packaging:ro" \
    -v "${repo_root}/target/packages:/packages:ro" yadisk-test-services)"
  trap 'docker stop -t 5 "${container}" >/dev/null' EXIT
  docker exec "${container}" bash /packaging/test-services.sh --inside
  exit
fi

home=/home/tester
units="${home}/.config/systemd/user"
as_user() {
  runuser -u tester -- env "HOME=${home}" XDG_RUNTIME_DIR=/run/user/1500 \
    DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/1500/bus "$@"
}
user_ctl() { as_user systemctl --user "$@"; }
fail() {
  echo "FAILED: $*" >&2
  journalctl _UID=1500 -n 40 --no-pager -o cat >&2 || true
  exit 1
}
wait_for() {
  local what="$1"
  shift
  for _ in $(seq 60); do
    if "$@" >/dev/null 2>&1; then
      echo "ok: ${what}"
      return
    fi
    sleep 0.5
  done
  fail "${what}"
}
is_mounted() { grep -q "Yandex\\\\040Disk fuse" /proc/mounts; }
is_not_mounted() { ! is_mounted; }
is_stopped() { ! user_ctl is-active yadiskd.service && ! user_ctl is-active yadisk-fuse.service; }
main_pid() { user_ctl show --property=MainPID --value yadiskd.service; }
is_replaced() {
  local pid
  pid="$(main_pid)"
  [[ "${pid}" != 0 && "${pid}" != "${old_pid}" ]]
}
sign_in_again() {
  systemctl restart user@1500.service
  wait_for "user session" user_ctl show-environment
}

wait_for "system" test -S /run/dbus/system_bus_socket
loginctl enable-linger tester
wait_for "user session" user_ctl show-environment

package="$(echo /packages/*.deb)"
apt-get update -qq
# The same files as an older version.
dpkg-deb -R "${package}" /tmp/old
sed -i 's/^Version: .*/Version: 0.0.1/' /tmp/old/DEBIAN/control
# Has only an empty line, which `dpkg-deb` does not accept.
sed -i '/^$/d' /tmp/old/DEBIAN/conffiles
dpkg-deb -b --root-owner-group /tmp/old /tmp/old.deb >/dev/null
DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends /tmp/old.deb \
  >/tmp/log 2>&1 || { cat /tmp/log; exit 1; }

as_user yadisk-ui --start-daemon
wait_for "the folder is mounted after the start" is_mounted
[[ ! -e "${units}/yadiskd.service" ]] || fail "the app has created a unit over that of the package"

old_pid="$(main_pid)"
apt-get install -y -qq "${package}" >/tmp/log 2>&1 || { cat /tmp/log; exit 1; }
wait_for "an update restarts the daemon" is_replaced
wait_for "and the mount" is_mounted

as_user yadisk-ui --enable-autostart
sign_in_again
wait_for "mounted after signing in again" is_mounted

# A unit of a version that did not know the mount.
as_user mkdir -p "${units}"
sed '/yadisk-fuse/d' /usr/lib/systemd/user/yadiskd.service >"${units}/yadiskd.service"
sign_in_again
wait_for "mounted with an old unit" is_mounted
unlink "${units}/yadiskd.service"

# A unit whose program has been removed.
sed 's|^ExecStart=.*|ExecStart=%h/.local/bin/yadisk-fuse|' /usr/lib/systemd/user/yadisk-fuse.service \
  >"${units}/yadisk-fuse.service"
grep -q "state=needs_setup" <<<"$(as_user yadisk-ui --check-integrations)" \
  || fail "a broken unit is reported as fine"
echo "ok: a broken unit is reported"
unlink "${units}/yadisk-fuse.service"
sign_in_again
wait_for "mounted again" is_mounted

apt-get remove -y -qq yadisk-gtk >/tmp/log 2>&1 || { cat /tmp/log; exit 1; }
wait_for "removal stops the services" is_stopped
wait_for "and the mount" is_not_mounted
