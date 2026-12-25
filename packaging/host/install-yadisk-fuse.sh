#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${repo_root}"

run_privileged() {
  if command -v pkexec >/dev/null 2>&1 && [[ -n "${DISPLAY:-}${WAYLAND_DISPLAY:-}" ]]; then
    pkexec "$@"
    return $?
  fi
  if command -v sudo >/dev/null 2>&1; then
    sudo "$@"
    return $?
  fi
  return 127
}

if ! command -v fusermount3 >/dev/null 2>&1; then
  if command -v apt-get >/dev/null 2>&1; then
    echo "[install] fusermount3 is missing; installing fuse3"
    run_privileged apt-get update
    run_privileged apt-get install -y fuse3
  else
    echo "[install] missing dependency: fusermount3 (install fuse3)" >&2
    exit 1
  fi
fi

echo "[install] building yadisk-fuse binary"
cargo build -p yadisk-fuse --release --features fuse-mount

install_dir="${HOME}/.local/bin"
mkdir -p "${install_dir}"
install -m 0755 "${CARGO_TARGET_DIR:-target}/release/yadisk-fuse" "${install_dir}/yadisk-fuse"

echo "[install] installed: ${install_dir}/yadisk-fuse"

unit_dir="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
if [[ ! -e "${unit_dir}/yadisk-fuse.service" ]]; then
  install -D -m 0644 packaging/systemd/yadisk-fuse.service "${unit_dir}/yadisk-fuse.service"
  systemctl --user daemon-reload || true
fi
# Also for a unit of yadiskd that does not mention the mount. `enable` does the
# same, but needs a user session.
mkdir -p "${unit_dir}/yadiskd.service.wants"
ln -sfn ../yadisk-fuse.service "${unit_dir}/yadiskd.service.wants/yadisk-fuse.service"
echo "[install] the mount starts together with yadiskd.service"
