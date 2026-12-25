#!/usr/bin/env bash
# Builds deb, rpm and Arch Linux packages into target/packages.
# Needs nfpm (https://nfpm.goreleaser.com) or Docker. The packages work on
# distributions with the same or a newer glibc than the one used here.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${repo_root}"

stage="target/packaging"
out="target/packages"
build_dir="${CARGO_TARGET_DIR:-target}/release"

export CARGO_PROFILE_RELEASE_STRIP=symbols
cargo build --release --locked -p yadiskd -p yadisk-ui -p yadisk-fuse \
  --features yadisk-fuse/fuse-mount
cargo build --release --locked -p yadisk-nautilus --features nautilus-plugin

rm -rf "${stage}" "${out}"
root="${stage}/root/usr"
mkdir -p "${root}/lib/systemd/user" "${root}/share/dbus-1/services" "${out}"
umask 022
for name in yadiskd yadisk-ui yadisk-fuse; do
  install -D -m 0755 "${build_dir}/${name}" "${root}/bin/${name}"
done
install -m 0644 "${build_dir}/libyadisk_nautilus.so" "${stage}/"
for unit in packaging/systemd/*.service; do
  sed 's|^ExecStart=%h/.local/bin/|ExecStart=/usr/bin/|' "${unit}" >"${root}/lib/systemd/user/$(basename "${unit}")"
done
sed 's|^Exec=.*|Exec=/usr/bin/yadiskd|' packaging/dbus/me.spaceinbox.yadisk.Sync1.service \
  >"${root}/share/dbus-1/services/me.spaceinbox.yadisk.Sync1.service"
(cd packaging/share && find . -type f -exec install -D -m 0644 {} "${repo_root}/${root}/share/{}" \;)
(cd packaging/icons && find . -type f -exec install -D -m 0644 {} "${repo_root}/${root}/share/icons/{}" \;)

python3 packaging/collect-licenses.py >"${stage}/THIRD-PARTY-LICENSES"

case "$(uname -m)" in
  x86_64) PACKAGE_ARCH=amd64 ;;
  aarch64) PACKAGE_ARCH=arm64 ;;
  *) echo "unsupported architecture: $(uname -m)" >&2; exit 1 ;;
esac
version="$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml | head -n 1)"
# Every build between releases replaces the one before.
if [[ -z "${PACKAGE_VERSION:-}" ]]; then
  PACKAGE_VERSION="${version}"
  if [[ "$(git describe --exact-match --match 'v*' 2>/dev/null)" != "v${version}" ]]; then
    PACKAGE_VERSION+="+$(git rev-list --count HEAD).g$(git rev-parse --short=8 HEAD)"
  fi
fi
DEB_MULTIARCH="$(uname -m)-linux-gnu"
GLIBC_VERSION="$(objdump -T "${root}"/bin/* "${stage}"/*.so \
  | grep -o 'GLIBC_[0-9.]*' | sed 's/GLIBC_//' | sort -Vu | tail -n 1)"
export PACKAGE_ARCH PACKAGE_VERSION DEB_MULTIARCH GLIBC_VERSION

if command -v nfpm >/dev/null 2>&1; then
  nfpm=(nfpm)
else
  nfpm=(docker run --rm --user "$(id -u):$(id -g)" -v "${PWD}:/work" -w /work
    -e PACKAGE_ARCH -e PACKAGE_VERSION -e DEB_MULTIARCH -e GLIBC_VERSION
    "goreleaser/nfpm:v2.43.0")
fi
for packager in deb rpm archlinux; do
  "${nfpm[@]}" package --config packaging/nfpm.yaml --packager "${packager}" --target "${out}/"
done
ls -l "${out}"
