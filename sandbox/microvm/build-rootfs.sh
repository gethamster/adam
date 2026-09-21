#!/usr/bin/env bash
# Builds the ext4 rootfs image `adam-sandbox-microvm` boots sessions from
# (`ADAM_SANDBOX_MICROVM_ROOTFS`) and prewarms templates from: a minimal Debian userland (the
# same package set as `sandbox/Dockerfile`'s `adam-sandbox-base` image — bash, coreutils, git,
# curl, ca-certificates, python3; deliberately no ripgrep, no Node.js) plus this crate's guest
# agent, built from source and installed as the VM's init process.
#
# Requires Linux (debootstrap, mkfs.ext4) — the same platform Firecracker itself requires; see
# the crate README for the full Linux setup. Needs root (debootstrap installs device nodes and
# sets file ownership it cannot do unprivileged) — run with sudo, or as root in CI.
#
# Usage: sudo sandbox/microvm/build-rootfs.sh [output-image] [size] [arch]
#   output-image defaults to sandbox/microvm/build/rootfs.ext4
#   size defaults to 768M (debootstrap + guest agent comfortably fit; grow for heavier workspaces)
#   arch defaults to $(dpkg --print-architecture) (amd64|arm64)

set -euo pipefail

if [[ "$(uname -s)" != "Linux" ]]; then
  echo "build-rootfs.sh: this script only runs on Linux (debootstrap, mkfs.ext4)." >&2
  echo "adam-sandbox-microvm's Firecracker backend only runs on Linux + KVM; see the crate README." >&2
  exit 1
fi
if [[ "${EUID}" -ne 0 ]]; then
  echo "build-rootfs.sh: needs root (debootstrap creates device nodes it can't unprivileged); re-run with sudo." >&2
  exit 1
fi
for tool in debootstrap mkfs.ext4 cargo; do
  if ! command -v "${tool}" >/dev/null 2>&1; then
    echo "build-rootfs.sh: \"${tool}\" is required on PATH." >&2
    exit 1
  fi
done

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
OUT_IMAGE="${1:-"${SCRIPT_DIR}/build/rootfs.ext4"}"
SIZE="${2:-768M}"
ARCH="${3:-$(dpkg --print-architecture)}"
WORK_DIR="$(mktemp -d /tmp/adam-microvm-rootfs.XXXXXX)"
ROOTFS_DIR="${WORK_DIR}/rootfs"
trap 'rm -rf "${WORK_DIR}"' EXIT

mkdir -p "${ROOTFS_DIR}" "$(dirname "${OUT_IMAGE}")"

echo "build-rootfs.sh: debootstrap (${ARCH}) into ${ROOTFS_DIR}"
debootstrap \
  --arch="${ARCH}" \
  --variant=minbase \
  --include=bash,coreutils,git,curl,ca-certificates,python3 \
  bookworm \
  "${ROOTFS_DIR}" \
  http://deb.debian.org/debian

echo "build-rootfs.sh: building the guest agent (cargo build --release)"
(cd "${REPO_ROOT}/crates/adam-sandbox-microvm/guest" && cargo build --release)
install -Dm755 \
  "${REPO_ROOT}/crates/adam-sandbox-microvm/guest/target/release/adam-guest-agent" \
  "${ROOTFS_DIR}/usr/local/bin/adam-guest-agent"

echo "build-rootfs.sh: installing the init script"
mkdir -p "${ROOTFS_DIR}/workspace"
install -Dm755 /dev/stdin "${ROOTFS_DIR}/usr/local/sbin/adam-init" <<'INIT'
#!/bin/sh
# Minimal PID-1 for an adam-sandbox-microvm guest: mount the kernel's virtual filesystems, then
# run the guest agent directly as PID 1 (Firecracker guests are single-purpose and short-lived —
# there is no other process this VM needs supervised). Boot with `init=/usr/local/sbin/adam-init`
# (see the crate README) instead of relying on this rootfs's default /sbin/init (systemd), which
# would boot far slower for no benefit here.
set -e
mount -t proc proc /proc
mount -t sysfs sysfs /sys
mount -t devtmpfs devtmpfs /dev 2>/dev/null || true
export ADAM_GUEST_AGENT_ROOT=/workspace
exec /usr/local/bin/adam-guest-agent
INIT

echo "build-rootfs.sh: packing ${ROOTFS_DIR} into ${OUT_IMAGE} (${SIZE})"
rm -f "${OUT_IMAGE}"
mkfs.ext4 -F -d "${ROOTFS_DIR}" -L adamrootfs "${OUT_IMAGE}" "${SIZE}"

echo "build-rootfs.sh: wrote ${OUT_IMAGE}"
echo "build-rootfs.sh: export ADAM_SANDBOX_MICROVM_ROOTFS=${OUT_IMAGE}"
echo "build-rootfs.sh: export ADAM_SANDBOX_MICROVM_BOOT_ARGS=\"console=ttyS0 reboot=k panic=1 pci=off init=/usr/local/sbin/adam-init\""
