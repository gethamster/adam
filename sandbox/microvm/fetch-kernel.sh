#!/usr/bin/env bash
# Downloads a prebuilt, Firecracker-compatible uncompressed Linux kernel (`vmlinux`, not
# `vmlinuz` — Firecracker's boot source needs the uncompressed ELF image) for adam-sandbox-microvm.
#
# Uses the CI kernel binaries Firecracker's own upstream publishes for its quickstart/getting-
# started docs (an S3 bucket under firecracker-ci.s3.amazonaws.com), so this script needs no build
# toolchain, no kernel source tree, and no cross-compiler — it is a download, not a build. If you
# need a kernel with different config options, build your own `vmlinux` and point
# ADAM_SANDBOX_MICROVM_KERNEL at it directly instead of running this script.
#
# Usage: sandbox/microvm/fetch-kernel.sh [output-dir] [arch]
#   output-dir defaults to sandbox/microvm/build
#   arch defaults to $(uname -m) normalized to x86_64|aarch64 (Firecracker only supports these two)
#
# Linux + KVM only, matching adam-sandbox-microvm's crate README.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT_DIR="${1:-"${SCRIPT_DIR}/build"}"
ARCH="${2:-$(uname -m)}"

case "${ARCH}" in
  x86_64|amd64) ARCH="x86_64" ;;
  aarch64|arm64) ARCH="aarch64" ;;
  *)
    echo "fetch-kernel.sh: unsupported architecture \"${ARCH}\" (Firecracker supports x86_64 and aarch64 only)" >&2
    exit 1
    ;;
esac

# Firecracker's CI kernel bucket layout: firecracker-ci.s3.amazonaws.com/<branch>/<arch>/vmlinux-<version>
# `main`'s latest 6.1 build is the one Firecracker's own getting-started guide links; pin a
# specific kernel version so this script is reproducible rather than tracking a moving "latest".
KERNEL_VERSION="${ADAM_SANDBOX_MICROVM_KERNEL_VERSION:-6.1.102}"
BASE_URL="https://s3.amazonaws.com/spec.ccfc.min/firecracker-ci/v1.10/${ARCH}/vmlinux-${KERNEL_VERSION}"

mkdir -p "${OUT_DIR}"
DEST="${OUT_DIR}/vmlinux"

echo "fetch-kernel.sh: downloading Firecracker CI kernel ${KERNEL_VERSION} (${ARCH}) to ${DEST}"
if command -v curl >/dev/null 2>&1; then
  curl -fL --progress-bar -o "${DEST}.tmp" "${BASE_URL}"
elif command -v wget >/dev/null 2>&1; then
  wget -O "${DEST}.tmp" "${BASE_URL}"
else
  echo "fetch-kernel.sh: need curl or wget on PATH" >&2
  exit 1
fi
mv "${DEST}.tmp" "${DEST}"

echo "fetch-kernel.sh: wrote ${DEST}"
echo "fetch-kernel.sh: export ADAM_SANDBOX_MICROVM_KERNEL=${DEST}"
