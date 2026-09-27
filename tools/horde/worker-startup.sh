#!/bin/bash
# First-boot setup for a horde worker VM (runs as root via GCE startup-script).
set -euxo pipefail
[ -f /var/lib/horde-worker-provisioned ] && exit 0
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq ripgrep build-essential pkg-config libssl-dev python3 curl tar unzip git jq ca-certificates
# Sandboxed agent CLIs (Codex bwrap) need unprivileged user namespaces.
echo kernel.apparmor_restrict_unprivileged_userns=0 > /etc/sysctl.d/60-userns.conf
sysctl --system >/dev/null
# Tailscale (joined interactively afterwards).
curl -fsSL https://tailscale.com/install.sh | sh
# Node (for the Codex CLI).
curl -fsSL https://deb.nodesource.com/setup_22.x | bash - >/dev/null
apt-get install -y -qq nodejs
npm install -g @openai/codex >/dev/null 2>&1
# Per-user toolchain for the horde user (the OS Login user created on first SSH may differ,
# so install into a dedicated 'horde' user that runs the daemon).
id horde >/dev/null 2>&1 || useradd -m -s /bin/bash horde
sudo -iu horde bash -c 'curl --proto =https --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal -c rustfmt,clippy'
sudo -iu horde bash -c 'curl -fsSL https://claude.ai/install.sh | bash'
sudo -iu horde bash -c 'curl -fsSL https://horde.sh/install | bash </dev/null || true'
touch /var/lib/horde-worker-provisioned
