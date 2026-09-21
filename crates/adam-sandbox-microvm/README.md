# adam-sandbox-microvm

The Firecracker microVM sandbox backend (decision 10's `docker → microvm → shell` chain,
registered as `"microvm"` at `adam_sandbox::backend_registry::MICROVM_PRIORITY`, between `docker`
and `shell`). See the crate's top-level module docs (`src/lib.rs`) for the shape of the code.

Firecracker itself only runs on **Linux with KVM**. This backend is written so everything except
actually booting a VM is testable anywhere (see "What's tested where" below); this document covers
what you need to run it — and its gated real-VM tests — on Linux.

## Linux setup

1. **KVM**: `/dev/kvm` must exist and be read/write for the user running `adam`. On most
   distributions: `sudo usermod -aG kvm $USER` (then re-login), and confirm virtualization is
   enabled in firmware (`kvm-ok` on Debian/Ubuntu, or check `/proc/cpuinfo` for `vmx`/`svm`).
2. **`firecracker`**: download a release binary from
   [firecracker-microvm/firecracker releases](https://github.com/firecracker-microvm/firecracker/releases)
   (a static binary, no install step) and put it on `PATH` or point
   `ADAM_SANDBOX_MICROVM_FIRECRACKER_BIN` at it directly.
3. **Kernel**: `sandbox/microvm/fetch-kernel.sh` downloads a prebuilt, Firecracker-compatible
   uncompressed kernel (`vmlinux`) to `sandbox/microvm/build/vmlinux`. It only downloads (no build
   toolchain needed); bring your own `vmlinux` instead if you need different kernel config.
4. **Rootfs**: `sudo sandbox/microvm/build-rootfs.sh` debootstraps a minimal Debian userland (the
   same package set as `sandbox/Dockerfile`'s Docker image: bash, coreutils, git, curl,
   ca-certificates, python3), builds this crate's `guest/` agent from source, installs it as
   `/usr/local/bin/adam-guest-agent`, and writes a minimal init script
   (`/usr/local/sbin/adam-init`) that mounts `/proc`/`/sys`/`/dev` and `exec`s the agent as PID 1.
   Needs root (debootstrap creates device nodes) and Linux (`mkfs.ext4`).
5. **Environment**: point the backend at the artifacts from steps 2–4:

   ```sh
   export ADAM_SANDBOX_MICROVM_FIRECRACKER_BIN=/usr/local/bin/firecracker
   export ADAM_SANDBOX_MICROVM_KERNEL=sandbox/microvm/build/vmlinux
   export ADAM_SANDBOX_MICROVM_ROOTFS=sandbox/microvm/build/rootfs.ext4
   export ADAM_SANDBOX_MICROVM_BOOT_ARGS="console=ttyS0 reboot=k panic=1 pci=off init=/usr/local/sbin/adam-init"
   ```

   Every `ADAM_SANDBOX_MICROVM_*` variable (see `src/config.rs`):

   | Variable | Required | Default |
   |---|---|---|
   | `ADAM_SANDBOX_MICROVM_FIRECRACKER_BIN` | yes | — |
   | `ADAM_SANDBOX_MICROVM_KERNEL` | yes | — |
   | `ADAM_SANDBOX_MICROVM_ROOTFS` | yes | — |
   | `ADAM_SANDBOX_MICROVM_BOOT_ARGS` | no | `console=ttyS0 reboot=k panic=1 pci=off` |
   | `ADAM_SANDBOX_MICROVM_VCPUS` | no | `2` |
   | `ADAM_SANDBOX_MICROVM_MEM_MIB` | no | `512` |
   | `ADAM_SANDBOX_MICROVM_RUN_DIR` | no | `.adam/sandbox/microvm/run` |
   | `ADAM_SANDBOX_MICROVM_TEMPLATES_DIR` | no | `.adam/sandbox/microvm/templates` |
   | `ADAM_SANDBOX_MICROVM_GUEST_AGENT_PORT` | no | `52` |
   | `ADAM_SANDBOX_MICROVM_JAILER_BIN` | no | none (jailer disabled) |
   | `ADAM_SANDBOX_MICROVM_JAILER_UID` / `_GID` | no | `0` |
   | `ADAM_SANDBOX_MICROVM_JAILER_CHROOT_DIR` | no | `/srv/jailer` |
   | `ADAM_SANDBOX_MICROVM_JAILER_NETNS` | no | none |

6. **Select the backend**: with `adam-sandbox-microvm` linked into your binary and Docker not
   available, `default_backend()` picks it automatically (it outranks `shell`); force it
   explicitly with `ADAM_SANDBOX=microvm`.

### Network policy

`SandboxNetworkPolicy::{ALLOW_ALL, DENY_ALL}` map to two Linux bridges
(`adam-sandbox-allow`/`adam-sandbox-deny` by default; see `MicrovmNetworkConfig`), the same
allow-all/deny-all split `adam-sandbox-docker` enforces with two Docker networks. Create them once
per host:

```sh
sudo ip link add adam-sandbox-allow type bridge && sudo ip link set adam-sandbox-allow up
sudo ip link add adam-sandbox-deny type bridge && sudo ip link set adam-sandbox-deny up
# adam-sandbox-allow needs a route to the outside world (NAT via iptables/nftables, or attach it
# to an existing bridge with one) for "allow-all" sessions to actually reach the network; leave
# adam-sandbox-deny with no upstream route at all.
```

Each session gets its own tap device (`ip tuntap add ... mode tap`), attached to whichever bridge
matches its current policy; `SandboxSession::set_network_policy` re-attaches it live. Enforcement
is entirely host-side — there is no guest-agent request for it — so a compromised guest cannot
widen its own access.

## What's tested where

| Layer | How it's tested | Needs Linux/KVM/Firecracker? |
|---|---|---|
| `vm::client::FirecrackerClient` (the Unix-socket REST client: machine-config, boot-source, drives, network-interfaces, vsock, actions, vm-state, snapshot create/load) | Against `vm::client::fake::FakeFirecrackerServer`, an in-process scripted Unix-socket server that records every request | No |
| `vm::process` (argv construction for direct vs. `jailer`-wrapped launches; socket-appearance waiting) | Pure argv assertions + a real temp-file-appearance race, no process spawned | No |
| `vm::vsock::FirecrackerVsockConnector` (the `CONNECT <port>\n`/`OK ...\n` handshake) | Against a fake Unix-socket "Firecracker vsock device" | No |
| `guest_agent` protocol + `server::serve_connection` (run with streaming stdout/stderr/exit, read/write/remove file, ping) | End-to-end over `tokio::io::duplex`, via `guest_agent::InProcessGuestConnector` — the exact same handler code the shipped `guest/` binary runs | No |
| `network` (tap-device argv, `CoarseNetworkPolicy` → bridge mapping) | Argv assertions against a recording `TapCommandRunner` fake | No |
| `config::config_from_env` | Pure, against an injected `SandboxEnv` map | No |
| `backend::MicrovmInternalSession` → `adam_sandbox::build_sandbox_session` round trip | Wired to the in-process fake guest agent (no real VM) | No |
| `guest/` binary itself | Manual smoke test only (not part of `cargo test`): run it with `ADAM_GUEST_AGENT_UNIX_SOCKET=/tmp/x.sock` and speak the protocol over that socket from any OS | No (that fallback), yes for the real `AF_VSOCK` listener path |
| Full `create`/`prewarm`/`stop`/`delete` against a real `firecracker` process and a real guest | Gated integration test(s), skipped unless both hold: `ADAM_TEST_FIRECRACKER=1` and `cfg(target_os = "linux")` | **Yes** |

To run the gated tests once you've completed the setup above:

```sh
ADAM_TEST_FIRECRACKER=1 cargo test -p adam-sandbox-microvm -- --ignored
```

(Gated tests are marked `#[ignore]` in addition to the environment-variable check, so a plain
`cargo test` never accidentally tries to boot a VM even on a Linux+KVM machine that happens to have
the environment variable set from a previous session.)

## Known limitations

- **Reattach after `stop`**: `stop`/`shutdown` pause the VM and snapshot it in place over the
  session directory's own `{rootfs.ext4, mem.snap, vmstate.snap}`; a later `create` for the same
  session key detects that (via the persisted `"snapshotted"` metadata flag) and resumes from it
  instead of cold-booting. There is currently no snapshot-on-*crash* recovery — if the Firecracker
  process is killed without going through `stop`, the next `create` cold-boots (or template-boots)
  a fresh VM.
- **`tags`** (`SandboxBackendCreateInput::tags`) are accepted but not currently attached to the VM
  in any way Firecracker itself can report (there is no Firecracker equivalent of Docker container
  labels); they are reserved for a future `MMDS`-based approach.
- **Jailer** support covers the documented CLI surface (`--id`, `--exec-file`, `--uid`, `--gid`,
  `--chroot-base-dir`, `--netns`) but has no test coverage of its own beyond argv construction,
  since exercising it needs the same Linux+KVM+root environment as the rest of the gated tests.
