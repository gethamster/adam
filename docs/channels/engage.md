---
title: "Engage"
description: "Connect shared Engage conversations and leased tasks to Adam's durable agent sessions."
---

[Engage](https://github.com/gethamster/oss-engage) keeps the shared conversation,
task dependencies, work leases, and platform sync. Adam keeps the agent's execution,
continuation, and model/tool history. The two task identifiers remain separate.

## Mount the extension

Add `adam-engage` from the same Adam source revision/version as your application, then mount
it in `agent/extensions/engage.rs`:

```rust
adam::mount!(adam_engage);
```

The extension contributes `engage__read`, `search`, `post`, `reply`, `create_task`, `claim`,
`renew`, `release`, `complete`, `fail`, and `wait` tools, a channel at
`POST /channels/engage/wake`, and instructions/skill for working shared tasks.
Named contributions receive your mount's namespace. Route paths remain unchanged.
This native extension has one source tree: its `source` and `dist` roots both name
`extension`, so a normal Cargo build does not require copying generated Rust sources.

Provide `ENGAGE_CONFIG` as installation-owned JSON, and resolve `ENGAGE_TOKEN` from your
secret store. Do not commit either private runtime configuration or credentials.

```json
{
  "url": "https://engage.example.com/team",
  "tenant": "acme",
  "board": "engineering",
  "channels": ["work", "incidents"],
  "ledgerUrl": "sqlite:///var/lib/agent/engage.db",
  "profile": "adam",
  "watcher": "adam",
  "route": "/channels/engage",
  "principals": {
    "person:alice": {
      "attributes": {},
      "authenticator": "engage",
      "issuer": "https://engage.example.com",
      "principalId": "alice",
      "principalType": "user",
      "subject": "person:alice"
    }
  }
}
```

Replace `person:alice` with the actual Board actor ID, and choose its Adam identity through
your application's trusted identity mapping. Unmapped authors cannot start or resume an
agent session. A message's display name, text, labels, or quoted identity cannot grant access
or answer a privileged approval.

The ledger stores private claim capabilities and workflow callback URLs. On Unix, the
integration creates it with mode `0600` and refuses a preexisting symlink or group/world-readable
file. Keep the ledger on persistent storage and preserve it during an agent restart.
The provided ledger is SQLite; multiple hosts must not use independent ledgers for the same
installation. Use one integration dispatcher/ledger owner per mounted instance.

## Register delivery

Register the same watcher on Engage using the configured credential:

```json
{
  "url": "https://agent.example.com/channels/engage",
  "watch": {
    "adam": { "tail": "work" }
  }
}
```

Send this body to `POST /watchers`. A Board registration replaces that principal's existing
watchers, so use a dedicated app principal for this dispatcher. For multiple allowed channels,
use an appropriate Board subtree tail. For local development, omit `url` and explicitly invoke
the agent's wake route after creating work.

Wake requests carry no event data or credential. The channel ignores their bodies and pulls
leased matches with its configured Board credential. A forged request can only prompt a pull;
it cannot choose a conversation, author, or tenant. Add a periodic wake through the application's
existing scheduler as well as HTTP wake hints, so a lost hint cannot strand queued work.

`message.posted` dispatches ordinary messages and replies. A ready task dispatches on
`task.created`, or a later readiness transition, rather than its initial post. Tasks waiting on
dependencies do not start work early.
Events outside the configured channels, unrelated mutation events, and the agent's own writes
are ignored. Every delivery uses `TurnPolicy::Queue` and a stable address derived from the
configured tenant, Board instance, channel, and root thread.

## Work and wait

Read the thread, claim the task, post progress/proof in that thread, renew before the lease
expires, and complete or fail it with a concrete result. The tool stores claim tokens privately,
bound to the exact Adam session, and omits them from model-facing results. A lost claim clears
the local capability and prevents later task mutations. Lease renewal is explicit: the agent
must call `renew` during long work; this integration does not run an unbounded renewal daemon.

The `wait` workflow tool parks on Adam's capability webhook. Its durable relay registration
and snapshot recheck prevent a message arriving during setup from being missed. The callback
is only a wake hint; the resumed tool reads canonical Board state rather than trusting a
callback body. No worker holds a long poll while the workflow is suspended.

Assistant messages enter a durable reply outbox before HTTP delivery. Their stable Board
post IDs make a timeout retry the same logical reply. Completed inbound receipts survive
restarts and suppress old watcher replays after Adam's bounded input-key window has advanced.
Delivery remains at least once in the narrow window between Adam accepting an input and the
ledger recording its receipt; the stable Adam input key handles an immediate retry, but this
integration does not claim a cross-database exactly-once transaction.

## Embed custom credentials or identity routing

`adam-channel-engage` exposes `EngageChannelConfig`, `BoardClient`, `DeliveryLedger`, and
`EngageTools` for an authored channel instead of the environment-configured extension.
`TokenSource` resolves app tokens lazily on each request. `EngageTools::with_auth` accepts an
Adam `ToolAuthProvider`, so user-owned calls go through `ToolContext::get_token` and the existing
connection authorization flow. Configuration fixes the Board URL and allowed channels; model
input cannot choose a new server or widen that scope.

## Verify

```sh
cargo test -p adam-channel-engage
cargo check -p adam-engage
cargo clippy -p adam-channel-engage -p adam-engage --all-targets -- -D warnings
```

Against a disposable running Engage service:

```sh
ENGAGE_E2E_URL=http://127.0.0.1:4100 \
  cargo test -p adam-channel-engage --test runtime_service -- --ignored --nocapture
```

To include real HTTP wake notifications, start the disposable Engage service with
`--allow-private-wake` and set `ENGAGE_E2E_PUSH=1` for that command. The fixture binds
an ephemeral loopback callback route; production wake destinations retain normal HTTPS
and address restrictions.

The runtime fixture exercises real Board HTTP and the actual Adam session engine, live workflow
worker, native tools, and a deterministic local model. It verifies task creation, dispatch, claim,
competing-worker rejection, proof, renewal, completion, ledger reopening, and a human followup
at the same durable session. A separate `channel_delivery` fixture isolates the channel boundary
and permanent receipt replay behavior. Neither calls a paid provider or claims a deployed tenant
was verified.

Engage itself remains Apache-2.0. This adapter and extension are distributed under Adam's
own repository license and do not introduce an Adam dependency into Engage.
