---
title: "Dynamic Scheduling"
description: "Create caller-scoped schedules and revalidate their creators before unattended work."
---

Adam supports creator-owned collections through `DynamicSchedulesDefinition`,
exported from a registered `schedules/` module as `Export::DynamicSchedules`.
Fixed cron and markdown schedules retain their existing behavior.

## Creator-owned collections

A collection declares an input schema, a configured `ScheduleProvider`, a current
creator-auth callback and an occurrence handler. The native
`VercelScheduleProvider` implements create, get, list, update, enable, disable,
invoke and delete through the configured Schedules service. Every management
operation resolves the current caller's scope before accessing provider records.
The default scope isolates authenticated principals; anonymous and runtime callers
cannot create stored creator work.

The model receives ordinary `schedule__<collection>__<operation>` tools. Reads
default to no human approval; mutations default to approval. Creation and update
show the prepared payload to the policy, then repeat preparation and compare the
owned snapshot before writing. A payload replacement captures the updating
creator; a timing-only update preserves the stored creator. The code client
`adam::runtime::schedules::collection_client::schedules(&declaration)` requires
the actual export from the active compiled bundle and applies the same scope
checks, without manufacturing a human approval.

`ScheduleToolExposure::Disabled` keeps the collection code-only. Deferred
management exposure is not supported: declaring `Deferred` fails explicitly
before provider operations. It is never silently exposed directly.

Stored envelopes contain the prepared payload, scope and credential-free creator
reference, with a 64 KiB prepared-write limit. They do not retain the creator's
attributes, roles or access tokens. Each occurrence calls the authored `auth`
callback again. Fresh attributes apply only to the captured identity; a returned
replacement identity, null-equivalent denial or invalid identity permanently
refuses that occurrence before the handler or a Session starts. Infrastructure
errors remain retryable.

The occurrence handler receives fresh creator auth, an exact schedule handle,
`to` and `wait_until`. Channel sends use Sessions scoped to that schedule and
recipient, with the creator as both current and initiating principal and with
input requests disabled. Send options cannot replace that principal or route the
work into an unrelated existing conversation. Ordinary tool and connection
approval still applies. An unattended Session does not automatically approve
management or effect tools.

A retried occurrence reuses the Session started by the same send. By default,
Adam derives a send key from the occurrence, original message and repeat ordinal
for that target. Reordering fan-out to different targets preserves those keys;
sending the same message twice to one target reserves two distinct sends. Changed
text or file bytes creates another send. Pass `ProactiveSendOptions.idempotency_key`
to keep a changing message tied to one send, or to choose another retry boundary.
Keys must satisfy the ordinary delivery-key validator.

Custom channel `receive` hooks must forward `ReceiveInput.idempotency_key` unchanged
to `ChannelSendOptions.idempotency_key`. Built-in receivers do this automatically.
A threadless Slack target uses the validated key to choose its provisional
address; actual threads and `initialMessage` anchors retain their own addresses.
Work a receive hook performs before the session send, including an initial
external post or resource creation, can repeat.

These keys use the usual Session limits: each live Session remembers its last
1,024 distinct keys, and duplicates do not refresh insertion order. An evicted
key can run again. Once the Session ends and releases its address, a retry can
start a new Session (and a new Slack thread). An unavailable or incompatible
owner is not clean absence; uncertain writes propagate without choosing another
address or blindly repeating the effect. Keys do not make arbitrary callback,
provider, tool or outbound side effects exactly once.

The supplied handle can disable or delete only the verified delivered record,
using its actual namespace. It does not rerun caller management scope. This lets
the auth callback deliberately stop its own future work and then deny execution.

## Named scopes

Declare `DynamicSchedulesDefinition.scopes` when one kind of schedule has several
ownership domains. It is a nonempty `BTreeMap<String, ScheduleNamedScope>`, used
instead of `scope`. Each entry requires a current `resolve` callback. For example,
a `personal` resolver can isolate the authenticated principal while a `channel`
resolver authorizes members of the current channel. A denied or unavailable scope
never falls back to another scope.

`ScheduleNamedScope::new(resolve)` inherits the root's preparation, occurrence
handler and per-operation approvals. Its optional `prepare_payload` and `run`
replace those callbacks; its `approval` map replaces only the operations it names.
`id` chooses a stable stored collection name instead of `<root>/<scope>`, and
`description` explains that scope to the model. Provider, creator authentication,
input schema, events and tool exposure remain the root's. The resolver and
preparation context include `scope_name`. Mounted callbacks retain their mount's
configuration and the provider keeps its actual configured binding.

The root exposes one family of eight `schedule__<root>__<operation>` tools. Every
input requires `scope`, an enum of declared names. Common instructions come from
the root description; each scope's description appears beside its enum name. An
authored tool at `tools/schedule__<root>` replaces or disables the whole generated
family. Code selects a scope with
`adam::runtime::schedules::collection_client::schedules_in(&declaration, "channel")`.
Calling `schedules` without a selector on a named root, selecting an undeclared
name, or supplying a selector to an unnamed root fails. Each operation still
reloads the actual deployed root and checks current caller scope before provider
access; the selector is not permission.

Stored namespaces and `Approval::once()` consent are separate for each scope.
When one scope supplies a response policy for an operation, the shared tool
requires authenticated responders for that operation. A scope without its own
response policy keeps the framework default: the requester may answer, or any
authenticated responder when the request has no requester. Approving one scope
does not approve another, and a response cannot select a different scope. Prepared
writes retain their owned snapshot and recheck before mutation.

An occurrence identifies the child's stored collection and loads that exact child
from the current root export before creator revalidation. An explicit child `id`
can preserve an existing collection's records. Removing or changing that binding
does not redirect queued work to another child. Names must be declared, use 1–64
ASCII letters, digits, underscores or dashes, and cannot be `__proto__`. Duplicate
stored IDs and public tool-name collisions fail compilation. Deferred tool
exposure remains unsupported.

## Configure authenticated occurrence intake

Dynamic collections use an explicit outbound pull profile. Build
`adam::host::schedule_collections::SchedulePullConfig` from a clone of the same
configured `VercelScheduleProvider` used by the declarations, actual producer-region
coverage, a stable Queue consumer group and a nonzero idle interval. Install it
with `HostConfig::with_schedule_pull`. Omission leaves dynamic intake disabled.
The host starts and drains consumers with its existing worker lifecycle; embedding
hosts can start `ScheduleConsumers` explicitly from their built `AppState`.

The provider resolves fresh backend OIDC credentials on every request. Its default
resolver reads `VERCEL_OIDC_TOKEN`; an explicitly configured resolver can support
credential rotation. These deployment credentials are separate from creator auth
and model credentials. All declarations consumed by this profile must share its
actual provider binding.

The scheduler publishes to the application-derived Queue topic. Native consumers
lease the actual message through the authenticated Queue API, verify the current
resource's ID, name, namespace, dynamic source and queue target through the same
configured provider, and only then revalidate the creator. There is no public
occurrence callback that trusts supplied payload or verification headers.

Configure the Queue regions explicitly to cover the scheduler's actual producer
regions. Schedules exposes a topic target rather than a per-schedule region
selector; the native host does not assume `iad1`. Keep the consumer group stable
across restart. Changing it creates a separate consumer position and can replay
retained messages. Deployment selection is explicit: `None` is unpinned;
`Some(id)` retains that exact deployment ID on receive and lease operations.

The host renews an active lease while the handler and registered `wait_until`
work run. Successful handling is acknowledged; permanent creator or message
refusal is acknowledged after its failure callback succeeds. Infrastructure,
lease and unknown acknowledgment failures propagate without invented success.
Delivery remains at least once, so application effects must tolerate replay.
Acknowledgment means the occurrence handler finished, not that every Session it
started has completed. No automatic occurrence-send deduplication is promised.

## Application-managed rows

For an application that owns its own schedule store, the existing static-dispatch
pattern remains available:

1. CRUD tools let the agent create and manage rows for the current tenant;
2. `adam::schedule! { cron: "* * * * *", run: ... }` wakes once a minute;
3. the handler atomically claims due rows;
4. `args.to(channel, target).send(...)` starts a normal durable agent session for each row.

PostgreSQL or a durable KV store can back the adapter. The important storage
capability is an atomic lease, not a particular schema.

```text
agent/
  channels/slack.rs
  schedules/dynamic.rs
  tools/create_schedule.rs
  tools/delete_schedule.rs
  tools/list_schedules.rs
  tools/update_schedule.rs
```

The complete, compiling source for every snippet on this page is
[`docs/snippets/src/patterns/dynamic_scheduling.rs`](/docs/snippets/src/patterns/dynamic_scheduling.rs).

## Dispatch due schedules every minute

This is the only authored schedule. It looks up due application-managed rows
and hands each one to a channel as a proactive session:

```rust
fn proactive_target_channel() -> adam::channel::compiled_channel::Channel {
    adam::channel::define_channel::define_channel(
        adam::channel::define_channel::ChannelDefinition::<()>::new(Vec::new()),
    )
}

adam::schedule! {
    cron: "* * * * *",
    run: |args: ::std::boxed::Box<dyn ScheduleHandlerArgs>| async move {
        // Claim due rows and build every proactive target up front: `args.to(...)` only
        // borrows `args`, so this must happen before `args.wait_until(...)` needs it again —
        // a future handed to `wait_until` runs past this handler's return and cannot itself
        // hold a borrow of `args`.
        let channel = proactive_target_channel();
        let jobs = schedule_store().claim_due(25).await;
        let targets: Vec<(ClaimedSchedule, Box<dyn adam::ProactiveTarget>)> = jobs
            .into_iter()
            .map(|job| {
                let target = args.to(
                    channel.as_ref(),
                    serde_json::json!({ "channelId": job.channel_id }),
                );
                (job, target)
            })
            .collect();

        args.wait_until(Box::pin(async move {
            for (job, target) in targets {
                let sent = target
                    .send(
                        format!(
                            "Run dynamic schedule {}.\n\nComplete this tenant-owned task:\n\n{}",
                            job.id, job.prompt
                        )
                        .into(),
                        adam::ProactiveSendOptions {
                            auth: Some(adam_protocol::SessionAuthContext {
                                attributes: std::collections::BTreeMap::from([(
                                    "tenantId".to_string(),
                                    AuthAttributeValue::One(job.tenant_id.clone()),
                                )]),
                                authenticator: job.authenticator.clone(),
                                issuer: job.issuer.clone(),
                                principal_id: job.owner_id.clone(),
                                principal_type: "user".to_string(),
                                subject: None,
                            }),
                            ..Default::default()
                        },
                    )
                    .await;
                match sent {
                    Ok(_) => schedule_store().complete(&job.id).await,
                    Err(_error) => schedule_store().release(&job.id).await,
                }
            }
        }));
        Ok::<(), anyhow::Error>(())
    },
}
```

`wait_until` keeps the cron invocation alive until claiming and handoff
settle. `args.to(channel, target).send(...)` starts the same durable runtime
used by inbound channel messages.

This example uses a generic channel with a `{ "channelId": ... }` proactive
target (eve's original uses Slack, which has that same target shape). Any
channel that implements `receive` can replace it — see
`e2e/fixtures/hello/agent/channels/webhook.rs` for the canonical worked
channel definition this snippets crate builds on.

`args.to(...)` only borrows `args`, so building every job's `ProactiveTarget`
happens before `args.wait_until(...)` is called again — a future handed to
`wait_until` runs past this handler's return and so cannot itself hold a
borrow of `args`. This is a Rust-specific wrinkle eve's JS closures do not
have; the rest of the pattern is unchanged.

## Give the agent CRUD tools

Tenant and owner identity come from `ctx.session()`, never the model:

```rust
pub struct ScheduleOwner {
    pub tenant_id: String,
    pub user_id: String,
    pub auth: adam_protocol::SessionAuthContext,
}

pub fn require_schedule_owner(ctx: &dyn ToolContext) -> Result<ScheduleOwner, anyhow::Error> {
    let current = ctx
        .session()
        .auth
        .current
        .as_ref()
        .filter(|auth| auth.principal_type == "user")
        .ok_or_else(|| anyhow::anyhow!("An authenticated tenant user is required."))?;
    let tenant_id = match current.attributes.get("tenantId") {
        Some(AuthAttributeValue::One(value)) => value.clone(),
        _ => return Err(anyhow::anyhow!("An authenticated tenant user is required.")),
    };
    Ok(ScheduleOwner {
        tenant_id,
        user_id: current.principal_id.clone(),
        auth: current.clone(),
    })
}
```

Create a one-time schedule by leaving `every_minutes` unset, or a recurring
one with an interval:

```rust
#[derive(Debug, Deserialize, JsonSchema)]
pub struct CreateScheduleInput {
    pub prompt: String,
    pub channel_id: String,
    /// ISO 8601 with an explicit offset.
    pub first_run_at: String,
    /// `None` for a one-time run; `Some(n)` repeats every `n` minutes.
    #[serde(default)]
    pub every_minutes: Option<u32>,
}

/// Create a one-time or repeating scheduled agent run for this tenant.
#[adam::tool]
pub async fn create_schedule(
    input: CreateScheduleInput,
    ctx: &dyn ToolContext,
) -> Result<ScheduleRow, anyhow::Error> {
    let owner = require_schedule_owner(ctx)?;
    schedule_store()
        .create(
            &owner,
            input.prompt,
            input.channel_id,
            input.first_run_at,
            input.every_minutes,
        )
        .await
}
```

```rust
#[derive(Debug, Deserialize, JsonSchema)]
pub struct ListSchedulesInput {}

/// List this tenant's dynamic schedules and their latest status.
#[adam::tool]
pub async fn list_schedules(
    _input: ListSchedulesInput,
    ctx: &dyn ToolContext,
) -> Result<Vec<ScheduleRow>, anyhow::Error> {
    let owner = require_schedule_owner(ctx)?;
    schedule_store().list(&owner).await
}
```

```rust
#[derive(Debug, Deserialize, JsonSchema)]
pub struct UpdateScheduleInput {
    pub id: String,
    /// Pause (`false`) or resume (`true`) the schedule; omit to leave it unchanged.
    #[serde(default)]
    pub enabled: Option<bool>,
}

/// Change, pause, or resume one of this tenant's schedules.
#[adam::tool]
pub async fn update_schedule(
    input: UpdateScheduleInput,
    ctx: &dyn ToolContext,
) -> Result<ScheduleRow, anyhow::Error> {
    let owner = require_schedule_owner(ctx)?;
    schedule_store().update(&owner, &input.id, input.enabled).await
}
```

```rust
#[derive(Debug, Deserialize, JsonSchema)]
pub struct DeleteScheduleInput {
    pub id: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DeleteScheduleOutput {
    pub deleted: bool,
}

/// Permanently delete one of this tenant's schedules.
#[adam::tool(approval = "always")]
pub async fn delete_schedule(
    input: DeleteScheduleInput,
    ctx: &dyn ToolContext,
) -> Result<DeleteScheduleOutput, anyhow::Error> {
    let owner = require_schedule_owner(ctx)?;
    let deleted = schedule_store().delete(&owner, &input.id).await?;
    Ok(DeleteScheduleOutput { deleted })
}
```

## Supply the schedule adapter

The adam-facing implementation depends on this shape, not a database schema:

```rust
#[async_trait::async_trait]
pub trait ScheduleStore: Send + Sync {
    async fn create(
        &self,
        owner: &ScheduleOwner,
        prompt: String,
        channel_id: String,
        first_run_at: String,
        every_minutes: Option<u32>,
    ) -> Result<ScheduleRow, anyhow::Error>;
    async fn list(&self, owner: &ScheduleOwner) -> Result<Vec<ScheduleRow>, anyhow::Error>;
    async fn update(
        &self,
        owner: &ScheduleOwner,
        id: &str,
        enabled: Option<bool>,
    ) -> Result<ScheduleRow, anyhow::Error>;
    async fn delete(&self, owner: &ScheduleOwner, id: &str) -> Result<bool, anyhow::Error>;
    async fn claim_due(&self, limit: usize) -> Vec<ClaimedSchedule>;
    async fn complete(&self, id: &str);
    async fn release(&self, id: &str);
}
```

Implement that adapter with whichever durable store already belongs to your
application. It must preserve a few semantics:

- user-facing CRUD is always tenant-scoped;
- `claim_due` atomically leases rows so overlapping minute ticks do not claim the same work;
- dispatch revalidates the owner and destination before returning a job;
- `complete` disables one-time rows or computes the next recurring run;
- expired leases are recoverable.

Delivery is at least once. A crash after `send` succeeds but before
`complete` can dispatch again, so side-effecting tasks need
application-level idempotency. When the destination should receive a
provider message without another agent turn, use the outbox pattern in
[Durable cross-channel notifications](./durable-cross-channel-notifications.md)
instead of `args.to(...).send(...)`.

## Scheduling instructions

```md title="agent/instructions.md"
Before creating a schedule, confirm the user's time zone and destination.
Convert the first run to ISO 8601 with an explicit offset. Use every_minutes only
for repeating work and omit it for a one-time run. List schedules before changing
an ambiguous one.
```

The adam-specific core is small: four tools, one one-minute `adam::schedule!`,
and proactive `args.to(...).send(...)`. Storage and recurrence policy stay
behind the application's adapter.
