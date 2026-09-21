---
title: "Dynamic Scheduling"
description: "Compose one minute-level adam schedule, proactive channel handoff, and CRUD tools into application-managed schedules."
---

Authored adam schedules are static files discovered at build time. You can
build dynamic scheduling today by putting schedule rows in your application
store and using one authored schedule as a dispatcher:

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
[Durable cross-channel notifications](./durable-cross-channel-notifications)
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
