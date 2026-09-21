//! Snippets for `docs/patterns/dynamic-scheduling.md`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};

use adam::{ScheduleHandlerArgs, ToolContext};
use adam_protocol::AuthAttributeValue;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Tenant and owner identity derived from `ctx.session().auth`, never the model
/// (`agent/lib/tenant.rs`'s `require_schedule_owner`).
#[derive(Clone, Debug, PartialEq, Eq)]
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

/// One application-managed schedule row (`ScheduleStore`'s shape in eve's example).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ScheduleRow {
    pub id: String,
    pub tenant_id: String,
    pub prompt: String,
    pub channel_id: String,
    pub first_run_at: String,
    pub every_minutes: Option<u32>,
    pub enabled: bool,
}

/// A leased, due row ready to dispatch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClaimedSchedule {
    pub id: String,
    pub tenant_id: String,
    pub owner_id: String,
    pub owner_role: String,
    pub authenticator: String,
    pub issuer: Option<String>,
    pub prompt: String,
    pub channel_id: String,
}

/// The eve-facing storage contract from "Supply the schedule adapter": user-facing CRUD is
/// tenant-scoped, `claim_due` atomically leases rows so overlapping minute ticks do not claim the
/// same work, and expired leases are recoverable. The real adapter is PostgreSQL or a durable KV
/// store; this in-memory version exists so the pattern compiles and is exercised by tests.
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

#[derive(Default)]
pub struct InMemoryScheduleStore {
    rows: Mutex<BTreeMap<String, (ScheduleRow, bool)>>,
    next_id: std::sync::atomic::AtomicU64,
}

#[async_trait::async_trait]
impl ScheduleStore for InMemoryScheduleStore {
    async fn create(
        &self,
        owner: &ScheduleOwner,
        prompt: String,
        channel_id: String,
        first_run_at: String,
        every_minutes: Option<u32>,
    ) -> Result<ScheduleRow, anyhow::Error> {
        let id = self
            .next_id
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            .to_string();
        let row = ScheduleRow {
            id: id.clone(),
            tenant_id: owner.tenant_id.clone(),
            prompt,
            channel_id,
            first_run_at,
            every_minutes,
            enabled: true,
        };
        self.rows
            .lock()
            .expect("lock")
            .insert(id, (row.clone(), false));
        Ok(row)
    }

    async fn list(&self, owner: &ScheduleOwner) -> Result<Vec<ScheduleRow>, anyhow::Error> {
        Ok(self
            .rows
            .lock()
            .expect("lock")
            .values()
            .map(|(row, _leased)| row.clone())
            .filter(|row| row.tenant_id == owner.tenant_id)
            .collect())
    }

    async fn update(
        &self,
        owner: &ScheduleOwner,
        id: &str,
        enabled: Option<bool>,
    ) -> Result<ScheduleRow, anyhow::Error> {
        let mut rows = self.rows.lock().expect("lock");
        let (row, _leased) = rows
            .get_mut(id)
            .filter(|(row, _)| row.tenant_id == owner.tenant_id)
            .ok_or_else(|| anyhow::anyhow!("no such schedule for this tenant"))?;
        if let Some(enabled) = enabled {
            row.enabled = enabled;
        }
        Ok(row.clone())
    }

    async fn delete(&self, owner: &ScheduleOwner, id: &str) -> Result<bool, anyhow::Error> {
        let mut rows = self.rows.lock().expect("lock");
        let owns = rows
            .get(id)
            .is_some_and(|(row, _)| row.tenant_id == owner.tenant_id);
        if owns {
            rows.remove(id);
        }
        Ok(owns)
    }

    async fn claim_due(&self, limit: usize) -> Vec<ClaimedSchedule> {
        let mut rows = self.rows.lock().expect("lock");
        rows.values_mut()
            .filter(|(row, leased)| row.enabled && !*leased)
            .take(limit)
            .map(|(row, leased)| {
                *leased = true;
                ClaimedSchedule {
                    id: row.id.clone(),
                    tenant_id: row.tenant_id.clone(),
                    owner_id: row.tenant_id.clone(),
                    owner_role: "user".to_string(),
                    authenticator: "app".to_string(),
                    issuer: None,
                    prompt: row.prompt.clone(),
                    channel_id: row.channel_id.clone(),
                }
            })
            .collect()
    }

    async fn complete(&self, id: &str) {
        self.rows.lock().expect("lock").remove(id);
    }

    async fn release(&self, id: &str) {
        if let Some((_, leased)) = self.rows.lock().expect("lock").get_mut(id) {
            *leased = false;
        }
    }
}

/// The application-owned singleton the CRUD tools and the dispatcher schedule share
/// (`export { scheduleStore }` in eve's example).
pub fn schedule_store() -> &'static Arc<InMemoryScheduleStore> {
    static STORE: OnceLock<Arc<InMemoryScheduleStore>> = OnceLock::new();
    STORE.get_or_init(|| Arc::new(InMemoryScheduleStore::default()))
}

/// `agent/tools/create_schedule.rs`. Each tool gets its own module, matching one file per
/// authored tool — `#[adam::tool]` generates one `__adam_default()` per module.
pub mod create_schedule_tool {
    use super::*;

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
}

/// `agent/tools/list_schedules.rs`.
pub mod list_schedules_tool {
    use super::*;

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
}

/// `agent/tools/update_schedule.rs`.
pub mod update_schedule_tool {
    use super::*;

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
        schedule_store()
            .update(&owner, &input.id, input.enabled)
            .await
    }
}

/// `agent/tools/delete_schedule.rs`: destructive, so it always requires approval
/// (`approval = "always"`, the same built-in policy [`Approval::always`] returns).
pub mod delete_schedule_tool {
    use super::*;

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
}

/// A proactive target with a `{ channel_id }` shape, standing in for a real platform channel
/// (Slack, in eve's example) — any channel that implements `receive` works the same way.
fn proactive_target_channel() -> adam::channel::compiled_channel::Channel {
    adam::channel::define_channel::define_channel(
        adam::channel::define_channel::ChannelDefinition::<()>::new(Vec::new()),
    )
}

/// `agent/schedules/dynamic.rs`: the only authored schedule. It looks up due application-managed
/// rows and hands each one to the target channel as a proactive session, mirroring eve's
/// `to(slack, { channelId }).send(...)`.
pub mod dynamic_schedule {
    use super::*;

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
}

#[cfg(test)]
mod tests {
    use adam::Export;

    use super::*;

    fn user_ctx_with_tenant(tenant_id: &str) -> adam_protocol::SessionAuthContext {
        adam_protocol::SessionAuthContext {
            attributes: std::collections::BTreeMap::from([(
                "tenantId".to_string(),
                AuthAttributeValue::One(tenant_id.to_string()),
            )]),
            authenticator: "app".into(),
            issuer: None,
            principal_id: "user_1".into(),
            principal_type: "user".into(),
            subject: None,
        }
    }

    #[tokio::test]
    async fn store_scopes_crud_to_the_owning_tenant() {
        let store = InMemoryScheduleStore::default();
        let owner_a = ScheduleOwner {
            tenant_id: "tenant-a".into(),
            user_id: "user_1".into(),
            auth: user_ctx_with_tenant("tenant-a"),
        };
        let owner_b = ScheduleOwner {
            tenant_id: "tenant-b".into(),
            user_id: "user_2".into(),
            auth: user_ctx_with_tenant("tenant-b"),
        };

        let row = store
            .create(
                &owner_a,
                "check inbox".into(),
                "C1".into(),
                "2026-01-01T00:00:00Z".into(),
                None,
            )
            .await
            .unwrap();

        assert!(store.list(&owner_b).await.unwrap().is_empty());
        assert_eq!(store.list(&owner_a).await.unwrap().len(), 1);
        assert!(!store.delete(&owner_b, &row.id).await.unwrap());
        assert!(store.delete(&owner_a, &row.id).await.unwrap());
    }

    #[tokio::test]
    async fn claim_due_leases_rows_until_complete_or_release() {
        let store = InMemoryScheduleStore::default();
        let owner = ScheduleOwner {
            tenant_id: "tenant-a".into(),
            user_id: "user_1".into(),
            auth: user_ctx_with_tenant("tenant-a"),
        };
        store
            .create(
                &owner,
                "p".into(),
                "C1".into(),
                "2026-01-01T00:00:00Z".into(),
                Some(5),
            )
            .await
            .unwrap();

        let claimed = store.claim_due(10).await;
        assert_eq!(claimed.len(), 1);
        // A second tick before completion claims nothing: the row is leased.
        assert!(store.claim_due(10).await.is_empty());

        store.release(&claimed[0].id).await;
        assert_eq!(store.claim_due(10).await.len(), 1);
    }

    #[test]
    fn dynamic_schedule_builds_a_schedule_export() {
        assert!(matches!(
            super::dynamic_schedule::__adam_default(),
            Export::Schedule(_)
        ));
    }

    #[test]
    fn crud_tools_build_tool_exports() {
        assert!(matches!(
            super::create_schedule_tool::__adam_default(),
            Export::Tool(_)
        ));
        assert!(matches!(
            super::list_schedules_tool::__adam_default(),
            Export::Tool(_)
        ));
        assert!(matches!(
            super::update_schedule_tool::__adam_default(),
            Export::Tool(_)
        ));
        assert!(matches!(
            super::delete_schedule_tool::__adam_default(),
            Export::Tool(_)
        ));
    }
}
