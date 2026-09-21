use adam::approval::{Approval, ApprovalContext, ApprovalStatus};
use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// Any short note describing the heartbeat.
    pub note: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub ok: bool,
    pub note: String,
    pub token: String,
}

/// Only the cron dispatcher's own app-runtime auth skips the approval prompt (mirrors eve's
/// `session.auth.current.authenticator === "app" && principalId === "eve:app" && principalType
/// === "runtime"`); anything else (an interactive user, direct HTTP) requires user approval.
fn heartbeat_approval() -> Approval {
    Approval::Policy(std::sync::Arc::new(|ctx: ApprovalContext| {
        Box::pin(async move {
            let not_applicable = ctx
                .session
                .session()
                .auth
                .current
                .as_ref()
                .is_some_and(|auth| {
                    auth.authenticator == "app"
                        && auth.principal_id == "eve:app"
                        && auth.principal_type == "runtime"
                });
            Ok(if not_applicable {
                ApprovalStatus::NotApplicable
            } else {
                ApprovalStatus::UserApproval
            })
        })
    }))
}

/// Tool the `heartbeat` schedule instructs the agent to call when the cron fires. It returns a
/// deterministic token so the schedule-dispatch eval can prove, by scanning the dispatched
/// session's stream, that the cron path actually started a session and ran the agent.
#[adam::tool(approval = heartbeat_approval())]
pub async fn record_heartbeat(
    input: Input,
    _ctx: &dyn ToolContext,
) -> Result<Output, anyhow::Error> {
    Ok(Output {
        ok: true,
        note: input.note,
        token: "schedule-heartbeat-ok-P2N".to_string(),
    })
}
