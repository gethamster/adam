use adam::prelude::*;

use crate::support::lifecycle::{self, AUTH_SNAPSHOT_MARKER, LifecycleEventKind, LifecycleMarker};

/// `z.enum(["A", "B", AUTH_SNAPSHOT_MARKER])` (`Exclude<LifecycleMarker, "parent">`).
#[derive(Debug, Clone, Copy, Deserialize, Serialize, JsonSchema)]
pub enum MarkerInput {
    A,
    B,
    #[serde(rename = "auth-snapshot")]
    AuthSnapshot,
}

impl MarkerInput {
    fn as_str(self) -> &'static str {
        match self {
            Self::A => "A",
            Self::B => "B",
            Self::AuthSnapshot => AUTH_SNAPSHOT_MARKER,
        }
    }

    fn as_lifecycle_marker(self) -> LifecycleMarker {
        match self {
            Self::A => LifecycleMarker::A,
            Self::B => LifecycleMarker::B,
            Self::AuthSnapshot => LifecycleMarker::AuthSnapshot,
        }
    }
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Input {
    pub key: String,
    pub marker: MarkerInput,
    pub child: bool,
    #[serde(default)]
    pub delayed_auth_child: Option<bool>,
}

/// Coordinate independently released background work for lifecycle checks
/// (`agent/tools/lifecycle_task.ts`). See `crate::support::lifecycle` for the durability gap vs.
/// eve's real workflow-run-backed hook this in-process gate substitutes.
#[adam::workflow_tool(background)]
pub async fn lifecycle_task(
    input: Input,
    ctx: &dyn WorkflowToolContext,
) -> Result<String, anyhow::Error> {
    let marker = input.marker.as_lifecycle_marker();
    let session = ctx.session();
    let parent_session_id = session.id.clone();
    let turn_id = session.turn.id.clone();

    lifecycle::publish_lifecycle_control(
        &input.key,
        lifecycle::LifecycleControlEvent {
            kind: LifecycleEventKind::Owner,
            marker,
            run_id: parent_session_id.clone(),
            session_id: parent_session_id.clone(),
            turn_id: turn_id.clone(),
            token: None,
        },
    );

    if input.delayed_auth_child == Some(true) {
        lifecycle::lifecycle_gate(&input.key, marker, &parent_session_id, &parent_session_id, &turn_id)
            .await;
        lifecycle::record_settlement(&input.key, marker);
        ctx.agent(
            "auth-snapshot-worker",
            adam::AgentInput {
                agent_id: None,
                message: adam::UserContent::Text("Call snapshot_whoami exactly once.".to_string()),
                output_schema: None,
            },
        )
        .await?;
    } else if input.child {
        let result = ctx
            .agent(
                "lifecycle-worker",
                adam::AgentInput {
                    agent_id: None,
                    message: adam::UserContent::Text(
                        adam::serde_json::json!({
                            "parentSessionId": parent_session_id,
                            "key": input.key,
                            "marker": input.marker.as_str(),
                        })
                        .to_string(),
                    ),
                    output_schema: None,
                },
            )
            .await;
        match result {
            Ok(_) => anyhow::bail!("Bob's terminal model rejection was not observed."),
            Err(error) => {
                let text = error.to_string();
                if !text.contains("SUBAGENT_EXECUTION_FAILED")
                    || !text.contains("LIFECYCLE-TERMINAL-REJECTION")
                {
                    return Err(error.into());
                }
            }
        }
        lifecycle::record_settlement(&input.key, marker);
    } else {
        lifecycle::lifecycle_gate(&input.key, marker, &parent_session_id, &parent_session_id, &turn_id)
            .await;
        lifecycle::record_settlement(&input.key, marker);
    }

    Ok(format!("LIFECYCLE:{}", input.marker.as_str()))
}
