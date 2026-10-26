//! Durable parent observations for Eve #3565's authored hook audit.

use std::sync::OnceLock;

use adam::HookContext;
use adam::context::{StateHandle, define_state};
use adam_protocol::{StreamEvent, StreamEventBody};
use serde::{Deserialize, Serialize};

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentHookObservation {
    subscriber: String,
    #[serde(rename = "type")]
    event_type: String,
    call_id: String,
    session_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    output: Option<String>,
}

pub fn audit() -> &'static StateHandle<Vec<SubagentHookObservation>> {
    static AUDIT: OnceLock<StateHandle<Vec<SubagentHookObservation>>> = OnceLock::new();
    AUDIT.get_or_init(|| {
        define_state("workflow-fixture.subagent-hook-audit", Vec::new)
            .expect("the fixed fixture state name is valid")
    })
}

pub fn record(subscriber: &str, event: StreamEvent, ctx: HookContext) -> Result<(), anyhow::Error> {
    let session_id = ctx.session.session().id.clone();
    let (event_type, call_id, output) = match event.body {
        StreamEventBody::SubagentCalled(data) => {
            anyhow::ensure!(
                session_id == data.session_id,
                "Subagent hook received a different parent session."
            );
            ("subagent.called", data.call_id, None)
        }
        StreamEventBody::SubagentCompleted(data) => {
            ("subagent.completed", data.call_id, Some(data.output))
        }
        _ => return Ok(()),
    };
    let observation = SubagentHookObservation {
        subscriber: subscriber.to_string(),
        event_type: event_type.to_string(),
        call_id,
        session_id,
        output,
    };
    audit().update(|observations| {
        observations
            .into_iter()
            .chain(std::iter::once(observation))
            .collect()
    })?;
    Ok(())
}
