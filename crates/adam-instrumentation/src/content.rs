//! Directional content projection over [`InstrumentationEvent`] (`instrumentation/content.ts`).

use adam_protocol::instrumentation::InstrumentationDecision;

use crate::lifecycle::{InstrumentationActionOutput, InstrumentationEvent};

/// Returns an event projection with conversation content removed in both directions.
pub fn without_instrumentation_content(event: InstrumentationEvent) -> InstrumentationEvent {
    with_instrumentation_decision(
        event,
        RecordDecision {
            record_inputs: false,
            record_outputs: false,
        },
    )
}

/// The `Record` half of [`InstrumentationDecision`]: what [`with_instrumentation_decision`] needs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordDecision {
    pub record_inputs: bool,
    pub record_outputs: bool,
}

impl TryFrom<InstrumentationDecision> for RecordDecision {
    type Error = ();

    fn try_from(value: InstrumentationDecision) -> Result<Self, Self::Error> {
        match value {
            InstrumentationDecision::Record {
                record_inputs,
                record_outputs,
            } => Ok(RecordDecision {
                record_inputs,
                record_outputs,
            }),
            InstrumentationDecision::Drop => Err(()),
        }
    }
}

/// Projects lifecycle content by direction.
///
/// Inputs are data entering the agent: delivery/action/tool/model starts and a resolved user's
/// response. Outputs are data produced by the agent: requests for user input, action/tool/model
/// terminals, provider metadata, and errors. Raw tool/action failures require both input and
/// output capture because their messages, causes, or structured values may echo arguments.
pub fn with_instrumentation_decision(
    event: InstrumentationEvent,
    decision: RecordDecision,
) -> InstrumentationEvent {
    use InstrumentationEvent::*;
    match event {
        SessionStarted(mut e) => {
            if !decision.record_inputs {
                e.title = None;
            }
            SessionStarted(e)
        }
        ChannelDeliveryStarted(mut e) => {
            if !decision.record_inputs {
                e.input = None;
            }
            ChannelDeliveryStarted(e)
        }
        ActionStarted(mut e) => {
            if !decision.record_inputs {
                e.input = None;
            }
            ActionStarted(e)
        }
        ActionCompleted(mut e) => {
            e.output = project_action_output(e.output, decision);
            ActionCompleted(e)
        }
        InputRequested(mut e) => {
            if !decision.record_outputs {
                e.request = None;
            }
            InputRequested(e)
        }
        InputResolved(mut e) => {
            if !decision.record_outputs {
                e.error = None;
            }
            if !decision.record_inputs {
                e.response = None;
            }
            InputResolved(e)
        }
        ToolCallStarted(mut e) => {
            if !decision.record_inputs {
                e.input = None;
            }
            ToolCallStarted(e)
        }
        ToolCallCompleted(mut e) => {
            e.output = project_action_output(e.output, decision);
            ToolCallCompleted(e)
        }
        ModelCallStarted(mut e) => {
            if !decision.record_inputs {
                e.input = None;
            }
            ModelCallStarted(e)
        }
        ModelCallCompleted(mut e) => {
            if !decision.record_outputs {
                e.content = None;
            }
            ModelCallCompleted(e)
        }
        MemoryOperationCompleted(mut e) => {
            if !decision.record_inputs {
                e.output_records = None;
            }
            MemoryOperationCompleted(e)
        }
        StepAttemptMetadata(mut e) => {
            if !decision.record_outputs {
                e.provider_metadata = structural_provider_metadata(&e.provider_metadata);
            }
            StepAttemptMetadata(e)
        }
        ActionFailed(mut e) => {
            e.error = project_tool_error(e.error, decision);
            ActionFailed(e)
        }
        ModelCallFailed(mut e) => {
            if !decision.record_outputs {
                e.error = None;
            }
            ModelCallFailed(e)
        }
        MemoryOperationFailed(mut e) => {
            if !decision.record_outputs {
                e.error = None;
            }
            MemoryOperationFailed(e)
        }
        SessionFailed(mut e) => {
            if !decision.record_outputs {
                e.error = None;
            }
            SessionFailed(e)
        }
        StepAttemptFailed(mut e) => {
            if !decision.record_outputs {
                e.error = None;
            }
            StepAttemptFailed(e)
        }
        ToolCallFailed(mut e) => {
            e.error = project_tool_error(e.error, decision);
            ToolCallFailed(e)
        }
        TurnFailed(mut e) => {
            if !decision.record_outputs {
                e.error = None;
            }
            TurnFailed(e)
        }
        ChannelDeliveryCancelled(mut e) => {
            if !decision.record_outputs {
                e.error = None;
            }
            ChannelDeliveryCancelled(e)
        }
        ChannelDeliveryCompleted(mut e) => {
            if !decision.record_outputs {
                e.error = None;
            }
            ChannelDeliveryCompleted(e)
        }
        ChannelDeliveryFailed(mut e) => {
            if !decision.record_outputs {
                e.error = None;
            }
            ChannelDeliveryFailed(e)
        }
        other => other,
    }
}

fn project_action_output(
    output: InstrumentationActionOutput,
    decision: RecordDecision,
) -> InstrumentationActionOutput {
    match output {
        InstrumentationActionOutput::Result { output } => InstrumentationActionOutput::Result {
            output: if decision.record_outputs {
                output
            } else {
                None
            },
        },
        InstrumentationActionOutput::Error { error } => InstrumentationActionOutput::Error {
            error: project_tool_error(error, decision),
        },
    }
}

fn project_tool_error(
    error: Option<serde_json::Value>,
    decision: RecordDecision,
) -> Option<serde_json::Value> {
    if !decision.record_outputs {
        None
    } else if !decision.record_inputs {
        error.map(|_| serde_json::json!({ "message": "Tool execution failed." }))
    } else {
        error
    }
}

/// Provider metadata fields that describe cost/identity rather than content.
pub fn structural_provider_metadata(
    metadata: &serde_json::Map<String, serde_json::Value>,
) -> serde_json::Map<String, serde_json::Value> {
    let mut result = serde_json::Map::new();
    let Some(gateway) = metadata.get("gateway").and_then(|v| v.as_object()) else {
        return result;
    };
    let mut structural = serde_json::Map::new();
    for key in ["cost", "generationId"] {
        if let Some(value) = gateway.get(key)
            && (value.is_string() || value.is_number())
        {
            structural.insert(key.to_string(), value.clone());
        }
    }
    if !structural.is_empty() {
        result.insert("gateway".to_string(), serde_json::Value::Object(structural));
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lifecycle::{
        InstrumentationActionCompletedEvent, InstrumentationAttemptScope,
        InstrumentationModelCallStartedEvent, InstrumentationModelRef,
    };

    fn scope() -> InstrumentationAttemptScope {
        InstrumentationAttemptScope {
            channel_audience: None,
            attempt_id: "a1".into(),
            attempt_index: 0,
            function_id: None,
            root_session_id: None,
            session_id: "s1".into(),
            step_index: 0,
            turn_id: "t1".into(),
        }
    }

    #[test]
    fn drops_model_input_when_not_recording_inputs() {
        let event = InstrumentationEvent::ModelCallStarted(InstrumentationModelCallStartedEvent {
            idempotency_key: "k".into(),
            input: Some(crate::lifecycle::InstrumentationModelInput {
                instructions: None,
                messages: vec![],
            }),
            model: InstrumentationModelRef {
                model_id: "gpt".into(),
                provider: "openai".into(),
            },
            runtime_context: None,
            scope: scope(),
        });
        let projected = with_instrumentation_decision(
            event,
            RecordDecision {
                record_inputs: false,
                record_outputs: true,
            },
        );
        match projected {
            InstrumentationEvent::ModelCallStarted(e) => assert!(e.input.is_none()),
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn action_completed_output_collapses_to_its_type_only() {
        let event = InstrumentationEvent::ActionCompleted(InstrumentationActionCompletedEvent {
            accepted_at_ms: None,
            idempotency_key: "k".into(),
            outcome: crate::lifecycle::InstrumentationActionCompletedOutcome::Completed,
            output: InstrumentationActionOutput::Result {
                output: Some(serde_json::json!({"secret": true})),
            },
            scope: scope(),
            usage: None,
        });
        let projected = without_instrumentation_content(event);
        match projected {
            InstrumentationEvent::ActionCompleted(e) => {
                assert_eq!(
                    e.output,
                    InstrumentationActionOutput::Result { output: None }
                )
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn structural_provider_metadata_keeps_only_cost_and_generation_id() {
        let metadata = serde_json::json!({
            "gateway": { "cost": "0.01", "generationId": "gen-1", "raw": "secret" },
            "other": "dropped",
        });
        let result = structural_provider_metadata(metadata.as_object().unwrap());
        assert_eq!(
            result,
            serde_json::json!({"gateway": {"cost": "0.01", "generationId": "gen-1"}})
                .as_object()
                .unwrap()
                .clone()
        );
    }

    #[test]
    fn structural_provider_metadata_empty_when_no_gateway() {
        let metadata = serde_json::json!({"other": "value"});
        let result = structural_provider_metadata(metadata.as_object().unwrap());
        assert!(result.is_empty());
    }
}
