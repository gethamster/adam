//! Applies a resolved trace decision to one event (`instrumentation/content-policy.ts`).

use adam_protocol::instrumentation::{
    InstrumentationContentContext, InstrumentationDecision, apply_audience_ceiling,
};

use crate::content::{
    RecordDecision, with_instrumentation_decision, without_instrumentation_content,
};
use crate::lifecycle::InstrumentationEvent;

#[derive(Clone, Copy, Debug, Default)]
pub struct InstrumentationEventForTraceDecisionOptions {
    /// Defaults to `true`: apply the per-delivery audience ceiling over `decision`.
    pub apply_audience_ceiling: Option<bool>,
}

/// Applies OpenTelemetry's trace content ceiling to one OTel provider event.
pub fn instrumentation_event_for_trace_decision(
    event: InstrumentationEvent,
    decision: InstrumentationDecision,
    content: InstrumentationContentContext,
    options: InstrumentationEventForTraceDecisionOptions,
) -> InstrumentationEvent {
    let effective = if options.apply_audience_ceiling == Some(false) {
        decision
    } else {
        apply_audience_ceiling(decision, content)
    };
    match RecordDecision::try_from(effective) {
        Ok(record) => with_instrumentation_decision(event, record),
        Err(()) => without_instrumentation_content(event),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lifecycle::{InstrumentationAttemptScope, InstrumentationToolCallStartedEvent};
    use adam_protocol::ChannelAudience;
    use adam_protocol::conversation::ConversationEnvironment;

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
    fn private_audience_ceiling_drops_content_even_when_decision_records() {
        let event = InstrumentationEvent::ToolCallStarted(InstrumentationToolCallStartedEvent {
            call_id: "c1".into(),
            idempotency_key: "k".into(),
            input: Some(serde_json::json!({"secret": true})),
            scope: scope(),
            tool_name: "t".into(),
        });
        let projected = instrumentation_event_for_trace_decision(
            event,
            InstrumentationDecision::Record {
                record_inputs: true,
                record_outputs: true,
            },
            InstrumentationContentContext {
                audience: ChannelAudience::Private,
                environment: ConversationEnvironment::Production,
            },
            InstrumentationEventForTraceDecisionOptions::default(),
        );
        match projected {
            InstrumentationEvent::ToolCallStarted(e) => assert!(e.input.is_none()),
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn opting_out_of_audience_ceiling_keeps_the_raw_decision() {
        let event = InstrumentationEvent::ToolCallStarted(InstrumentationToolCallStartedEvent {
            call_id: "c1".into(),
            idempotency_key: "k".into(),
            input: Some(serde_json::json!({"secret": true})),
            scope: scope(),
            tool_name: "t".into(),
        });
        let projected = instrumentation_event_for_trace_decision(
            event,
            InstrumentationDecision::Record {
                record_inputs: true,
                record_outputs: true,
            },
            InstrumentationContentContext {
                audience: ChannelAudience::Private,
                environment: ConversationEnvironment::Production,
            },
            InstrumentationEventForTraceDecisionOptions {
                apply_audience_ceiling: Some(false),
            },
        );
        match projected {
            InstrumentationEvent::ToolCallStarted(e) => assert!(e.input.is_some()),
            _ => panic!("wrong variant"),
        }
    }
}
