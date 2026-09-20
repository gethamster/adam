//! Per-provider trace admission and directional content policy (`shared/trace-policy.ts`).

use std::sync::Arc;

use adam_protocol::ChannelAudience;
use adam_protocol::conversation::ConversationEnvironment;
use adam_protocol::instrumentation::{
    DROP_INSTRUMENTATION, InstrumentationContentContext, InstrumentationDecision,
    should_capture_instrumentation_content,
};

/// `{ agentName } & ConversationContext`, projected down to what a trace policy reads
/// (`TraceCaptureContext`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceCaptureContext {
    pub agent_name: String,
    pub audience: ChannelAudience,
    pub environment: ConversationEnvironment,
}

/// What a trace policy returns for one trace (`TracePolicyDecision | boolean`).
///
/// `AudienceAware` is eve's bare `true` shorthand: record both directions only when the trace's
/// audience/environment says content is public evidence. `Emit` is the explicit object form,
/// which always records exactly the directions it names, ignoring audience.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TracePolicyDecision {
    Drop,
    AudienceAware,
    Emit {
        record_inputs: bool,
        record_outputs: bool,
    },
}

impl From<bool> for TracePolicyDecision {
    fn from(value: bool) -> Self {
        if value {
            TracePolicyDecision::AudienceAware
        } else {
            TracePolicyDecision::Drop
        }
    }
}

/// Whether this provider receives events and which content directions they include. A thrown
/// error (an `Err` from the closure) disables this provider for the trace. The policy can run
/// again across durable steps, so it must be deterministic (`TraceCapturePolicy`).
pub type TraceCapturePolicy =
    Arc<dyn Fn(&TraceCaptureContext) -> Result<TracePolicyDecision, String> + Send + Sync>;

/// Resolves a provider's trace policy (or the default) into a durable instrumentation decision,
/// treating a thrown policy as "drop this trace for this provider".
pub fn resolve_trace_policy(
    policy: Option<&TraceCapturePolicy>,
    trace: &TraceCaptureContext,
    on_error: impl FnOnce(&str),
) -> InstrumentationDecision {
    let decision = match policy {
        None => Ok(TracePolicyDecision::AudienceAware),
        Some(policy) => policy(trace),
    };
    match decision {
        Ok(decision) => resolve_trace_policy_decision(decision, trace),
        Err(error) => {
            on_error(&error);
            DROP_INSTRUMENTATION
        }
    }
}

pub fn resolve_trace_policy_decision(
    decision: TracePolicyDecision,
    trace: &TraceCaptureContext,
) -> InstrumentationDecision {
    match decision {
        TracePolicyDecision::Drop => DROP_INSTRUMENTATION,
        TracePolicyDecision::AudienceAware => {
            let content = should_capture_instrumentation_content(InstrumentationContentContext {
                audience: trace.audience,
                environment: trace.environment,
            });
            InstrumentationDecision::Record {
                record_inputs: content,
                record_outputs: content,
            }
        }
        TracePolicyDecision::Emit {
            record_inputs,
            record_outputs,
        } => InstrumentationDecision::Record {
            record_inputs,
            record_outputs,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ctx(audience: ChannelAudience, environment: ConversationEnvironment) -> TraceCaptureContext {
        TraceCaptureContext {
            agent_name: "agent".into(),
            audience,
            environment,
        }
    }

    #[test]
    fn default_policy_records_public_audience() {
        let trace = ctx(ChannelAudience::Public, ConversationEnvironment::Production);
        let decision = resolve_trace_policy(None, &trace, |_| panic!("no error expected"));
        assert_eq!(
            decision,
            InstrumentationDecision::Record {
                record_inputs: true,
                record_outputs: true
            }
        );
    }

    #[test]
    fn default_policy_drops_content_for_private_production() {
        let trace = ctx(
            ChannelAudience::Private,
            ConversationEnvironment::Production,
        );
        let decision = resolve_trace_policy(None, &trace, |_| panic!("no error expected"));
        assert_eq!(
            decision,
            InstrumentationDecision::Record {
                record_inputs: false,
                record_outputs: false
            }
        );
    }

    #[test]
    fn development_environment_records_regardless_of_audience() {
        let trace = ctx(
            ChannelAudience::Private,
            ConversationEnvironment::Development,
        );
        let decision = resolve_trace_policy(None, &trace, |_| panic!("no error expected"));
        assert_eq!(
            decision,
            InstrumentationDecision::Record {
                record_inputs: true,
                record_outputs: true
            }
        );
    }

    #[test]
    fn erroring_policy_drops_the_trace_and_reports_once() {
        let policy: TraceCapturePolicy = Arc::new(|_trace| Err("boom".to_string()));
        let trace = ctx(ChannelAudience::Public, ConversationEnvironment::Production);
        let mut reported = None;
        let decision = resolve_trace_policy(Some(&policy), &trace, |error| {
            reported = Some(error.to_string())
        });
        assert_eq!(decision, DROP_INSTRUMENTATION);
        assert_eq!(reported.as_deref(), Some("boom"));
    }

    #[test]
    fn explicit_emit_decision_is_honored_verbatim_regardless_of_audience() {
        let policy: TraceCapturePolicy = Arc::new(|_trace| {
            Ok(TracePolicyDecision::Emit {
                record_inputs: true,
                record_outputs: false,
            })
        });
        let trace = ctx(
            ChannelAudience::Private,
            ConversationEnvironment::Production,
        );
        let decision = resolve_trace_policy(Some(&policy), &trace, |_| panic!("no error"));
        assert_eq!(
            decision,
            InstrumentationDecision::Record {
                record_inputs: true,
                record_outputs: false
            }
        );
    }

    #[test]
    fn explicit_false_drops() {
        let policy: TraceCapturePolicy = Arc::new(|_trace| Ok(TracePolicyDecision::from(false)));
        let trace = ctx(ChannelAudience::Public, ConversationEnvironment::Production);
        let decision = resolve_trace_policy(Some(&policy), &trace, |_| panic!("no error"));
        assert_eq!(decision, DROP_INSTRUMENTATION);
    }
}
