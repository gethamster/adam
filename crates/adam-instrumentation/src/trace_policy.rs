//! Per-provider trace admission and directional content policy (`shared/trace-policy.ts`).

use std::sync::Arc;

use adam_protocol::conversation::{
    ConversationChannel, ConversationContext, ConversationEnvironment, unknown_conversation_context,
};
use adam_protocol::instrumentation::{
    DROP_INSTRUMENTATION, InstrumentationContentContext, InstrumentationDecision,
    should_capture_instrumentation_content,
};
use adam_protocol::{ChannelAudience, RunMode};

/// `{ agentName } & ConversationContext`: everything a trace policy may read
/// (`TraceCaptureContext`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceCaptureContext {
    pub agent_name: String,
    pub audience: ChannelAudience,
    pub channel: ConversationChannel,
    pub environment: ConversationEnvironment,
    pub mode: RunMode,
    pub principal_type: String,
}

impl TraceCaptureContext {
    /// `{ agentName, ...conversation }`.
    pub fn new(agent_name: impl Into<String>, conversation: &ConversationContext) -> Self {
        Self {
            agent_name: agent_name.into(),
            audience: conversation.audience,
            channel: conversation.channel.clone(),
            environment: conversation.environment,
            mode: conversation.mode,
            principal_type: conversation.principal_type.clone(),
        }
    }
}

/// An unnamed agent over eve's legacy-session projection (`unknownConversationContext`); call
/// sites that only know part of the conversation override the fields they have.
impl Default for TraceCaptureContext {
    fn default() -> Self {
        Self::new("", &unknown_conversation_context())
    }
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
            // eve's `try { onError?.(error) } catch {}`: a panicking reporter must not stop this
            // trace from failing closed.
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| on_error(&error)));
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
            ..Default::default()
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

/// Ports of eve `tracing/sampled-trace.test.ts` ("resolveTracePolicyDecision").
#[cfg(test)]
mod eve_ports {
    use super::*;

    fn content_context(
        audience: ChannelAudience,
        environment: ConversationEnvironment,
    ) -> TraceCaptureContext {
        TraceCaptureContext {
            agent_name: "weather".into(),
            audience,
            environment,
            ..Default::default()
        }
    }
    fn record(content_in: bool, content_out: bool) -> InstrumentationDecision {
        InstrumentationDecision::Record {
            record_inputs: content_in,
            record_outputs: content_out,
        }
    }
    fn ceilings() -> [(ChannelAudience, ConversationEnvironment, bool); 5] {
        [
            (
                ChannelAudience::Public,
                ConversationEnvironment::Production,
                true,
            ),
            (
                ChannelAudience::Private,
                ConversationEnvironment::Production,
                false,
            ),
            (
                ChannelAudience::Unknown,
                ConversationEnvironment::Production,
                false,
            ),
            (
                ChannelAudience::Unknown,
                ConversationEnvironment::Development,
                true,
            ),
            (
                ChannelAudience::Unknown,
                ConversationEnvironment::Preview,
                false,
            ),
        ]
    }

    #[test]
    fn normalizes_the_explicit_emit_decision() {
        let private = content_context(
            ChannelAudience::Private,
            ConversationEnvironment::Production,
        );
        assert_eq!(
            resolve_trace_policy_decision(TracePolicyDecision::Drop, &private),
            DROP_INSTRUMENTATION
        );
        for (inputs, outputs) in [(false, false), (true, false), (false, true), (true, true)] {
            assert_eq!(
                resolve_trace_policy_decision(
                    TracePolicyDecision::Emit {
                        record_inputs: inputs,
                        record_outputs: outputs
                    },
                    &private
                ),
                record(inputs, outputs)
            );
        }
    }

    #[test]
    fn maps_false_to_the_legacy_drop_behavior() {
        let public = content_context(ChannelAudience::Public, ConversationEnvironment::Production);
        assert_eq!(
            resolve_trace_policy_decision(TracePolicyDecision::from(false), &public),
            DROP_INSTRUMENTATION
        );
    }

    #[test]
    fn maps_true_through_the_content_ceiling() {
        for (audience, environment, content) in ceilings() {
            assert_eq!(
                resolve_trace_policy_decision(
                    TracePolicyDecision::from(true),
                    &content_context(audience, environment)
                ),
                record(content, content),
                "{audience:?} {environment:?}"
            );
        }
    }

    #[test]
    fn preserves_unknown_development_content_for_a_legacy_true_decision() {
        assert_eq!(
            resolve_trace_policy_decision(
                TracePolicyDecision::from(true),
                &content_context(
                    ChannelAudience::Unknown,
                    ConversationEnvironment::Development
                )
            ),
            record(true, true)
        );
    }

    #[test]
    fn fails_closed_when_the_policy_throws() {
        let policy: TraceCapturePolicy = Arc::new(|_| Err("boom".to_string()));
        assert_eq!(
            resolve_trace_policy(
                Some(&policy),
                &content_context(ChannelAudience::Public, ConversationEnvironment::Production),
                |_| {}
            ),
            DROP_INSTRUMENTATION
        );
    }

    /// "fails closed when policy error reporting also throws": a panicking `on_error` must not
    /// stop this trace from failing closed, matching eve's `try { onError?.(error) } catch {}`.
    #[test]
    fn fails_closed_when_policy_error_reporting_also_throws() {
        let policy: TraceCapturePolicy = Arc::new(|_| Err("policy failed".to_string()));
        let decision = resolve_trace_policy(
            Some(&policy),
            &content_context(ChannelAudience::Public, ConversationEnvironment::Production),
            |_| panic!("reporting failed"),
        );
        assert_eq!(decision, DROP_INSTRUMENTATION);
    }

    #[test]
    fn emits_the_default_trace_with_the_expected_content() {
        for (audience, environment, content) in ceilings() {
            assert_eq!(
                resolve_trace_policy(None, &content_context(audience, environment), |_| {
                    panic!("no error expected")
                }),
                record(content, content),
                "{audience:?} {environment:?}"
            );
        }
    }
}
