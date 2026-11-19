//! Instrumentation decisions and forwarded trace policy (`shared/instrumentation-decision.ts`,
//! `shared/forwarded-trace-policy.ts`, `shared/instrumentation-content.ts`).

use serde::{Deserialize, Serialize};

use crate::channel_audience::ChannelAudience;
use crate::conversation::ConversationEnvironment;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "lowercase")]
pub enum InstrumentationDecision {
    Drop,
    Record {
        #[serde(rename = "recordInputs")]
        record_inputs: bool,
        #[serde(rename = "recordOutputs")]
        record_outputs: bool,
    },
}

pub const DROP_INSTRUMENTATION: InstrumentationDecision = InstrumentationDecision::Drop;

/// Reads durable decision state, treating malformed persisted values as drop.
pub fn read_instrumentation_decision(
    value: Option<&serde_json::Value>,
) -> Option<InstrumentationDecision> {
    let value = value?;
    let Some(object) = value.as_object() else {
        return Some(DROP_INSTRUMENTATION);
    };
    match object.get("action").and_then(serde_json::Value::as_str) {
        Some("drop") => Some(DROP_INSTRUMENTATION),
        Some("record") => match (
            object
                .get("recordInputs")
                .and_then(serde_json::Value::as_bool),
            object
                .get("recordOutputs")
                .and_then(serde_json::Value::as_bool),
        ) {
            (Some(record_inputs), Some(record_outputs)) => Some(InstrumentationDecision::Record {
                record_inputs,
                record_outputs,
            }),
            _ => Some(DROP_INSTRUMENTATION),
        },
        _ => Some(DROP_INSTRUMENTATION),
    }
}

pub fn intersect_instrumentation_decisions(
    left: InstrumentationDecision,
    right: InstrumentationDecision,
) -> InstrumentationDecision {
    match (left, right) {
        (
            InstrumentationDecision::Record {
                record_inputs: li,
                record_outputs: lo,
            },
            InstrumentationDecision::Record {
                record_inputs: ri,
                record_outputs: ro,
            },
        ) => InstrumentationDecision::Record {
            record_inputs: li && ri,
            record_outputs: lo && ro,
        },
        _ => DROP_INSTRUMENTATION,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TraceContentCeiling {
    pub record_inputs: bool,
    pub record_outputs: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ForwardedTraceAssertion {
    pub ceiling: TraceContentCeiling,
    pub origin_audience: ChannelAudience,
}

pub const FAIL_CLOSED_FORWARDED_TRACE_ASSERTION: ForwardedTraceAssertion =
    ForwardedTraceAssertion {
        ceiling: TraceContentCeiling {
            record_inputs: false,
            record_outputs: false,
        },
        origin_audience: ChannelAudience::Unknown,
    };

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResolvedForwardedTraceState {
    pub decision: Option<InstrumentationDecision>,
    pub forwarded_trace_policy: Option<ForwardedTraceAssertion>,
    pub trace_flags: u32,
}

/// Untrusted seed state read from durable context (`ForwardedTraceSeedState`).
///
/// `forwarded_trace_policy` distinguishes "field absent" (`None`) from "field present with any
/// value" (`Some(value)`), mirroring eve's `hasOwnProperty` check.
#[derive(Clone, Debug, Default)]
pub struct ForwardedTraceSeedState {
    pub decision: Option<serde_json::Value>,
    pub forwarded_trace_policy: Option<serde_json::Value>,
    pub trace_flags: u32,
}

pub fn decision_to_trace_content_ceiling(
    value: Option<&serde_json::Value>,
) -> Option<TraceContentCeiling> {
    match read_instrumentation_decision(value)? {
        InstrumentationDecision::Record {
            record_inputs,
            record_outputs,
        } => Some(TraceContentCeiling {
            record_inputs,
            record_outputs,
        }),
        InstrumentationDecision::Drop => None,
    }
}

pub fn trace_content_ceiling_to_decision(ceiling: TraceContentCeiling) -> InstrumentationDecision {
    InstrumentationDecision::Record {
        record_inputs: ceiling.record_inputs,
        record_outputs: ceiling.record_outputs,
    }
}

pub fn format_trace_content_ceiling(ceiling: TraceContentCeiling) -> String {
    format!(
        "i{}o{}",
        u8::from(ceiling.record_inputs),
        u8::from(ceiling.record_outputs)
    )
}

/// The audience/environment default, which a forwarded ceiling can only narrow.
pub fn default_content_capture(
    context: InstrumentationContentContext,
    ceiling: Option<TraceContentCeiling>,
) -> TraceContentCeiling {
    let content = should_capture_instrumentation_content(context);
    TraceContentCeiling {
        record_inputs: content && ceiling.is_none_or(|ceiling| ceiling.record_inputs),
        record_outputs: content && ceiling.is_none_or(|ceiling| ceiling.record_outputs),
    }
}

/// Serde `deserialize_with` for a durable `decision` field: [`read_instrumentation_decision`]
/// over whatever JSON is present, so a malformed value reads as a drop rather than an error.
pub fn deserialize_durable_decision<'de, D>(
    deserializer: D,
) -> Result<Option<InstrumentationDecision>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = <serde_json::Value as serde::Deserialize>::deserialize(deserializer)?;
    Ok(read_instrumentation_decision(Some(&value)))
}

/// Serde `deserialize_with` for a durable `forwardedTracePolicy` field:
/// [`read_forwarded_trace_assertion`], so a malformed value reads as the fail-closed assertion.
pub fn deserialize_durable_forwarded_policy<'de, D>(
    deserializer: D,
) -> Result<Option<ForwardedTraceAssertion>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = <serde_json::Value as serde::Deserialize>::deserialize(deserializer)?;
    Ok(read_forwarded_trace_assertion(Some(&value)))
}

pub fn read_forwarded_trace_assertion(
    value: Option<&serde_json::Value>,
) -> Option<ForwardedTraceAssertion> {
    let value = value?;
    let Some(object) = value.as_object() else {
        return Some(FAIL_CLOSED_FORWARDED_TRACE_ASSERTION);
    };
    let Some(ceiling) = object.get("ceiling").and_then(serde_json::Value::as_object) else {
        return Some(FAIL_CLOSED_FORWARDED_TRACE_ASSERTION);
    };
    let (Some(record_inputs), Some(record_outputs)) = (
        ceiling
            .get("recordInputs")
            .and_then(serde_json::Value::as_bool),
        ceiling
            .get("recordOutputs")
            .and_then(serde_json::Value::as_bool),
    ) else {
        return Some(FAIL_CLOSED_FORWARDED_TRACE_ASSERTION);
    };
    let Some(origin_audience) = object
        .get("originAudience")
        .and_then(serde_json::Value::as_str)
        .and_then(ChannelAudience::parse)
    else {
        return Some(FAIL_CLOSED_FORWARDED_TRACE_ASSERTION);
    };
    Some(ForwardedTraceAssertion {
        ceiling: TraceContentCeiling {
            record_inputs,
            record_outputs,
        },
        origin_audience,
    })
}

/// Resolves the coupled durable decision and assertion without allowing either to widen the other.
fn resolve_forwarded_trace_state(
    decision: Option<&serde_json::Value>,
    forwarded_trace_policy: Option<&serde_json::Value>,
    trace_flags: u32,
) -> ResolvedForwardedTraceState {
    let forwarded_trace_policy = read_forwarded_trace_assertion(forwarded_trace_policy);
    let mut decision = read_instrumentation_decision(decision);
    if let Some(policy) = forwarded_trace_policy {
        let ceiling = trace_content_ceiling_to_decision(policy.ceiling);
        decision = Some(match decision {
            None => DROP_INSTRUMENTATION,
            Some(d) => intersect_instrumentation_decisions(d, ceiling),
        });
    }
    let trace_flags = if decision == Some(InstrumentationDecision::Drop) {
        trace_flags & !1
    } else {
        trace_flags
    };
    ResolvedForwardedTraceState {
        decision,
        forwarded_trace_policy,
        trace_flags,
    }
}

pub fn resolve_forwarded_trace_seed(
    seed: Option<&ForwardedTraceSeedState>,
    fallback_policy: Option<&ForwardedTraceAssertion>,
) -> Option<ResolvedForwardedTraceState> {
    let seed = seed?;
    let fallback = fallback_policy.map(|p| serde_json::to_value(p).expect("assertion serializes"));
    let policy = match &seed.forwarded_trace_policy {
        Some(present) => Some(present),
        None => fallback.as_ref(),
    };
    Some(resolve_forwarded_trace_state(
        seed.decision.as_ref(),
        policy,
        seed.trace_flags,
    ))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InstrumentationContentContext {
    pub audience: ChannelAudience,
    pub environment: ConversationEnvironment,
}

/// Content is public evidence, or local debugging evidence in development.
pub fn should_capture_instrumentation_content(context: InstrumentationContentContext) -> bool {
    context.audience == ChannelAudience::Public
        || context.environment == ConversationEnvironment::Development
}

/// Per-delivery audience is a hard ceiling over the session-level trace decision.
pub fn apply_audience_ceiling(
    decision: InstrumentationDecision,
    context: InstrumentationContentContext,
) -> InstrumentationDecision {
    if decision == InstrumentationDecision::Drop || should_capture_instrumentation_content(context)
    {
        return decision;
    }
    InstrumentationDecision::Record {
        record_inputs: false,
        record_outputs: false,
    }
}

/// Applies a distinct live delivery audience without re-capping callback or origin delivery.
pub fn apply_live_delivery_audience_ceiling(
    decision: InstrumentationDecision,
    live_audience: ChannelAudience,
    forwarded_trace_policy: Option<&ForwardedTraceAssertion>,
    environment: ConversationEnvironment,
) -> InstrumentationDecision {
    match forwarded_trace_policy {
        Some(policy)
            if live_audience == ChannelAudience::Unknown
                || live_audience == policy.origin_audience =>
        {
            decision
        }
        _ => apply_audience_ceiling(
            decision,
            InstrumentationContentContext {
                audience: live_audience,
                environment,
            },
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// eve: "preserves absence and valid decisions". Also covers the `"drop"` action and a
    /// second `"record"` shape as extra coverage beyond eve's suite.
    #[test]
    fn preserves_absence_and_valid_decisions() {
        assert_eq!(read_instrumentation_decision(None), None);
        assert_eq!(
            read_instrumentation_decision(Some(&json!({
                "action": "record",
                "recordInputs": false,
                "recordOutputs": true,
            }))),
            Some(InstrumentationDecision::Record {
                record_inputs: false,
                record_outputs: true
            })
        );
        assert_eq!(
            read_instrumentation_decision(Some(&json!({"action": "drop"}))),
            Some(DROP_INSTRUMENTATION)
        );
        assert_eq!(
            read_instrumentation_decision(Some(
                &json!({"action": "record", "recordInputs": true, "recordOutputs": false})
            )),
            Some(InstrumentationDecision::Record {
                record_inputs: true,
                record_outputs: false
            })
        );
    }

    /// eve: "fails malformed durable state closed as drop" (`it.each` over eve's exact
    /// malformed-input triplet).
    #[test]
    fn fails_malformed_durable_state_closed_as_drop() {
        for value in [
            json!(null),
            json!({"action": "record", "recordInputs": "yes", "recordOutputs": true}),
            json!({"action": "unknown"}),
            // Extra coverage beyond eve's triplet, kept from the earlier
            // `reads_decisions_and_fails_closed`: a `record` with its flags absent (not just
            // mistyped) also fails closed, as eve's `typeof ... === "boolean"` guard does.
            json!({"action": "record"}),
        ] {
            assert_eq!(
                read_instrumentation_decision(Some(&value)),
                Some(DROP_INSTRUMENTATION),
                "{value}"
            );
        }
    }

    /// Extra coverage beyond eve's suite: `resolve_forwarded_trace_seed`'s fallback-policy
    /// substitution when the seed's `forwardedTracePolicy` field is absent.
    #[test]
    fn resolves_seed_state_using_fallback_policy_when_absent() {
        let seed = ForwardedTraceSeedState {
            decision: Some(
                json!({"action": "record", "recordInputs": true, "recordOutputs": true}),
            ),
            forwarded_trace_policy: None,
            trace_flags: 1,
        };
        let fallback = ForwardedTraceAssertion {
            ceiling: TraceContentCeiling {
                record_inputs: false,
                record_outputs: true,
            },
            origin_audience: ChannelAudience::Public,
        };
        let resolved = resolve_forwarded_trace_seed(Some(&seed), Some(&fallback)).unwrap();
        assert_eq!(
            resolved.decision,
            Some(InstrumentationDecision::Record {
                record_inputs: false,
                record_outputs: true
            })
        );
        assert_eq!(resolved.forwarded_trace_policy, Some(fallback));
        assert_eq!(resolved.trace_flags, 1);

        let dropped = ForwardedTraceSeedState {
            decision: None,
            forwarded_trace_policy: Some(json!("bad")),
            trace_flags: 1,
        };
        let resolved = resolve_forwarded_trace_seed(Some(&dropped), None).unwrap();
        assert_eq!(resolved.decision, Some(DROP_INSTRUMENTATION));
        assert_eq!(
            resolved.forwarded_trace_policy,
            Some(FAIL_CLOSED_FORWARDED_TRACE_ASSERTION)
        );
        assert_eq!(resolved.trace_flags, 0);
    }

    // Ports of eve's `shared/forwarded-trace-policy.test.ts`.
    mod forwarded_trace_policy_eve_ports {
        use super::*;

        /// eve: "distinguishes absence from malformed durable state"
        /// (`readForwardedTraceAssertion` describe block).
        #[test]
        fn distinguishes_absence_from_malformed_durable_state() {
            assert_eq!(read_forwarded_trace_assertion(None), None);
            assert_eq!(
                read_forwarded_trace_assertion(Some(&json!({"originAudience": "public"}))),
                Some(FAIL_CLOSED_FORWARDED_TRACE_ASSERTION)
            );
        }

        /// eve: "normalizes a valid assertion".
        #[test]
        fn normalizes_a_valid_assertion() {
            let value = json!({
                "ceiling": {"recordInputs": false, "recordOutputs": true},
                "originAudience": "private",
            });
            assert_eq!(
                read_forwarded_trace_assertion(Some(&value)),
                Some(ForwardedTraceAssertion {
                    ceiling: TraceContentCeiling {
                        record_inputs: false,
                        record_outputs: true,
                    },
                    origin_audience: ChannelAudience::Private,
                })
            );
        }

        /// eve: "rejects drop and malformed durable decisions"
        /// (`decisionToTraceContentCeiling` describe block).
        #[test]
        fn rejects_drop_and_malformed_durable_decisions() {
            assert_eq!(
                decision_to_trace_content_ceiling(Some(&json!({"action": "drop"}))),
                None
            );
            assert_eq!(
                decision_to_trace_content_ceiling(Some(&json!({
                    "action": "record",
                    "recordInputs": "yes",
                    "recordOutputs": true,
                }))),
                None
            );
        }

        /// eve: "intersects a malformed assertion's fail-closed ceiling with the decision"
        /// (`resolveForwardedTraceSeed` describe block).
        #[test]
        fn intersects_a_malformed_assertions_fail_closed_ceiling_with_the_decision() {
            let seed = ForwardedTraceSeedState {
                decision: Some(
                    json!({"action": "record", "recordInputs": true, "recordOutputs": true}),
                ),
                forwarded_trace_policy: Some(json!({"originAudience": "public"})),
                trace_flags: 1,
            };
            let resolved = resolve_forwarded_trace_seed(Some(&seed), None).unwrap();
            assert_eq!(
                resolved,
                ResolvedForwardedTraceState {
                    decision: Some(InstrumentationDecision::Record {
                        record_inputs: false,
                        record_outputs: false,
                    }),
                    forwarded_trace_policy: Some(FAIL_CLOSED_FORWARDED_TRACE_ASSERTION),
                    trace_flags: 1,
                }
            );
        }

        /// eve: "clears sampled flags for a malformed decision".
        #[test]
        fn clears_sampled_flags_for_a_malformed_decision() {
            let seed = ForwardedTraceSeedState {
                decision: Some(json!({
                    "action": "record",
                    "recordInputs": "yes",
                    "recordOutputs": true,
                })),
                forwarded_trace_policy: None,
                trace_flags: 1,
            };
            let resolved = resolve_forwarded_trace_seed(Some(&seed), None).unwrap();
            assert_eq!(
                resolved,
                ResolvedForwardedTraceState {
                    decision: Some(DROP_INSTRUMENTATION),
                    forwarded_trace_policy: None,
                    trace_flags: 0,
                }
            );
        }

        /// eve: "handles the %s delivery audience" (`applyLiveDeliveryAudienceCeiling`
        /// describe block, `it.each` over audience/policy/expected-content-recording).
        #[test]
        fn handles_the_delivery_audience() {
            let decision = InstrumentationDecision::Record {
                record_inputs: true,
                record_outputs: true,
            };
            let policy = ForwardedTraceAssertion {
                ceiling: TraceContentCeiling {
                    record_inputs: true,
                    record_outputs: true,
                },
                origin_audience: ChannelAudience::Public,
            };
            let cases = [
                (ChannelAudience::Unknown, Some(&policy), true),
                (ChannelAudience::Public, Some(&policy), true),
                (ChannelAudience::Private, Some(&policy), false),
                (ChannelAudience::Private, None, false),
            ];
            for (audience, forwarded_trace_policy, records_content) in cases {
                assert_eq!(
                    apply_live_delivery_audience_ceiling(
                        decision,
                        audience,
                        forwarded_trace_policy,
                        ConversationEnvironment::Production,
                    ),
                    InstrumentationDecision::Record {
                        record_inputs: records_content,
                        record_outputs: records_content,
                    },
                    "audience {audience:?}"
                );
            }
        }
    }
}

#[cfg(test)]
mod default_capture_tests {
    use super::*;

    #[test]
    fn forwarded_default_capture_only_narrows_each_audience_environment_direction() {
        for environment in [
            ConversationEnvironment::Development,
            ConversationEnvironment::Preview,
            ConversationEnvironment::Production,
        ] {
            for audience in [
                ChannelAudience::Public,
                ChannelAudience::Private,
                ChannelAudience::Unknown,
            ] {
                let context = InstrumentationContentContext {
                    audience,
                    environment,
                };
                let allowed = should_capture_instrumentation_content(context);
                for ceiling in [
                    None,
                    Some(TraceContentCeiling {
                        record_inputs: false,
                        record_outputs: false,
                    }),
                    Some(TraceContentCeiling {
                        record_inputs: false,
                        record_outputs: true,
                    }),
                    Some(TraceContentCeiling {
                        record_inputs: true,
                        record_outputs: false,
                    }),
                    Some(TraceContentCeiling {
                        record_inputs: true,
                        record_outputs: true,
                    }),
                ] {
                    let capture = default_content_capture(context, ceiling);
                    assert_eq!(
                        capture.record_inputs,
                        allowed && ceiling.is_none_or(|value| value.record_inputs)
                    );
                    assert_eq!(
                        capture.record_outputs,
                        allowed && ceiling.is_none_or(|value| value.record_outputs)
                    );
                }
            }
        }
    }
}
