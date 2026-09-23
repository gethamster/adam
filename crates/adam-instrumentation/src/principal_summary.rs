//! Principal identity projected onto the trace (`instrumentation/principal-summary.ts`).

use adam_protocol::instrumentation::InstrumentationContentContext;
use adam_protocol::instrumentation::InstrumentationDecision;
use adam_protocol::instrumentation::should_capture_instrumentation_content;
use adam_protocol::session::SessionAuthContext;

use crate::lifecycle::{
    InstrumentationPrincipalSummary, InstrumentationPrincipalType,
    is_instrumentation_principal_type,
};
use crate::telemetry_budget::bounded_principal_id;
use crate::trace_policy::{
    TraceCaptureContext, TracePolicyDecision, resolve_trace_policy_decision,
};

fn parse_principal_type(value: &str) -> InstrumentationPrincipalType {
    use InstrumentationPrincipalType::*;
    match value {
        "anonymous" => Anonymous,
        "app" => App,
        "local-dev" => LocalDev,
        "none" => None_,
        "other" => Other,
        "runtime" => Runtime,
        "service" => Service,
        "unknown" => Unknown,
        "user" => User,
        _ => Other,
    }
}

// `None` collides with `Option::None`, so the lifecycle enum spells it `None`; this module needs
// the variant without shadowing the prelude, hence the alias.
use InstrumentationPrincipalType::None as None_;

/// Summarizes one principal for the trace. `Some(Some(principal))` mirrors eve's
/// `SessionAuthContext`; `Some(None)` mirrors eve's `null` (anonymous, but explicitly recorded);
/// `None` mirrors eve's `undefined` (nothing to summarize) -- exactly the shape
/// `context.get(AUTH_KEY)` returns.
pub fn summarize_instrumentation_principal(
    principal: Option<Option<&SessionAuthContext>>,
    content: InstrumentationContentContext,
) -> Option<InstrumentationPrincipalSummary> {
    let principal = principal?;
    let Some(principal) = principal else {
        return Some(InstrumentationPrincipalSummary {
            id: None,
            kind: None_,
        });
    };
    let kind = if is_instrumentation_principal_type(&principal.principal_type)
        && principal.principal_type != "none"
    {
        parse_principal_type(&principal.principal_type)
    } else {
        InstrumentationPrincipalType::Other
    };
    let id = if should_capture_instrumentation_content(content) {
        bounded_principal_id(Some(&principal.principal_id))
    } else {
        None
    };
    Some(InstrumentationPrincipalSummary { id, kind })
}

/// Drops a principal's id when the resolved trace decision does not record both directions
/// (`applyPrincipalTraceDecision`). `none` principals carry no id to begin with, so they pass
/// through untouched.
pub fn apply_principal_trace_decision(
    principal: Option<InstrumentationPrincipalSummary>,
    decision: Option<InstrumentationDecision>,
) -> Option<InstrumentationPrincipalSummary> {
    let principal = principal?;
    let keep = principal.kind != None_
        && matches!(
            decision,
            Some(InstrumentationDecision::Record {
                record_inputs: true,
                record_outputs: true
            })
        );
    Some(if keep {
        principal
    } else {
        InstrumentationPrincipalSummary {
            id: None,
            kind: principal.kind,
        }
    })
}

pub struct InstrumentationPrincipals {
    pub current_principal: Option<InstrumentationPrincipalSummary>,
    pub initiator_principal: Option<InstrumentationPrincipalSummary>,
}

/// Summarizes the current and initiating principals under one resolved trace decision
/// (`readInstrumentationPrincipals`). `decision` defaults to `resolveTracePolicyDecision(true,
/// content)`, matching eve's default parameter.
pub fn read_instrumentation_principals(
    current: Option<Option<&SessionAuthContext>>,
    initiator: Option<Option<&SessionAuthContext>>,
    content: InstrumentationContentContext,
    decision: Option<InstrumentationDecision>,
) -> InstrumentationPrincipals {
    let decision = decision.unwrap_or_else(|| {
        resolve_trace_policy_decision(
            TracePolicyDecision::from(true),
            &TraceCaptureContext {
                agent_name: String::new(),
                audience: content.audience,
                environment: content.environment,
                ..Default::default()
            },
        )
    });
    InstrumentationPrincipals {
        current_principal: apply_principal_trace_decision(
            summarize_instrumentation_principal(current, content),
            Some(decision),
        ),
        initiator_principal: apply_principal_trace_decision(
            summarize_instrumentation_principal(initiator, content),
            Some(decision),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::ChannelAudience;
    use adam_protocol::conversation::ConversationEnvironment;
    use adam_protocol::session::AuthAttributes;

    fn principal(principal_type: &str) -> SessionAuthContext {
        SessionAuthContext {
            attributes: AuthAttributes::default(),
            authenticator: "test".into(),
            issuer: None,
            principal_id: "user-123".into(),
            principal_type: principal_type.into(),
            subject: None,
        }
    }

    fn public() -> InstrumentationContentContext {
        InstrumentationContentContext {
            audience: ChannelAudience::Public,
            environment: ConversationEnvironment::Production,
        }
    }

    fn private() -> InstrumentationContentContext {
        InstrumentationContentContext {
            audience: ChannelAudience::Private,
            environment: ConversationEnvironment::Production,
        }
    }

    #[test]
    fn absent_principal_summarizes_to_none() {
        assert_eq!(summarize_instrumentation_principal(None, public()), None);
    }

    #[test]
    fn null_principal_summarizes_to_the_none_type() {
        let summary = summarize_instrumentation_principal(Some(None), public()).unwrap();
        assert_eq!(summary.kind, InstrumentationPrincipalType::None);
        assert_eq!(summary.id, None);
    }

    #[test]
    fn user_principal_carries_id_only_in_public_content() {
        let user = principal("user");
        let public_summary =
            summarize_instrumentation_principal(Some(Some(&user)), public()).unwrap();
        assert_eq!(public_summary.kind, InstrumentationPrincipalType::User);
        assert_eq!(public_summary.id.as_deref(), Some("user-123"));

        let private_summary =
            summarize_instrumentation_principal(Some(Some(&user)), private()).unwrap();
        assert_eq!(private_summary.id, None);
    }

    #[test]
    fn unrecognized_principal_type_becomes_other() {
        let weird = principal("totally-unknown");
        let summary = summarize_instrumentation_principal(Some(Some(&weird)), public()).unwrap();
        assert_eq!(summary.kind, InstrumentationPrincipalType::Other);
    }

    #[test]
    fn trace_decision_that_does_not_record_both_directions_drops_the_id() {
        let user = principal("user");
        let summary = summarize_instrumentation_principal(Some(Some(&user)), public());
        let projected = apply_principal_trace_decision(
            summary,
            Some(InstrumentationDecision::Record {
                record_inputs: true,
                record_outputs: false,
            }),
        )
        .unwrap();
        assert_eq!(projected.id, None);
    }
}
