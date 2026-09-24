//! Everything instrumentation reads off one session's ambient context
//! (`instrumentation/session-context.ts`).
//!
//! eve's `readInstrumentationSessionContext` needs `ChannelKey` (the live channel adapter, whose
//! codec lives in `adam-runtime`) and the subagent adapter state, neither of which
//! `adam-instrumentation` may reach. This module is that read, performed where both are visible.

use adam_context::keys::{
    AUTH_KEY, CHANNEL_INSTRUMENTATION_KEY, CONVERSATION_CONTEXT_KEY,
    ChannelInstrumentationProjection, INITIATOR_AUTH_KEY, MODE_KEY, PARENT_SESSION_KEY,
    PARENT_TRACE_CONTEXT_KEY, SCHEDULE_ID_KEY, SESSION_CALLBACK_KEY, SESSION_TITLE_KEY,
    SESSION_TRACE_SEED_KEY, SessionTraceSeed,
};
use adam_context::{ContextContainer, ContextReaderExt};
use adam_instrumentation::parent_lineage::{SubagentAdapterRef, resolve_parent_lineage};
use adam_instrumentation::principal_summary::{
    InstrumentationPrincipals, read_instrumentation_principals,
};
use adam_protocol::conversation::{
    ConversationContext, ConversationContextFallback, ConversationEnvironment,
    resolve_conversation_context,
};
use adam_protocol::instrumentation::{
    ForwardedTraceAssertion, InstrumentationContentContext, read_instrumentation_decision,
    resolve_forwarded_trace_seed,
};
use adam_protocol::session::{SessionParent, SessionTraceContext};
use adam_protocol::{ChannelAudience, JsonObject};
use adam_runtime::runtime_context_keys::CHANNEL_KEY;

use crate::dev_environment::resolve_instrumentation_environment;
use crate::prepare_trace_context::forwarded_seed_state;

/// The durable adapter kind delegated subagent child runs carry (`SUBAGENT_ADAPTER_KIND`).
///
/// Duplicated from `adam-subagents` rather than imported: `adam-session` must never depend on
/// `adam-subagents` (the session installs the child runtime through a context key), so the
/// narrow guard is re-derived here from the serialized adapter state instead.
pub const SUBAGENT_ADAPTER_KIND: &str = "subagent";

/// Reads `callId`/`subagentName` off a channel adapter's durable state when that adapter is a
/// delegated subagent run (`isSubagentAdapterState`, narrowed to what parent lineage reads).
pub fn read_subagent_adapter_ref(
    kind: &str,
    state: Option<&JsonObject>,
) -> Option<SubagentAdapterRef> {
    if kind != SUBAGENT_ADAPTER_KIND {
        return None;
    }
    let state = state?;
    let non_empty = |key: &str| {
        state
            .get(key)
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.is_empty())
    };
    let call_id = non_empty("callId")?;
    let subagent_name = non_empty("subagentName")?;
    non_empty("parentContinuationToken")?;
    state.get("parentSessionId")?.as_str()?;
    Some(SubagentAdapterRef {
        call_id: call_id.to_string(),
        subagent_name: subagent_name.to_string(),
    })
}

/// Everything one bound session reads off the ambient context for instrumentation.
pub struct InstrumentationSessionContext {
    pub audience: ChannelAudience,
    pub conversation: ConversationContext,
    pub forwarded_trace_policy: Option<ForwardedTraceAssertion>,
    pub instrumentation: Option<ChannelInstrumentationProjection>,
    pub parent: Option<SessionParent>,
    pub parent_lineage: Option<adam_instrumentation::lifecycle::InstrumentationParentLineage>,
    pub parent_trace_context: Option<SessionTraceContext>,
    pub principals: InstrumentationPrincipals,
    pub schedule_id: Option<String>,
    pub subagent: Option<SubagentAdapterRef>,
    pub title: Option<String>,
    pub trace_seed: Option<SessionTraceSeed>,
}

pub fn read_instrumentation_session_context(
    context: &ContextContainer,
) -> InstrumentationSessionContext {
    read_instrumentation_session_context_from(context, resolve_instrumentation_environment())
}

/// [`read_instrumentation_session_context`] over an explicit deployment environment, so tests can
/// exercise a development read without mutating the process environment.
pub fn read_instrumentation_session_context_from(
    context: &ContextContainer,
    environment: ConversationEnvironment,
) -> InstrumentationSessionContext {
    let stored_trace_seed = context.get(&SESSION_TRACE_SEED_KEY).cloned();
    let resolved_trace_state = stored_trace_seed
        .as_ref()
        .and_then(|seed| resolve_forwarded_trace_seed(Some(&forwarded_seed_state(seed)), None));
    // eve spreads the resolved decision/flags back over the stored seed; a seed that could not be
    // resolved is dropped entirely.
    let trace_seed = match (&stored_trace_seed, &resolved_trace_state) {
        (Some(seed), Some(resolved)) => Some(SessionTraceContext {
            decision: resolved.decision,
            forwarded_trace_policy: resolved
                .forwarded_trace_policy
                .or(seed.forwarded_trace_policy),
            span_id: seed.span_id.clone(),
            trace_flags: resolved.trace_flags,
            trace_id: seed.trace_id.clone(),
        }),
        _ => None,
    };
    let parent = context.get(&PARENT_SESSION_KEY).cloned();
    let channel = context.get(&CHANNEL_KEY);
    let subagent = channel
        .and_then(|adapter| read_subagent_adapter_ref(&adapter.kind, adapter.state.as_ref()));
    let instrumentation = context.get(&CHANNEL_INSTRUMENTATION_KEY).cloned();
    let forwarded_trace_policy = trace_seed
        .as_ref()
        .and_then(|seed| seed.forwarded_trace_policy);
    let conversation = resolve_conversation_context(
        context.get(&CONVERSATION_CONTEXT_KEY),
        &ConversationContextFallback {
            channel_kind: instrumentation.as_ref().map(|i| i.kind.clone()),
            environment: Some(environment),
            forwarded_trace_policy,
            mode: context.get(&MODE_KEY).copied(),
            principal_type: context
                .get(&AUTH_KEY)
                .and_then(|auth| auth.as_ref())
                .map(|auth| auth.principal_type.clone()),
        },
        false,
    );
    let content = InstrumentationContentContext {
        audience: conversation.audience,
        environment: conversation.environment,
    };
    let decision = trace_seed
        .as_ref()
        .and_then(|seed| seed.decision)
        .or_else(|| {
            read_instrumentation_decision(
                trace_seed
                    .as_ref()
                    .and_then(|seed| seed.decision)
                    .map(|d| serde_json::to_value(d).expect("decision serializes"))
                    .as_ref(),
            )
        });
    let principals = read_instrumentation_principals(
        Some(context.get(&AUTH_KEY).and_then(|auth| auth.as_ref())),
        Some(
            context
                .get(&INITIATOR_AUTH_KEY)
                .and_then(|auth| auth.as_ref()),
        ),
        content,
        decision,
    );
    InstrumentationSessionContext {
        audience: conversation.audience,
        parent_lineage: resolve_parent_lineage(
            parent.as_ref(),
            subagent.as_ref(),
            context.get(&SESSION_CALLBACK_KEY),
        ),
        conversation,
        forwarded_trace_policy,
        instrumentation,
        parent,
        parent_trace_context: context.get(&PARENT_TRACE_CONTEXT_KEY).cloned(),
        principals,
        schedule_id: context.get(&SCHEDULE_ID_KEY).cloned(),
        subagent,
        title: context.get(&SESSION_TITLE_KEY).cloned(),
        trace_seed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn object(value: serde_json::Value) -> JsonObject {
        value.as_object().cloned().expect("object")
    }

    #[test]
    fn reads_a_subagent_adapter_ref() {
        let state = object(json!({
            "callId": "call-1",
            "parentContinuationToken": "tok",
            "parentSessionId": "parent",
            "subagentName": "researcher",
        }));
        let reference = read_subagent_adapter_ref("subagent", Some(&state)).expect("ref");
        assert_eq!(reference.call_id, "call-1");
        assert_eq!(reference.subagent_name, "researcher");
    }

    #[test]
    fn a_non_subagent_adapter_has_no_ref() {
        let state = object(json!({ "callId": "c", "subagentName": "s" }));
        assert!(read_subagent_adapter_ref("eve", Some(&state)).is_none());
    }

    #[test]
    fn an_incomplete_subagent_state_has_no_ref() {
        let state = object(json!({ "callId": "c", "subagentName": "s" }));
        assert!(read_subagent_adapter_ref("subagent", Some(&state)).is_none());
    }

    #[test]
    fn an_empty_context_resolves_an_unknown_conversation() {
        let context = ContextContainer::new();
        let read = read_instrumentation_session_context(&context);
        assert_eq!(read.audience, ChannelAudience::Unknown);
        assert!(read.parent.is_none());
        assert!(read.trace_seed.is_none());
    }
}

/// 1:1 ports of eve's `instrumentation/session-context.test.ts`.
///
/// "resolves legacy sessions consistently in development" stubs `EVE_DEV`; rather than racing
/// this crate's other tests over the process environment, it calls
/// [`read_instrumentation_session_context_from`] with an explicit
/// [`ConversationEnvironment::Development`], the same seam `dev_environment`'s own tests use.
#[cfg(test)]
mod eve_ports {
    use super::*;
    use adam_protocol::session::SessionAuthContext;
    use serde_json::{Value, json};

    fn auth(value: Value) -> Option<SessionAuthContext> {
        Some(serde_json::from_value(value).unwrap())
    }

    fn initiator() -> Option<SessionAuthContext> {
        auth(json!({
            "attributes": { "email": "private@example.com" },
            "authenticator": "oidc",
            "principalId": "initiator-secret",
            "principalType": "user",
        }))
    }

    fn current() -> Option<SessionAuthContext> {
        auth(json!({
            "attributes": {},
            "authenticator": "api-key",
            "principalId": "service-secret",
            "principalType": "service",
        }))
    }

    fn set_conversation(context: &mut ContextContainer, audience: &str) {
        context.set(
            &CHANNEL_INSTRUMENTATION_KEY,
            ChannelInstrumentationProjection {
                channel_type: None,
                kind: "channel:test".into(),
                metadata: JsonObject::new(),
            },
        );
        context.set(
            &CONVERSATION_CONTEXT_KEY,
            serde_json::from_value(json!({
                "audience": audience,
                "channel": { "kind": "channel:test", "name": "test" },
                "environment": "production",
                "mode": "conversation",
                "principalType": "user",
            }))
            .unwrap(),
        );
    }

    fn principal(
        summary: &Option<adam_instrumentation::lifecycle::InstrumentationPrincipalSummary>,
    ) -> Value {
        serde_json::to_value(summary).unwrap()
    }

    #[test]
    fn keeps_the_initiator_stable_while_the_current_principal_changes() {
        let mut context = ContextContainer::new();
        context.set(&AUTH_KEY, current());
        set_conversation(&mut context, "public");
        context.set(&INITIATOR_AUTH_KEY, initiator());

        let first = read_instrumentation_session_context(&context);
        context.set(&AUTH_KEY, initiator());
        let continuation = read_instrumentation_session_context(&context);

        assert_eq!(
            principal(&first.principals.current_principal),
            json!({ "id": "service-secret", "type": "service" })
        );
        assert_eq!(
            continuation.principals.current_principal,
            first.principals.initiator_principal
        );
        assert_eq!(
            continuation.principals.initiator_principal,
            first.principals.initiator_principal
        );
    }

    #[test]
    fn uses_the_actual_principal_id_across_a_public_delegated_trace_tree() {
        let mut parent = ContextContainer::new();
        parent.set(&AUTH_KEY, initiator());
        set_conversation(&mut parent, "public");
        parent.set(&INITIATOR_AUTH_KEY, initiator());

        let mut child = ContextContainer::new();
        child.set(&AUTH_KEY, initiator());
        set_conversation(&mut child, "public");
        child.set(&INITIATOR_AUTH_KEY, initiator());
        child.set(
            &PARENT_SESSION_KEY,
            serde_json::from_value(json!({
                "callId": "call-1",
                "rootSessionId": "root-session",
                "sessionId": "parent-session",
                "turn": { "id": "turn-1", "sequence": 0 },
            }))
            .unwrap(),
        );

        let parent_summary = read_instrumentation_session_context(&parent)
            .principals
            .current_principal;
        let child_summary = read_instrumentation_session_context(&child)
            .principals
            .current_principal;
        assert_eq!(child_summary, parent_summary);
        assert_eq!(
            principal(&child_summary),
            json!({ "id": "initiator-secret", "type": "user" })
        );
        assert!(
            !principal(&child_summary)
                .to_string()
                .contains("private@example.com")
        );
    }

    #[test]
    fn keeps_private_principal_metadata_type_only() {
        let mut context = ContextContainer::new();
        context.set(&AUTH_KEY, current());
        set_conversation(&mut context, "private");
        context.set(&INITIATOR_AUTH_KEY, initiator());

        let principals = read_instrumentation_session_context(&context).principals;
        assert_eq!(
            principal(&principals.current_principal),
            json!({ "type": "service" })
        );
        assert_eq!(
            principal(&principals.initiator_principal),
            json!({ "type": "user" })
        );
    }

    #[test]
    fn resolves_legacy_sessions_consistently_in_development() {
        let mut context = ContextContainer::new();
        context.set(
            &CHANNEL_INSTRUMENTATION_KEY,
            ChannelInstrumentationProjection {
                channel_type: None,
                kind: "channel:test".into(),
                metadata: JsonObject::new(),
            },
        );
        context.set(&AUTH_KEY, current());
        context.set(&MODE_KEY, adam_protocol::run_mode::RunMode::Task);

        let read = read_instrumentation_session_context_from(
            &context,
            ConversationEnvironment::Development,
        );

        assert_eq!(
            serde_json::to_value(&read.conversation).unwrap(),
            json!({
                "audience": "unknown",
                "channel": { "kind": "channel:test" },
                "environment": "development",
                "mode": "task",
                "principalType": "service",
            })
        );
    }
}
