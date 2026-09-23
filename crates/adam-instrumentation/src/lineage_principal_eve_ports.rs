//! 1:1 ports of eve's `instrumentation/principal-summary.test.ts`
//! (`summarizeInstrumentationPrincipal`) and `instrumentation/parent-lineage.test.ts`
//! (`resolveParentLineage`). Summaries are compared as eve's JSON view.
//!
//! eve's `summarizeInstrumentationPrincipal(null)` / `(undefined)` are adam's
//! `Some(None)` / `None`. eve's adapter state `{ kind: "http" }` is "not a subagent adapter",
//! which adam's caller resolves to `None` before calling `resolve_parent_lineage`.

use adam_protocol::ChannelAudience;
use adam_protocol::conversation::ConversationEnvironment;
use adam_protocol::instrumentation::InstrumentationContentContext;
use adam_protocol::session::{SessionAuthContext, SessionCallback, SessionParent, SessionTurn};
use serde_json::{Value, json};

use crate::parent_lineage::{SubagentAdapterRef, resolve_parent_lineage};
use crate::principal_summary::summarize_instrumentation_principal;

// -- principal-summary.test.ts -------------------------------------------------

fn principal() -> Value {
    json!({
        "attributes": { "email": "private@example.com" },
        "authenticator": "oidc",
        "issuer": "https://issuer.example",
        "principalId": "secret-user-id",
        "principalType": "tenant-administrator",
        "subject": "secret-subject",
    })
}

fn with(overrides: Value) -> SessionAuthContext {
    let mut value = principal();
    for (key, field) in overrides.as_object().unwrap() {
        value[key] = field.clone();
    }
    serde_json::from_value(value).unwrap()
}

fn content(
    audience: ChannelAudience,
    environment: ConversationEnvironment,
) -> InstrumentationContentContext {
    InstrumentationContentContext {
        audience,
        environment,
    }
}

fn public() -> InstrumentationContentContext {
    content(ChannelAudience::Public, ConversationEnvironment::Production)
}

fn summarize(
    principal: Option<Option<&SessionAuthContext>>,
    context: InstrumentationContentContext,
) -> Option<Value> {
    summarize_instrumentation_principal(principal, context)
        .map(|summary| serde_json::to_value(summary).unwrap())
}

#[test]
fn omits_oversized_ids_without_truncating_or_changing_authentication_records() {
    let oversized = with(json!({ "principalId": "x".repeat(1025) }));
    assert_eq!(
        summarize(Some(Some(&oversized)), public()),
        Some(json!({ "type": "other" }))
    );
    assert_eq!(oversized.principal_id.len(), 1025);
    let emoji = with(json!({ "principalId": "\u{1F600}".repeat(300) }));
    assert_eq!(
        summarize(Some(Some(&emoji)), public()),
        Some(json!({ "type": "other" }))
    );
}

#[test]
fn preserves_none_and_bounds_authored_principal_types() {
    assert_eq!(
        summarize(Some(None), public()),
        Some(json!({ "type": "none" }))
    );
    assert_eq!(summarize(None, public()), None);
    assert_eq!(
        summarize(Some(Some(&with(json!({})))), public()),
        Some(json!({ "id": "secret-user-id", "type": "other" }))
    );
    assert_eq!(
        summarize(
            Some(Some(&with(json!({ "principalType": "runtime" })))),
            public()
        ),
        Some(json!({ "id": "secret-user-id", "type": "runtime" }))
    );
    assert_eq!(
        summarize(
            Some(Some(&with(json!({ "principalType": "unknown" })))),
            public()
        ),
        Some(json!({ "id": "secret-user-id", "type": "unknown" }))
    );
}

#[test]
fn omits_ids_when_the_audience_is_not_content_visible() {
    let principal = with(json!({}));
    for audience in [ChannelAudience::Private, ChannelAudience::Unknown] {
        assert_eq!(
            summarize(
                Some(Some(&principal)),
                content(audience, ConversationEnvironment::Production)
            ),
            Some(json!({ "type": "other" })),
            "{audience:?}"
        );
    }
}

#[test]
fn follows_the_explicit_development_rule_for_unknown_audiences() {
    assert_eq!(
        summarize(
            Some(Some(&with(json!({})))),
            content(
                ChannelAudience::Unknown,
                ConversationEnvironment::Development
            )
        ),
        Some(json!({ "id": "secret-user-id", "type": "other" }))
    );
}

#[test]
fn never_includes_claims_or_principal_attributes() {
    let summary = summarize(Some(Some(&with(json!({})))), public()).unwrap();
    for key in ["attributes", "issuer", "subject"] {
        assert!(summary.get(key).is_none(), "{key}");
    }
    let text = summary.to_string();
    assert!(!text.contains("private@example.com"));
    assert!(!text.contains("secret-subject"));
}

// -- parent-lineage.test.ts ----------------------------------------------------

fn parent() -> SessionParent {
    SessionParent {
        call_id: "initial-call".into(),
        root_session_id: "root".into(),
        session_id: "parent".into(),
        turn: SessionTurn {
            id: "turn-1".into(),
            sequence: 0,
        },
    }
}

/// eve's `adapter.state` (a subagent adapter continued by a later local call).
fn adapter() -> SubagentAdapterRef {
    SubagentAdapterRef {
        call_id: "continued-local-call".into(),
        subagent_name: "research".into(),
    }
}

fn lineage_json(
    parent: Option<&SessionParent>,
    subagent: Option<&SubagentAdapterRef>,
    callback: Option<&SessionCallback>,
) -> Option<Value> {
    resolve_parent_lineage(parent, subagent, callback)
        .map(|lineage| serde_json::to_value(lineage).unwrap())
}

#[test]
fn uses_the_existing_local_adapters_current_caller() {
    assert_eq!(
        lineage_json(Some(&parent()), Some(&adapter()), None),
        Some(json!({
            "callId": "continued-local-call",
            "sessionId": "parent",
            "subagentName": "research",
            "turnId": "turn-1",
        }))
    );
}

#[test]
fn uses_the_current_callback_for_remote_continuations() {
    let callback = SessionCallback {
        call_id: "continued-remote-call".into(),
        subagent_name: "research".into(),
        task_id: None,
        token: "callback-token".into(),
        url: "https://parent.example/callback".into(),
    };
    let lineage = resolve_parent_lineage(Some(&parent()), None, Some(&callback)).unwrap();
    assert_eq!(lineage.call_id, "continued-remote-call");
    assert_eq!(lineage.subagent_name.as_deref(), Some("research"));
}

#[test]
fn does_not_invent_delegated_lineage_from_callback_metadata() {
    assert!(resolve_parent_lineage(None, Some(&adapter()), None).is_none());
    assert_eq!(
        resolve_parent_lineage(Some(&parent()), None, None)
            .unwrap()
            .call_id,
        "initial-call"
    );
}

#[test]
fn omits_the_name_when_the_child_did_not_come_through_the_subagent_adapter() {
    assert_eq!(
        resolve_parent_lineage(Some(&parent()), None, None)
            .unwrap()
            .subagent_name,
        None
    );
    assert!(resolve_parent_lineage(None, None, None).is_none());
}
