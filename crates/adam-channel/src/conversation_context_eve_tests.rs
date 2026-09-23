//! Port of eve's `shared/conversation-context.test.ts` (`buildConversationContext`,
//! `toAudienceCaller`, `ConversationContextKey`). The `resolveInstrumentationEnvironment` case is
//! ported beside the resolver in `adam-instrumentation-runtime/src/dev_environment.rs`.
//!
//! eve's `run({...})` defaults (`adapter: { kind: "http" }`, `auth: null`, conversation mode) are
//! [`run`]; an adapter's `instrumentation.audience` callback is an [`AdapterBehavior`] whose
//! instrumentation carries the projector. No case is adapted.

use std::sync::Arc;

use adam_context::keys::CONVERSATION_CONTEXT_KEY;
use adam_context::{ContextContainer, ContextReaderExt, deserialize_context, serialize_context};
use adam_protocol::{
    AudienceCaller, AudienceCallerPrincipal, ChannelAudience, ConversationChannel,
    ConversationContext, ConversationEnvironment, InstrumentationChannelKind, JsonObject, RunMode,
    SessionAuthContext, SessionTraceContext, unknown_conversation_context,
};
use serde_json::json;

use super::*;
use crate::adapter::{AdapterBehavior, AdapterInstrumentation, AudienceProjector, ChannelAdapter};
use crate::audience::AudienceContext;
use crate::runtime::{RunInput, RunInputMessage};

fn auth() -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": {},
        "authenticator": "test",
        "principalId": "user-1",
        "principalType": "user",
    }))
    .expect("auth")
}

fn run(adapter: ChannelAdapter) -> RunInput {
    RunInput::new(
        adapter,
        None,
        RunInputMessage::default(),
        RunMode::Conversation,
    )
}

struct Instrumented(AdapterInstrumentation);

impl AdapterBehavior for Instrumented {
    fn instrumentation(&self) -> AdapterInstrumentation {
        self.0.clone()
    }
}

fn with_audience(
    kind: &str,
    audience: impl Fn(&AudienceContext) -> ChannelAudience + Send + Sync + 'static,
) -> ChannelAdapter {
    let projector: AudienceProjector = Arc::new(move |input| Ok(audience(input)));
    ChannelAdapter::new(
        kind,
        None,
        Arc::new(Instrumented(AdapterInstrumentation {
            metadata: None,
            audience: Some(projector),
        })),
    )
}

fn is_user(auth: Option<&adam_protocol::AudiencePrincipal>) -> bool {
    auth.is_some_and(|auth| auth.principal_type == "user")
}

/// eve: "classifies through the channel audience hook".
#[test]
fn classifies_through_the_channel_audience_hook() {
    let mut input = run(with_audience("http", |_| ChannelAudience::Private));
    input.auth = Some(auth());
    assert_eq!(
        build_conversation_context(&input, ConversationEnvironment::Preview),
        ConversationContext {
            audience: ChannelAudience::Private,
            channel: ConversationChannel {
                kind: InstrumentationChannelKind::normalize(Some("http")),
                name: None,
            },
            environment: ConversationEnvironment::Preview,
            mode: RunMode::Conversation,
            principal_type: "user".into(),
        }
    );
}

/// eve: "uses the path-derived channel kind for authored channels".
#[test]
fn uses_the_path_derived_channel_kind_for_authored_channels() {
    let mut input = run(ChannelAdapter::bare("slack"));
    input.channel_name = Some("support".into());
    let context = build_conversation_context(&input, ConversationEnvironment::Production);
    assert_eq!(
        context.channel,
        ConversationChannel {
            kind: InstrumentationChannelKind::normalize(Some("channel:support")),
            name: Some("support".into()),
        }
    );
    assert_eq!(context.channel.kind.as_str(), "channel:support");
    assert_eq!(context.audience, ChannelAudience::Unknown);
}

/// eve: "classifies from route authentication separately from session auth".
#[test]
fn classifies_from_route_authentication_separately_from_session_auth() {
    let mut input = run(with_audience("http", |input| {
        if is_user(input.auth.as_ref()) {
            ChannelAudience::Private
        } else {
            ChannelAudience::Public
        }
    }));
    input.audience_auth = Some(Some(auth()));
    input.auth = None;
    let context = build_conversation_context(&input, ConversationEnvironment::Production);
    assert_eq!(context.audience, ChannelAudience::Private);
    assert_eq!(context.principal_type, "user");
}

/// eve: "keeps callbacks using the deprecated auth input compatible".
#[test]
fn keeps_callbacks_using_the_deprecated_auth_input_compatible() {
    let mut input = run(with_audience("http", |input| {
        if is_user(input.auth.as_ref()) {
            ChannelAudience::Private
        } else {
            ChannelAudience::Public
        }
    }));
    input.auth = Some(auth());
    assert_eq!(
        build_conversation_context(&input, ConversationEnvironment::Production).audience,
        ChannelAudience::Private
    );
}

/// eve: "projects only audience-safe caller fields".
#[test]
fn projects_only_audience_safe_caller_fields() {
    let auth: SessionAuthContext = serde_json::from_value(json!({
        "attributes": { "role": ["admin"] },
        "authenticator": "test-idp",
        "issuer": "https://idp.example",
        "principalId": "user-1",
        "principalType": "user",
        "subject": "subject-1",
    }))
    .unwrap();
    let caller = to_audience_caller(Some(&auth));
    assert_eq!(
        caller,
        AudienceCaller::Principal {
            principal: AudienceCallerPrincipal {
                kind: "user".into(),
                authenticator: "test-idp".into(),
                attributes: auth.attributes.clone(),
            },
        }
    );
    assert_eq!(
        serde_json::to_value(&caller).unwrap(),
        json!({
            "type": "principal",
            "principal": {
                "attributes": { "role": ["admin"] },
                "authenticator": "test-idp",
                "kind": "user",
            },
        })
    );
}

/// eve: "projects %j as %j" (`null` and the anonymous principal both project as anonymous).
#[test]
fn projects_j_as_j() {
    let anonymous: SessionAuthContext = serde_json::from_value(json!({
        "attributes": {},
        "authenticator": "none",
        "principalId": "anonymous",
        "principalType": "anonymous",
    }))
    .unwrap();
    for input in [None, Some(&anonymous)] {
        let caller = to_audience_caller(input);
        assert_eq!(caller, AudienceCaller::Anonymous);
        assert_eq!(
            serde_json::to_value(&caller).unwrap(),
            json!({ "type": "anonymous" })
        );
    }
}

/// eve: "passes caller alongside auth to audience classifiers".
#[test]
fn passes_caller_alongside_auth_to_audience_classifiers() {
    let mut input = run(with_audience("http", |input| match &input.caller {
        AudienceCaller::Principal { principal } if principal.kind == "user" => {
            ChannelAudience::Private
        }
        _ => ChannelAudience::Unknown,
    }));
    input.auth = Some(auth());
    assert_eq!(
        build_conversation_context(&input, ConversationEnvironment::Production).audience,
        ChannelAudience::Private
    );
}

/// eve: "treats an explicit null route principal as unauthenticated".
#[test]
fn treats_an_explicit_null_route_principal_as_unauthenticated() {
    let mut input = run(with_audience("http", |input| {
        if input.auth.is_none() {
            ChannelAudience::Public
        } else {
            ChannelAudience::Private
        }
    }));
    input.audience_auth = Some(None);
    input.auth = Some(auth());
    let context = build_conversation_context(&input, ConversationEnvironment::Production);
    assert_eq!(context.audience, ChannelAudience::Public);
    assert_eq!(context.principal_type, "anonymous");
}

/// eve: "inherits the parent audience for local subagents".
#[test]
fn inherits_the_parent_audience_for_local_subagents() {
    let mut input = run(ChannelAdapter::bare("subagent"));
    input.mode = RunMode::Task;
    input.inherited_conversation = Some(ConversationContext {
        audience: ChannelAudience::Public,
        channel: ConversationChannel {
            kind: InstrumentationChannelKind::normalize(Some("channel:slack")),
            name: Some("slack".into()),
        },
        environment: ConversationEnvironment::Production,
        mode: RunMode::Conversation,
        principal_type: "user".into(),
    });
    let context = build_conversation_context(&input, ConversationEnvironment::Production);
    assert_eq!(context.audience, ChannelAudience::Public);
    assert_eq!(context.channel.kind.as_str(), "subagent");
}

/// eve: "lets a trusted forwarded origin win over local classification".
#[test]
fn lets_a_trusted_forwarded_origin_win_over_local_classification() {
    let mut input = run(with_audience("eve", |_| ChannelAudience::Public));
    let trace: SessionTraceContext = serde_json::from_value(json!({
        "forwardedTracePolicy": {
            "ceiling": { "recordInputs": false, "recordOutputs": true },
            "originAudience": "private",
        },
        "spanId": "1".repeat(16),
        "traceFlags": 1,
        "traceId": "2".repeat(32),
    }))
    .unwrap();
    input.parent_trace_context = Some(trace);
    assert_eq!(
        build_conversation_context(&input, ConversationEnvironment::Production).audience,
        ChannelAudience::Private
    );
}

/// eve: "round-trips a valid context and fails malformed projections closed".
#[tokio::test]
async fn round_trips_a_valid_context_and_fails_malformed_projections_closed() {
    let mut input = run(ChannelAdapter::bare("http"));
    input.auth = Some(auth());
    let context = build_conversation_context(&input, ConversationEnvironment::Production);

    let mut container = ContextContainer::default();
    container.set(&CONVERSATION_CONTEXT_KEY, context.clone());
    let restored = deserialize_context(serialize_context(&container).unwrap())
        .await
        .unwrap();
    assert_eq!(restored.get(&CONVERSATION_CONTEXT_KEY), Some(&context));

    let mut malformed = JsonObject::new();
    malformed.insert(
        CONVERSATION_CONTEXT_KEY.name().to_string(),
        json!({ "audience": "public" }),
    );
    let restored = deserialize_context(malformed).await.unwrap();
    assert_eq!(
        restored.get(&CONVERSATION_CONTEXT_KEY),
        Some(&unknown_conversation_context())
    );
}

/// eve: "keeps audience out of the durable channel adapter wire shape".
#[test]
fn keeps_audience_out_of_the_durable_channel_adapter_wire_shape() {
    let adapter = ChannelAdapter::new(
        "http",
        None,
        Arc::new(Instrumented(AdapterInstrumentation {
            metadata: Some(Arc::new(|_| {
                Ok(json!({ "audience": "public", "custom": "value" }))
            })),
            audience: None,
        })),
    );
    assert_eq!(
        serde_json::to_value(adapter.serialize()).unwrap(),
        json!({ "kind": "http", "state": {} })
    );
}
