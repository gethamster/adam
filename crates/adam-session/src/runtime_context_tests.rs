//! Port of eve's `execution/runtime-context.test.ts`.
//!
//! The `contextStorage` / `loadContext` / `ContextContainer` cases drive `adam-context` the way
//! the session runtime does. The `buildRunContext` cases run [`seed_run_context`], which is
//! [`super::build_run_context`] minus storing the compiled bundle (eve's tests pass a stub
//! bundle that nothing reads).

use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage};
use adam_context::keys::*;
use adam_context::{ContextContainer, ContextReaderExt, load_context, share, with_context};
use adam_protocol::{RunMode, SessionAuthContext};
use serde_json::{Value, json};

use super::seed_run_context;
use crate::channel_context::set_channel_context;

fn from<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).expect("valid fixture")
}

fn test_session(auth: Option<SessionAuthContext>, parent: Option<Value>) -> Session {
    from(json!({
        "auth": { "current": auth, "initiator": auth },
        "parent": parent,
        "sessionId": "sess-1",
        "turn": { "id": "turn-1", "sequence": 0 },
    }))
}

fn require_session(ctx: ContextContainer) -> Session {
    let shared = share(ctx);
    with_context(&shared, || {
        load_context()
            .expect("an active context")
            .lock()
            .require(&SESSION_KEY)
            .cloned()
            .expect("a session")
    })
}

fn test_auth() -> SessionAuthContext {
    from(json!({
        "attributes": {},
        "authenticator": "test",
        "principalId": "user-1",
        "principalType": "user",
    }))
}

fn message(text: &str) -> RunInputMessage {
    RunInputMessage {
        message: Some(from(json!(text))),
        ..Default::default()
    }
}

fn run(
    kind: &str,
    auth: Option<SessionAuthContext>,
    input: RunInputMessage,
    mode: RunMode,
) -> RunInput {
    RunInput::new(ChannelAdapter::bare(kind), auth, input, mode)
}

fn with_token(mut run: RunInput) -> RunInput {
    run.continuation_token = Some("t".into());
    run
}

fn seeded(run: &RunInput) -> ContextContainer {
    let mut ctx = ContextContainer::new();
    seed_run_context(&mut ctx, run);
    ctx
}

// --- contextStorage ---------------------------------------------------------------------------

#[test]
fn makes_get_session_available_inside_the_callback() {
    let session = test_session(None, None);
    let mut ctx = ContextContainer::new();
    ctx.set(&SESSION_KEY, session.clone());
    assert_eq!(require_session(ctx), session);
}

#[test]
fn provides_auth_through_the_session() {
    let auth: SessionAuthContext = from(json!({
        "attributes": { "role": "admin" },
        "authenticator": "jwt-hmac",
        "principalId": "user-42",
        "principalType": "user",
    }));
    let mut ctx = ContextContainer::new();
    ctx.set(&SESSION_KEY, test_session(Some(auth.clone()), None));

    let retrieved = require_session(ctx);

    assert_eq!(retrieved.auth.current, Some(auth.clone()));
    assert_eq!(retrieved.auth.initiator, Some(auth));
}

#[test]
fn provides_null_auth_when_no_auth_is_set() {
    let mut ctx = ContextContainer::new();
    ctx.set(&SESSION_KEY, test_session(None, None));

    let retrieved = require_session(ctx);

    assert_eq!(retrieved.auth.current, None);
    assert_eq!(retrieved.auth.initiator, None);
}

#[test]
fn preserves_parent_lineage_on_the_active_session() {
    let parent = json!({
        "callId": "call-parent",
        "rootSessionId": "parent-session",
        "sessionId": "parent-session",
        "turn": { "id": "parent-turn", "sequence": 4 },
    });
    let mut ctx = ContextContainer::new();
    ctx.set(&SESSION_KEY, test_session(None, Some(parent.clone())));

    let retrieved = require_session(ctx);

    assert_eq!(serde_json::to_value(retrieved.parent).unwrap(), parent);
}

// --- loadContext ------------------------------------------------------------------------------

#[test]
fn throws_when_called_outside_of_a_context_scope() {
    let Err(error) = load_context() else {
        panic!("no context scope is active");
    };
    assert!(
        error.to_string().contains("No active eve context"),
        "{error}"
    );
}

// --- ContextContainer -------------------------------------------------------------------------

#[test]
fn returns_undefined_for_unset_keys_via_try_get_context() {
    assert!(ContextContainer::new().get(&SESSION_KEY).is_none());
}

#[test]
fn throws_for_unset_keys_via_get_context() {
    let ctx = ContextContainer::new();
    let Err(error) = ctx.require(&SESSION_KEY) else {
        panic!("the session key is unset");
    };
    assert_eq!(error.to_string(), "Context key \"eve.session\" is not set.");
}

#[test]
fn reports_has_context_correctly() {
    let mut ctx = ContextContainer::new();
    assert!(!ctx.has(&SESSION_KEY));
    ctx.set(&SESSION_KEY, test_session(None, None));
    assert!(ctx.has(&SESSION_KEY));
}

// --- buildRunContext --------------------------------------------------------------------------

fn defers_prewarm_initiator_identity(initiator_auth: Option<SessionAuthContext>) {
    let mut input = run(
        "http",
        Some(test_auth()),
        RunInputMessage::default(),
        RunMode::Conversation,
    );
    input.initiator_auth = initiator_auth.clone().map(Some);

    let ctx = seeded(&input);

    assert_eq!(ctx.get(&AUTH_KEY), Some(&Some(test_auth())));
    assert_eq!(ctx.has(&INITIATOR_AUTH_KEY), initiator_auth.is_some());
    assert_eq!(
        ctx.get(&INITIATOR_AUTH_KEY).cloned().flatten(),
        initiator_auth
    );
}

#[test]
fn defers_prewarm_initiator_identity_unless_explicitly_forwarded_undefined() {
    defers_prewarm_initiator_identity(None);
}

#[test]
fn defers_prewarm_initiator_identity_unless_explicitly_forwarded_auth() {
    defers_prewarm_initiator_identity(Some(test_auth()));
}

#[test]
fn seeds_auth_from_the_run_input() {
    let ctx = seeded(&with_token(run(
        "http",
        Some(test_auth()),
        message("hi"),
        RunMode::Conversation,
    )));

    assert_eq!(ctx.require(&AUTH_KEY).unwrap(), &Some(test_auth()));
    assert_eq!(
        ctx.require(&CONTINUATION_HOOK_TOKENS_KEY).unwrap(),
        &vec!["t".to_string()]
    );
    assert!(ctx.get(&SESSION_ID_KEY).is_none());
}

#[test]
fn seeds_null_auth_when_the_run_input_has_null_auth() {
    let ctx = seeded(&with_token(run(
        "http",
        None,
        message("hi"),
        RunMode::Conversation,
    )));
    assert_eq!(ctx.require(&AUTH_KEY).unwrap(), &None);
}

#[test]
fn inherits_schedule_provenance_independently_from_run_auth() {
    let mut scope = ContextContainer::new();
    scope.set(&SCHEDULE_ID_KEY, "dynamic-tasks".to_string());
    let input = run(
        "channel:slack",
        Some(test_auth()),
        message("run the scheduled task"),
        RunMode::Conversation,
    );

    let ctx = with_context(&share(scope), || seeded(&input));

    assert_eq!(ctx.require(&AUTH_KEY).unwrap(), &Some(test_auth()));
    assert_eq!(ctx.require(&SCHEDULE_ID_KEY).unwrap(), "dynamic-tasks");
}

#[test]
fn stores_a_title_only_for_top_level_sessions() {
    let root = seeded(&run(
        "http",
        None,
        message("Investigate the incident"),
        RunMode::Conversation,
    ));
    let mut child_input = run("subagent", None, message("Delegated prompt"), RunMode::Task);
    child_input.parent = Some(from(json!({
        "callId": "call-1",
        "rootSessionId": "root-session",
        "sessionId": "parent-session",
        "turn": { "id": "turn-1", "sequence": 0 },
    })));
    let child = seeded(&child_input);

    assert_eq!(
        root.get(&SESSION_TITLE_KEY).map(String::as_str),
        Some("Investigate the incident")
    );
    assert!(child.get(&SESSION_TITLE_KEY).is_none());
}

#[test]
fn does_not_invent_a_continuation_for_an_id_only_run() {
    let ctx = seeded(&run("http", None, message("hi"), RunMode::Conversation));
    assert!(ctx.get(&CONTINUATION_TOKEN_KEY).is_none());
    assert!(ctx.get(&CONTINUATION_HOOK_TOKENS_KEY).is_none());
}

#[test]
fn does_not_throw_when_channel_has_no_on_context() {
    seeded(&with_token(run(
        "http",
        None,
        message("hi"),
        RunMode::Conversation,
    )));
}

#[test]
fn does_not_seed_session_id_key() {
    let ctx = seeded(&with_token(run(
        "http",
        None,
        message("hi"),
        RunMode::Conversation,
    )));
    assert!(ctx.get(&SESSION_ID_KEY).is_none());
}

#[test]
fn seeds_inherited_private_activity_observer_configuration() {
    let observer = json!({
        "sink": {
            "url": "https://root.example.com/eve/v1/activity/abcdefghijklmnopqrstuvwxyz123456",
            "version": 1,
        },
        "workIdentity": {
            "id": "work:root:turn:call",
            "kind": "subagent",
            "parentId": "work:root:turn",
            "rootSessionId": "root",
            "rootTurnId": "turn",
        },
    });
    let mut input = run("subagent", None, message("hi"), RunMode::Task);
    input.activity_observer = Some(from(observer.clone()));

    let ctx = seeded(&input);

    assert_eq!(
        serde_json::to_value(ctx.get(&ACTIVITY_OBSERVER_KEY)).unwrap(),
        observer
    );
}

#[test]
fn grafts_parent_custom_metadata_and_inherits_the_conversation_audience() {
    let parent_metadata = json!({ "threadTs": "1234.5678", "userId": "U123" });
    let mut input = with_token(run("subagent", None, message("hi"), RunMode::Task));
    input.channel_metadata = Some(from(
        json!({ "kind": "channel:slack", "metadata": parent_metadata }),
    ));
    input.inherited_conversation = Some(from(json!({
        "audience": "public",
        "channel": { "kind": "channel:slack", "name": "slack" },
        "environment": "production",
        "mode": "conversation",
        "principalType": "user",
    })));

    let mut ctx = seeded(&input);

    let projection = ctx.get(&CHANNEL_INSTRUMENTATION_KEY).cloned().unwrap();
    assert_eq!(projection.kind, "subagent");
    assert_eq!(Value::Object(projection.metadata), parent_metadata);
    assert_eq!(
        serde_json::to_value(ctx.get(&CONVERSATION_CONTEXT_KEY)).unwrap(),
        json!({
            "audience": "public",
            "channel": { "kind": "subagent" },
            "environment": "production",
            "mode": "task",
            "principalType": "anonymous",
        })
    );

    set_channel_context(
        &mut ctx,
        ChannelAdapter::bare("subagent")
            .with_state(json!({ "persisted": true }).as_object().cloned().unwrap()),
    );
    assert_eq!(
        Value::Object(
            ctx.get(&CHANNEL_INSTRUMENTATION_KEY)
                .unwrap()
                .metadata
                .clone()
        ),
        parent_metadata
    );
}

#[test]
fn uses_the_adapters_own_projection_when_channel_metadata_is_not_provided() {
    let ctx = seeded(&with_token(run(
        "http",
        None,
        message("hi"),
        RunMode::Conversation,
    )));

    let projection = ctx.get(&CHANNEL_INSTRUMENTATION_KEY).expect("a projection");
    assert_eq!(projection.kind, "http");
    assert!(projection.metadata.is_empty());
}

#[test]
fn keeps_forwarded_origin_policy_separate_from_inherited_channel_metadata() {
    let policy = json!({
        "ceiling": { "recordInputs": false, "recordOutputs": true },
        "originAudience": "private",
    });
    let mut input = run("eve", None, message("hi"), RunMode::Task);
    input.channel_metadata = Some(from(json!({ "kind": "eve", "metadata": {} })));
    input.parent_trace_context = Some(from(json!({
        "forwardedTracePolicy": policy,
        "spanId": "1".repeat(16),
        "traceFlags": 1,
        "traceId": "2".repeat(32),
    })));

    let ctx = seeded(&input);

    assert_eq!(
        serde_json::to_value(
            ctx.get(&PARENT_TRACE_CONTEXT_KEY)
                .unwrap()
                .forwarded_trace_policy
        )
        .unwrap(),
        policy
    );
    assert_eq!(
        serde_json::to_value(ctx.get(&CONVERSATION_CONTEXT_KEY).unwrap().audience).unwrap(),
        json!("private")
    );
}
