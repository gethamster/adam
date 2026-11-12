//! Port of eve's `execution/runtime-context.test.ts`: the ambient context container
//! (`contextStorage` / `loadContext` / `ContextContainer`) and [`build_run_context`].
//!
//! eve's `createMinimalBundle()` is a hand-rolled object cast to the bundle type; adam builds the
//! run context from a real compiled bundle, so these cases install one bundled root agent
//! (`support::bundle`) and resolve it.

mod support;

use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage};
use adam_context::container::{load_context, share, with_context};
use adam_context::keys::{
    ACTIVITY_OBSERVER_KEY, AUTH_KEY, CHANNEL_INSTRUMENTATION_KEY, CONTINUATION_HOOK_TOKENS_KEY,
    CONTINUATION_TOKEN_KEY, CONVERSATION_CONTEXT_KEY, INITIATOR_AUTH_KEY, PARENT_TRACE_CONTEXT_KEY,
    SCHEDULE_ID_KEY, SESSION_ID_KEY, SESSION_KEY, SESSION_TITLE_KEY, Session,
};
use adam_context::{ContextContainer, ContextReaderExt as _};
use adam_protocol::{RunMode, SessionAuthContext, UserContent};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_context_keys::CompiledBundle;
use adam_session::channel_context::set_channel_context;
use adam_session::runtime_context::build_run_context;
use serde_json::{Value as JsonValue, json};

fn to_json(value: &impl serde::Serialize) -> JsonValue {
    serde_json::to_value(value).unwrap()
}

fn create_test_session(auth: Option<JsonValue>, parent: Option<JsonValue>) -> Session {
    let auth = auth.unwrap_or(JsonValue::Null);
    serde_json::from_value(json!({
        "auth": { "current": auth, "initiator": auth },
        "parent": parent,
        "sessionId": "sess-1",
        "turn": { "id": "turn-1", "sequence": 0 },
    }))
    .unwrap()
}

fn session_in_scope(session: Session) -> Session {
    let mut ctx = ContextContainer::new();
    ctx.set(&SESSION_KEY, session);
    let scope = share(ctx);
    with_context(&scope, || {
        load_context()
            .unwrap()
            .lock()
            .require(&SESSION_KEY)
            .unwrap()
            .clone()
    })
}

// ---------------------------------------------------------------------------------------------
// contextStorage
// ---------------------------------------------------------------------------------------------

/// "makes getSession() available inside the callback"
#[test]
fn makes_getsession_available_inside_the_callback() {
    let session = create_test_session(None, None);
    assert_eq!(
        to_json(&session_in_scope(session.clone())),
        to_json(&session)
    );
}

/// "provides auth through the session"
#[test]
fn provides_auth_through_the_session() {
    let auth = json!({
        "attributes": { "role": "admin" },
        "authenticator": "jwt-hmac",
        "principalId": "user-42",
        "principalType": "user",
    });
    let retrieved = session_in_scope(create_test_session(Some(auth.clone()), None));
    assert_eq!(to_json(&retrieved.auth.current), auth);
    assert_eq!(to_json(&retrieved.auth.initiator), auth);
}

/// "provides null auth when no auth is set"
#[test]
fn provides_null_auth_when_no_auth_is_set() {
    let retrieved = session_in_scope(create_test_session(None, None));
    assert!(retrieved.auth.current.is_none());
    assert!(retrieved.auth.initiator.is_none());
}

/// "preserves parent lineage on the active session"
#[test]
fn preserves_parent_lineage_on_the_active_session() {
    let parent = json!({
        "callId": "call-parent",
        "rootSessionId": "parent-session",
        "sessionId": "parent-session",
        "turn": { "id": "parent-turn", "sequence": 4 },
    });
    let retrieved = session_in_scope(create_test_session(None, Some(parent.clone())));
    assert_eq!(to_json(&retrieved.parent), parent);
}

// ---------------------------------------------------------------------------------------------
// loadContext / ContextContainer
// ---------------------------------------------------------------------------------------------

/// "throws when called outside of a context scope"
#[test]
fn throws_when_called_outside_of_a_context_scope() {
    let error = load_context().expect_err("no scope");
    assert!(
        error.to_string().contains("No active eve context"),
        "{error}"
    );
}

/// "returns undefined for unset keys via tryGetContext"
#[test]
fn returns_undefined_for_unset_keys_via_trygetcontext() {
    assert!(ContextContainer::new().get(&SESSION_KEY).is_none());
}

/// "throws for unset keys via getContext"
#[test]
fn throws_for_unset_keys_via_getcontext() {
    let ctx = ContextContainer::new();
    let error = ctx.require(&SESSION_KEY).expect_err("unset");
    assert_eq!(error.to_string(), "Context key \"eve.session\" is not set.");
}

/// "reports hasContext correctly"
#[test]
fn reports_hascontext_correctly() {
    let mut ctx = ContextContainer::new();
    assert!(!ctx.has(&SESSION_KEY));
    ctx.set(&SESSION_KEY, create_test_session(None, None));
    assert!(ctx.has(&SESSION_KEY));
}

// ---------------------------------------------------------------------------------------------
// buildRunContext
// ---------------------------------------------------------------------------------------------

fn test_auth() -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": {},
        "authenticator": "test",
        "principalId": "user-1",
        "principalType": "user",
    }))
    .unwrap()
}

async fn bundle() -> CompiledBundle {
    support::bundle::install_bundle().await;
    adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .unwrap()
}

fn run(kind: &str, message: Option<&str>, mode: RunMode) -> RunInput {
    RunInput::new(
        ChannelAdapter::bare(kind),
        None,
        RunInputMessage {
            local_allowance: None,
            message: message.map(UserContent::text),
            ..Default::default()
        },
        mode,
    )
}

/// "defers prewarm initiator identity unless explicitly forwarded (%s)"
#[tokio::test]
async fn defers_prewarm_initiator_identity_unless_explicitly_forwarded() {
    for initiator_auth in [None, Some(test_auth())] {
        let input = RunInput {
            auth: Some(test_auth()),
            initiator_auth: initiator_auth.clone().map(Some),
            ..run("http", None, RunMode::Conversation)
        };
        let ctx = build_run_context(bundle().await, &input).unwrap();
        assert_eq!(ctx.get(&AUTH_KEY), Some(&Some(test_auth())));
        assert_eq!(ctx.has(&INITIATOR_AUTH_KEY), initiator_auth.is_some());
        assert_eq!(
            ctx.get(&INITIATOR_AUTH_KEY).cloned().flatten(),
            initiator_auth
        );
    }
}

/// "seeds auth from the run input"
#[tokio::test]
async fn seeds_auth_from_the_run_input() {
    let input = RunInput {
        auth: Some(test_auth()),
        continuation_token: Some("t".into()),
        ..run("http", Some("hi"), RunMode::Conversation)
    };
    let ctx = build_run_context(bundle().await, &input).unwrap();
    assert_eq!(ctx.require(&AUTH_KEY).unwrap(), &Some(test_auth()));
    assert_eq!(
        ctx.require(&CONTINUATION_HOOK_TOKENS_KEY).unwrap(),
        &vec!["t".to_string()]
    );
    assert!(ctx.get(&SESSION_ID_KEY).is_none());
}

/// "seeds null auth when the run input has null auth"
#[tokio::test]
async fn seeds_null_auth_when_the_run_input_has_null_auth() {
    let input = RunInput {
        continuation_token: Some("t".into()),
        ..run("http", Some("hi"), RunMode::Conversation)
    };
    let ctx = build_run_context(bundle().await, &input).unwrap();
    assert_eq!(ctx.require(&AUTH_KEY).unwrap(), &None);
}

/// "inherits schedule provenance independently from run auth"
#[tokio::test]
async fn inherits_schedule_provenance_independently_from_run_auth() {
    let bundle = bundle().await;
    let mut scope = ContextContainer::new();
    scope.set(&SCHEDULE_ID_KEY, "dynamic-tasks".to_string());
    let input = RunInput {
        auth: Some(test_auth()),
        ..run(
            "channel:slack",
            Some("run the scheduled task"),
            RunMode::Conversation,
        )
    };

    let ctx = with_context(&share(scope), || build_run_context(bundle, &input)).unwrap();

    assert_eq!(ctx.require(&AUTH_KEY).unwrap(), &Some(test_auth()));
    assert_eq!(ctx.require(&SCHEDULE_ID_KEY).unwrap(), "dynamic-tasks");
}

/// "resolves an ordinary send policy %s" (`undefined`, `auto`, `cohort`).
#[tokio::test]
async fn resolves_an_ordinary_send_policy() {
    use adam_protocol::TaskDeliveryPolicy;
    for policy in [
        None,
        Some(TaskDeliveryPolicy::Auto),
        Some(TaskDeliveryPolicy::Cohort),
    ] {
        let input = RunInput {
            task_delivery_policy: policy,
            ..run("http", Some("Report"), RunMode::Conversation)
        };
        let ctx = build_run_context(bundle().await, &input).unwrap();
        assert_eq!(
            ctx.get(&adam_context::keys::TASK_DELIVERY_POLICY_KEY)
                .copied(),
            Some(policy.unwrap_or(TaskDeliveryPolicy::Auto)),
            "{policy:?}"
        );
    }
}

/// eve `channel/schedule.test.ts`: "uses the schedule default unless send supplies %s"
/// (`undefined`, `auto`, `cohort`), at the run-context half: a session created inside a schedule
/// dispatch resolves an omitted policy to `cohort`. The dispatcher forwards the send's policy
/// (`ProactiveSendOptions::task_delivery_policy`) onto the created run unchanged.
#[tokio::test]
async fn uses_the_schedule_default_unless_send_supplies_a_policy() {
    use adam_protocol::TaskDeliveryPolicy;
    for policy in [
        None,
        Some(TaskDeliveryPolicy::Auto),
        Some(TaskDeliveryPolicy::Cohort),
    ] {
        let bundle = bundle().await;
        let mut scope = ContextContainer::new();
        scope.set(&SCHEDULE_ID_KEY, "daily-report".to_string());
        let input = RunInput {
            task_delivery_policy: policy,
            ..run("channel:slack", Some("Report"), RunMode::Conversation)
        };
        let ctx = with_context(&share(scope), || build_run_context(bundle, &input)).unwrap();
        assert_eq!(
            ctx.get(&adam_context::keys::TASK_DELIVERY_POLICY_KEY)
                .copied(),
            Some(policy.unwrap_or(TaskDeliveryPolicy::Cohort)),
            "{policy:?}"
        );
    }
}

/// "inherits schedule provenance but not its delivery policy in child sessions"
#[tokio::test]
async fn inherits_schedule_provenance_but_not_its_delivery_policy_in_child_sessions() {
    use adam_protocol::TaskDeliveryPolicy;
    let bundle = bundle().await;
    let mut scope = ContextContainer::new();
    scope.set(&SCHEDULE_ID_KEY, "automatic-reports".to_string());
    scope.set(
        &adam_context::keys::TASK_DELIVERY_POLICY_KEY,
        TaskDeliveryPolicy::Auto,
    );
    let input = RunInput {
        auth: Some(test_auth()),
        parent: Some(
            serde_json::from_value(json!({
                "callId": "call-1",
                "rootSessionId": "root-session",
                "sessionId": "parent-session",
                "turn": { "id": "turn-1", "sequence": 0 },
            }))
            .unwrap(),
        ),
        ..run("subagent", Some("Prepare report A"), RunMode::Task)
    };

    let ctx = with_context(&share(scope), || build_run_context(bundle, &input)).unwrap();

    assert_eq!(ctx.require(&SCHEDULE_ID_KEY).unwrap(), "automatic-reports");
    assert_eq!(
        ctx.get(&adam_context::keys::TASK_DELIVERY_POLICY_KEY)
            .copied(),
        Some(TaskDeliveryPolicy::Cohort)
    );
}

/// "stores a title only for top-level sessions"
#[tokio::test]
async fn stores_a_title_only_for_top_level_sessions() {
    let root = build_run_context(
        bundle().await,
        &run(
            "http",
            Some("Investigate the incident"),
            RunMode::Conversation,
        ),
    )
    .unwrap();
    let child_input = RunInput {
        parent: Some(
            serde_json::from_value(json!({
                "callId": "call-1",
                "rootSessionId": "root-session",
                "sessionId": "parent-session",
                "turn": { "id": "turn-1", "sequence": 0 },
            }))
            .unwrap(),
        ),
        ..run("subagent", Some("Delegated prompt"), RunMode::Task)
    };
    let child = build_run_context(bundle().await, &child_input).unwrap();

    assert_eq!(
        root.get(&SESSION_TITLE_KEY).map(String::as_str),
        Some("Investigate the incident")
    );
    assert!(child.get(&SESSION_TITLE_KEY).is_none());
}

/// "does not invent a continuation for an ID-only run"
#[tokio::test]
async fn does_not_invent_a_continuation_for_an_id_only_run() {
    let ctx = build_run_context(
        bundle().await,
        &run("http", Some("hi"), RunMode::Conversation),
    )
    .unwrap();
    assert!(ctx.get(&CONTINUATION_TOKEN_KEY).is_none());
    assert!(ctx.get(&CONTINUATION_HOOK_TOKENS_KEY).is_none());
}

/// "does not throw when channel has no onContext"
#[tokio::test]
async fn does_not_throw_when_channel_has_no_oncontext() {
    let input = RunInput {
        continuation_token: Some("t".into()),
        ..run("http", Some("hi"), RunMode::Conversation)
    };
    assert!(build_run_context(bundle().await, &input).is_ok());
}

/// "does not seed SessionIdKey"
#[tokio::test]
async fn does_not_seed_sessionidkey() {
    let input = RunInput {
        continuation_token: Some("t".into()),
        ..run("http", Some("hi"), RunMode::Conversation)
    };
    let ctx = build_run_context(bundle().await, &input).unwrap();
    assert!(ctx.get(&SESSION_ID_KEY).is_none());
}

/// "seeds inherited private activity observer configuration"
#[tokio::test]
async fn seeds_inherited_private_activity_observer_configuration() {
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
    let input = RunInput {
        activity_observer: Some(serde_json::from_value(observer.clone()).unwrap()),
        ..run("subagent", Some("hi"), RunMode::Task)
    };
    let ctx = build_run_context(bundle().await, &input).unwrap();
    assert_eq!(to_json(ctx.get(&ACTIVITY_OBSERVER_KEY).unwrap()), observer);
}

/// "grafts parent custom metadata and inherits the conversation audience"
#[tokio::test]
async fn grafts_parent_custom_metadata_and_inherits_the_conversation_audience() {
    let parent_metadata = json!({ "threadTs": "1234.5678", "userId": "U123" });
    let inherited = json!({
        "audience": "public",
        "channel": { "kind": "channel:slack", "name": "slack" },
        "environment": "production",
        "mode": "conversation",
        "principalType": "user",
    });
    let input = RunInput {
        channel_metadata: Some(
            serde_json::from_value(json!({ "kind": "channel:slack", "metadata": parent_metadata }))
                .unwrap(),
        ),
        inherited_conversation: Some(serde_json::from_value(inherited.clone()).unwrap()),
        continuation_token: Some("t".into()),
        ..run("subagent", Some("hi"), RunMode::Task)
    };
    let mut ctx = build_run_context(bundle().await, &input).unwrap();

    let projection = ctx.get(&CHANNEL_INSTRUMENTATION_KEY).unwrap();
    assert_eq!(projection.kind, "subagent");
    assert_eq!(
        JsonValue::Object(projection.metadata.clone()),
        parent_metadata
    );
    let mut expected = inherited.clone();
    expected["channel"] = json!({ "kind": "subagent" });
    expected["mode"] = json!("task");
    expected["principalType"] = json!("anonymous");
    assert_eq!(
        to_json(ctx.get(&CONVERSATION_CONTEXT_KEY).unwrap()),
        expected
    );

    let adapter = ChannelAdapter {
        state: json!({ "persisted": true }).as_object().cloned(),
        ..ChannelAdapter::bare("subagent")
    };
    set_channel_context(&mut ctx, adapter);
    assert_eq!(
        JsonValue::Object(
            ctx.get(&CHANNEL_INSTRUMENTATION_KEY)
                .unwrap()
                .metadata
                .clone()
        ),
        parent_metadata
    );
}

/// "uses the adapter's own projection when channelMetadata is not provided"
#[tokio::test]
async fn uses_the_adapter_s_own_projection_when_channelmetadata_is_not_provided() {
    let input = RunInput {
        continuation_token: Some("t".into()),
        ..run("http", Some("hi"), RunMode::Conversation)
    };
    let ctx = build_run_context(bundle().await, &input).unwrap();
    let projection = ctx
        .get(&CHANNEL_INSTRUMENTATION_KEY)
        .expect("the adapter's projection");
    assert_eq!(projection.kind, "http");
    assert!(projection.metadata.is_empty());
}

/// "keeps forwarded origin policy separate from inherited channel metadata"
#[tokio::test]
async fn keeps_forwarded_origin_policy_separate_from_inherited_channel_metadata() {
    let policy = json!({
        "ceiling": { "recordInputs": false, "recordOutputs": true },
        "originAudience": "private",
    });
    let input = RunInput {
        channel_metadata: Some(
            serde_json::from_value(json!({ "kind": "eve", "metadata": {} })).unwrap(),
        ),
        parent_trace_context: Some(
            serde_json::from_value(json!({
                "forwardedTracePolicy": policy,
                "spanId": "1".repeat(16),
                "traceFlags": 1,
                "traceId": "2".repeat(32),
            }))
            .unwrap(),
        ),
        ..run("eve", Some("hi"), RunMode::Task)
    };
    let ctx = build_run_context(bundle().await, &input).unwrap();
    assert_eq!(
        to_json(
            &ctx.get(&PARENT_TRACE_CONTEXT_KEY)
                .unwrap()
                .forwarded_trace_policy
        ),
        policy
    );
    assert_eq!(
        to_json(&ctx.get(&CONVERSATION_CONTEXT_KEY).unwrap().audience),
        json!("private")
    );
}
