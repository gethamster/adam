//! Cases ported 1:1 from eve `channel/cross-channel-receive.test.ts`. The two `@ts-expect-error`
//! cases ("accepts a Slack channel whose receive target is a closed interface", "requires an eve
//! channel reference at compile time") are type-level: `CrossChannelToFn` only accepts a
//! `&dyn ChannelExport`, so a string or bare object reference does not compile.

use std::sync::Arc;

use adam_protocol::SessionAuthContext;
use parking_lot::Mutex;
use serde_json::json;

use super::*;
use crate::define_channel::{ChannelDefinition, define_channel};
use crate::http::ChannelResponse;
use crate::routes::post;
use crate::testing::RecordingRuntime;

type Calls = Arc<Mutex<Vec<ReceiveInput>>>;

struct TestChannel {
    target: CrossChannelTarget,
    calls: Calls,
    definition: Channel,
}

fn make_channel(name: &str) -> TestChannel {
    make_channel_with_path(name, &format!("/{name}"))
}

fn make_channel_with_path(name: &str, path: &str) -> TestChannel {
    let calls: Calls = Arc::default();
    let recorded = calls.clone();
    let definition = define_channel(
        ChannelDefinition::<()>::new(vec![post(path.to_string(), |_request, _args| async {
            Ok(ChannelResponse::text(http::StatusCode::OK, "ok"))
        })])
        .kind_hint(name)
        .receive(move |input, _ctx| {
            recorded.lock().push(input);
            let session = crate::delivery::create_delivery(
                crate::testing::mock_delivery("sess_1"),
                Arc::new(RecordingRuntime::default()),
            )
            .unwrap();
            async move { Ok(session) }
        }),
    );
    TestChannel {
        target: CrossChannelTarget {
            name: name.to_string(),
            definition: definition.clone(),
            receive: definition.receive.clone(),
            adapter: Some(definition.adapter.clone()),
            turn_policy: None,
        },
        calls,
        definition,
    }
}

fn to_fn(channels: Vec<CrossChannelTarget>) -> CrossChannelToFn {
    create_cross_channel_to_fn(Arc::new(RecordingRuntime::default()), channels)
}

fn auth(principal_id: &str) -> SessionAuthContext {
    SessionAuthContext {
        attributes: Default::default(),
        authenticator: "app".to_string(),
        issuer: None,
        principal_id: principal_id.to_string(),
        principal_type: "user".to_string(),
        subject: None,
    }
}

#[tokio::test]
async fn delegates_to_the_target_channel_s_receive_with_a_per_target_send() {
    let slack = make_channel("slack");
    let to = to_fn(vec![slack.target.clone()]);

    let session = to(&*slack.definition, json!({ "channelId": "C1" }))
        .unwrap()
        .send(
            "hello",
            CrossChannelSendOptions {
                history: None,
                context: None,
                title: None,
                output_schema: None,
                idempotency_key: Some("outer-key".into()),
                task_delivery_policy: None,
                auth: Some(auth("u")),
                turn_policy: None,
            },
        )
        .await
        .unwrap();

    assert_eq!(session.receipt().session_id, "sess_1");
    let calls = slack.calls.lock();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].message, UserContent::text("hello"));
    assert_eq!(calls[0].idempotency_key.as_deref(), Some("outer-key"));
    assert_eq!(calls[0].target, json!({ "channelId": "C1" }));
    assert_eq!(calls[0].auth.as_ref().unwrap().principal_id, "u");
}

#[tokio::test]
async fn resolves_the_target_by_reference_identity_even_when_multiple_channels_are_registered() {
    let slack = make_channel("slack");
    let twilio = make_channel("twilio");
    let to = to_fn(vec![slack.target.clone(), twilio.target.clone()]);

    to(&*twilio.definition, json!({}))
        .unwrap()
        .send("ping", CrossChannelSendOptions::default())
        .await
        .unwrap();

    assert_eq!(twilio.calls.lock().len(), 1);
    assert!(slack.calls.lock().is_empty());
}

#[tokio::test]
async fn resolves_a_duplicated_compiled_channel_reference_by_its_unique_route_fingerprint() {
    let target = make_channel("target");
    // A second evaluation of the same channel module: a distinct compiled value with the same
    // routes.
    let duplicate = make_channel("target").definition;
    let to = to_fn(vec![target.target.clone()]);

    to(&*duplicate, json!({}))
        .unwrap()
        .send("ping", CrossChannelSendOptions::default())
        .await
        .unwrap();

    assert_eq!(target.calls.lock().len(), 1);
}

#[tokio::test]
async fn rejects_duplicated_compiled_channel_references_with_ambiguous_route_fingerprints() {
    let first = make_channel_with_path("first", "/same");
    let second = make_channel_with_path("second", "/same");
    let duplicate = make_channel_with_path("first", "/same").definition;
    let to = to_fn(vec![first.target.clone(), second.target.clone()]);

    let Err(error) = to(&*duplicate, json!({})) else {
        panic!("expected an ambiguous reference error");
    };
    assert!(
        error
            .to_string()
            .contains("matches multiple registered channels by route shape"),
        "{error}"
    );
}

#[tokio::test]
async fn throws_when_the_passed_channel_is_not_registered_in_this_agent() {
    let slack = make_channel("slack");
    let stranger = make_channel("stranger");
    let to = to_fn(vec![slack.target.clone()]);

    let Err(error) = to(&*stranger.definition, json!({})) else {
        panic!("expected an unregistered channel error");
    };
    assert!(
        error
            .to_string()
            .contains("not registered in this agent's channels"),
        "{error}"
    );
}

#[tokio::test]
async fn throws_when_the_target_channel_has_no_receive() {
    let mut slack = make_channel("slack");
    slack.target.receive = None;
    let to = to_fn(vec![slack.target.clone()]);

    let error = to(&*slack.definition, json!({}))
        .unwrap()
        .send("x", CrossChannelSendOptions::default())
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("does not implement receive"),
        "{error}"
    );
}

#[tokio::test]
async fn throws_when_the_target_channel_has_no_adapter() {
    let mut slack = make_channel("slack");
    slack.target.adapter = None;
    let to = to_fn(vec![slack.target.clone()]);

    let error = to(&*slack.definition, json!({}))
        .unwrap()
        .send("x", CrossChannelSendOptions::default())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("no adapter"), "{error}");
}

#[tokio::test]
async fn forwards_auth_to_the_target_receive_verbatim() {
    let slack = make_channel("slack");
    let to = to_fn(vec![slack.target.clone()]);
    let mut attributes = adam_protocol::AuthAttributes::new();
    attributes.insert(
        "incidentReference".to_string(),
        adam_protocol::AuthAttributeValue::One("INC-42".to_string()),
    );
    let auth = SessionAuthContext {
        attributes,
        authenticator: "incidentio".to_string(),
        issuer: None,
        principal_id: "actor".to_string(),
        principal_type: "service".to_string(),
        subject: None,
    };

    to(&*slack.definition, json!({}))
        .unwrap()
        .send(
            "go",
            CrossChannelSendOptions {
                history: None,
                context: None,
                title: None,
                output_schema: None,
                idempotency_key: None,
                task_delivery_policy: None,
                auth: Some(auth.clone()),
                turn_policy: None,
            },
        )
        .await
        .unwrap();

    assert_eq!(slack.calls.lock()[0].auth, Some(auth));
}

/// A channel whose `receive` hands the message to `from("alice").send(...)`, like eve's
/// `channel.receive.mockImplementation((input, { from }) => from("alice").send(...))`.
fn forwarding_channel(name: &str) -> (CrossChannelTarget, Channel) {
    let definition = define_channel(
        ChannelDefinition::<()>::new(vec![post(format!("/{name}"), |_request, _args| async {
            Ok(ChannelResponse::text(http::StatusCode::OK, "ok"))
        })])
        .kind_hint(name)
        .receive(|input, ctx| async move {
            ctx.from("alice")?
                .send_delivery(
                    input.message,
                    crate::channel_operations::ChannelSendOptions {
                        context: input.context,
                        history: input.history,
                        title: input.title,
                        idempotency_key: input.idempotency_key,
                        auth: input.auth,
                        output_schema: input.output_schema,
                        ..Default::default()
                    },
                )
                .await
        }),
    );
    (
        CrossChannelTarget {
            name: name.to_string(),
            definition: definition.clone(),
            receive: definition.receive.clone(),
            adapter: Some(definition.adapter.clone()),
            turn_policy: None,
        },
        definition,
    )
}

/// "defaults to auto when both the sender and receiver omit the task policy". The created run
/// carries no policy; `build_run_context` resolves that to `auto` (adam-session
/// `runtime_context_eve_ports.rs` `resolves_an_ordinary_send_policy`).
#[tokio::test]
async fn defaults_to_auto_when_both_the_sender_and_receiver_omit_the_task_policy() {
    let runtime = Arc::new(RecordingRuntime::unowned());
    let (target, definition) = forwarding_channel("reports");
    let session =
        create_cross_channel_to_fn(runtime.clone(), vec![target])(&*definition, json!({}))
            .unwrap()
            .send("Prepare reports", CrossChannelSendOptions::default())
            .await
            .unwrap();
    let created = runtime.created.lock();
    assert_eq!(created.len(), 1);
    assert_eq!(created[0].task_delivery_policy, None);
    assert!(created[0].parent.is_none());
    assert_eq!(session.receipt().session_id, "session-1");
}

/// "carries a cross-channel send policy through the receiver's local send".
#[tokio::test]
async fn carries_a_cross_channel_send_policy_through_the_receivers_local_send() {
    let runtime = Arc::new(RecordingRuntime::default());
    let (target, definition) = forwarding_channel("reports");
    create_cross_channel_to_fn(runtime.clone(), vec![target])(&*definition, json!({}))
        .unwrap()
        .send(
            "Prepare reports",
            CrossChannelSendOptions {
                context: None,
                title: None,
                idempotency_key: None,
                task_delivery_policy: Some(adam_protocol::TaskDeliveryPolicy::Cohort),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let created = runtime.created.lock();
    assert_eq!(created.len(), 1);
    assert_eq!(
        created[0].task_delivery_policy,
        Some(adam_protocol::TaskDeliveryPolicy::Cohort)
    );
    assert!(runtime.commands.lock().is_empty());
}

#[tokio::test]
async fn rejects_invalid_proactive_keys_before_entering_the_authored_receiver() {
    let channel = make_channel("guarded");
    let to = to_fn(vec![channel.target.clone()]);
    let target = to(
        &*channel.definition,
        json!({"initialMessage":"must not post"}),
    )
    .unwrap();
    for key in [String::new(), "🦀".repeat(129)] {
        let error = target
            .send(
                "work",
                CrossChannelSendOptions {
                    context: None,
                    title: None,
                    idempotency_key: Some(key),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains("idempotencyKey"), "{error}");
        assert!(channel.calls.lock().is_empty());
    }
    // UTF-16 validation accepts exactly 256 units and preserves the original bytes.
    let key = "🦀".repeat(128);
    target
        .send(
            "work",
            CrossChannelSendOptions {
                context: None,
                title: None,
                idempotency_key: Some(key.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        channel.calls.lock()[0].idempotency_key.as_deref(),
        Some(key.as_str())
    );
}

#[tokio::test]
async fn layer_neutral_send_options_use_the_same_registered_receiver_and_key_validation() {
    let registered = make_channel("native-options");
    let to = to_fn(vec![registered.target.clone()]);
    let options = adam_definitions::channel::CrossChannelSendOptions {
        history: None,
        context: None,
        title: None,
        output_schema: None,
        idempotency_key: Some("session-a:call-a:handoff".into()),
        auth: Some(auth("recipient")),
        turn_policy: None,
        task_delivery_policy: None,
    };
    let session = to(&*registered.definition, json!({"channelId":"C1"}))
        .unwrap()
        .send("native-neutral-options", options)
        .await
        .unwrap();
    assert_eq!(session.receipt().session_id, "sess_1");
    assert_eq!(registered.calls.lock().len(), 1);
    assert_eq!(
        registered.calls.lock()[0].idempotency_key.as_deref(),
        Some("session-a:call-a:handoff")
    );
    assert_eq!(
        registered.calls.lock()[0]
            .auth
            .as_ref()
            .unwrap()
            .principal_id,
        "recipient"
    );
}

#[tokio::test]
async fn forwards_only_the_requested_turn_schema_through_the_authored_receiver() {
    let schema = json!({"type":"object","properties":{"ok":{"type":"boolean"}}});
    for expected in [schema.clone(), serde_json::Value::Null] {
        let runtime = Arc::new(RecordingRuntime::unowned());
        let (target, definition) = forwarding_channel("reports");
        create_cross_channel_to_fn(runtime.clone(), vec![target])(&*definition, json!({}))
            .unwrap()
            .send(
                "work",
                CrossChannelSendOptions {
                    context: None,
                    title: None,
                    output_schema: expected.as_object().cloned(),
                    auth: Some(auth("alice")),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let created = runtime.created.lock();
        assert_eq!(
            created[0].input.output_schema,
            expected.as_object().cloned()
        );
        assert_eq!(created[0].auth, Some(auth("alice")));
    }
}

#[tokio::test]
async fn unsupported_profile_rejects_before_authored_receive_effects() {
    let channel = make_channel("target");
    let runtime = Arc::new(RecordingRuntime {
        unsupported_delivery: true,
        ..Default::default()
    });
    let to = create_cross_channel_to_fn(runtime.clone(), vec![channel.target.clone()]);
    let error = to(&*channel.definition, json!({}))
        .unwrap()
        .send("work", Default::default())
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("does not support delivery publication")
    );
    assert!(channel.calls.lock().is_empty());
    assert!(runtime.created.lock().is_empty());
    assert!(runtime.sends.lock().is_empty());
    let ctx = crate::testing::receive_context(&channel.definition, "target", runtime);
    let hook = channel.definition.receive.as_ref().unwrap();
    let input = ReceiveInput {
        history: None,
        context: None,
        title: None,
        target: json!({}),
        message: "work".into(),
        auth: None,
        output_schema: None,
        idempotency_key: None,
    };
    assert!(hook(input, ctx).await.is_err());
    assert!(channel.calls.lock().is_empty());
}

#[tokio::test]
async fn preserves_missing_empty_and_populated_caller_context_and_explicit_title() {
    for (context, title) in [
        (None, None),
        (Some(Vec::new()), Some("Empty context".to_string())),
        (
            Some(vec![
                "caller context".to_string(),
                "second context".to_string(),
            ]),
            Some("Caller title".to_string()),
        ),
    ] {
        let runtime = Arc::new(RecordingRuntime::default());
        let (target, definition) = forwarding_channel("reports");
        let to = create_cross_channel_to_fn(runtime.clone(), vec![target]);
        let work = to(&*definition, json!({}))
            .unwrap()
            .send(
                "work",
                CrossChannelSendOptions {
                    context: context.clone(),
                    title: title.clone(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(work.receipt().session_id, "session-1");
        let created = runtime.created.lock();
        assert_eq!(created.len(), 1);
        assert_eq!(created[0].input.context, context);
        assert_eq!(created[0].title, title);
    }
}

#[tokio::test]
async fn proactive_history_preserves_missing_empty_and_plain_roles() {
    let entries = vec![
        adam_protocol::SessionHistoryMessage {
            id: Some("app-user".into()),
            role: adam_protocol::SessionHistoryRole::User,
            text: "prior user".into(),
        },
        adam_protocol::SessionHistoryMessage {
            id: None,
            role: adam_protocol::SessionHistoryRole::Assistant,
            text: "prior assistant".into(),
        },
    ];
    for history in [None, Some(vec![]), Some(entries)] {
        let runtime = Arc::new(RecordingRuntime::default());
        let (target, definition) = forwarding_channel("history");
        create_cross_channel_to_fn(runtime.clone(), vec![target])(&*definition, json!({}))
            .unwrap()
            .send(
                "work",
                CrossChannelSendOptions {
                    history: history.clone(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(runtime.created.lock()[0].input.history, history);
    }
}
#[tokio::test]
async fn malformed_proactive_history_refuses_before_any_authored_receive_effect() {
    let duplicate = adam_protocol::SessionHistoryMessage {
        id: Some("same".into()),
        role: adam_protocol::SessionHistoryRole::User,
        text: "prior".into(),
    };
    for history in [
        vec![adam_protocol::SessionHistoryMessage {
            id: None,
            role: adam_protocol::SessionHistoryRole::User,
            text: " ".into(),
        }],
        vec![duplicate.clone(), duplicate],
    ] {
        let channel = make_channel("history");
        let runtime = Arc::new(RecordingRuntime::default());
        let error = create_cross_channel_to_fn(runtime.clone(), vec![channel.target.clone()])(
            &*channel.definition,
            json!({}),
        )
        .unwrap()
        .send(
            "work",
            CrossChannelSendOptions {
                history: Some(history.clone()),
                ..Default::default()
            },
        )
        .await
        .expect_err("invalid imported history");
        assert!(error.to_string().contains("history["));
        assert!(channel.calls.lock().is_empty());
        let ctx = crate::testing::receive_context(&channel.definition, "history", runtime.clone());
        let error = channel.definition.receive.as_ref().unwrap()(
            ReceiveInput {
                history: Some(history),
                context: None,
                title: None,
                output_schema: None,
                idempotency_key: None,
                message: "work".into(),
                target: json!({}),
                auth: None,
            },
            ctx,
        )
        .await
        .expect_err("direct receive validates before f is invoked");
        assert!(error.to_string().contains("history["));
        assert!(channel.calls.lock().is_empty());
        assert!(runtime.created.lock().is_empty());
    }
}
