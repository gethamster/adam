//! Cases ported 1:1 from eve `channel/cross-channel-receive.test.ts`. The two `@ts-expect-error`
//! cases ("accepts a Slack channel whose receive target is a closed interface", "requires an eve
//! channel reference at compile time") are type-level: `CrossChannelToFn` only accepts a
//! `&dyn ChannelExport`, so a string or bare object reference does not compile.

use std::sync::Arc;

use parking_lot::Mutex;
use serde_json::json;

use super::*;
use crate::define_channel::{ChannelDefinition, define_channel};
use crate::http::ChannelResponse;
use crate::routes::post;
use crate::session::{SessionHandleMetadata, create_attach_session_fn};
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
    let attach = create_attach_session_fn(
        Arc::new(RecordingRuntime::default()),
        SessionHandleMetadata::default(),
    );
    let definition = define_channel(
        ChannelDefinition::<()>::new(vec![post(path.to_string(), |_request, _args| async {
            Ok(ChannelResponse::text(http::StatusCode::OK, "ok"))
        })])
        .kind_hint(name)
        .receive(move |input, _ctx| {
            recorded.lock().push(input);
            let session = attach("sess_1");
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
                auth: Some(auth("u")),
                turn_policy: None,
            },
        )
        .await
        .unwrap();

    assert_eq!(session.id, "sess_1");
    let calls = slack.calls.lock();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].message, UserContent::text("hello"));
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
                auth: Some(auth.clone()),
                turn_policy: None,
            },
        )
        .await
        .unwrap();

    assert_eq!(slack.calls.lock()[0].auth, Some(auth));
}
