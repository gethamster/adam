//! Actual outbound default prompt messages retain native head and send acknowledgement semantics.
use super::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::defaults::default_prompt_refresh;
use adam_channel::next_prompt::{PromptEventCoordinates, PromptViewEntry, bind_prompt_view};
use serde_json::json;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

fn config(server: &MockServer) -> TwilioChannelConfig {
    TwilioChannelConfig {
        credentials: Some(TwilioCredentials {
            account_sid: Some("AC-fixture".into()),
            auth_token: Some("fixture-auth".into()),
        }),
        api: TwilioApiOptions {
            api_base_url: Some(server.uri()),
            ..Default::default()
        },
        messaging: Some(TwilioMessagingConfig {
            from: Some("+15550000001".into()),
            ..Default::default()
        }),
        ..TwilioChannelConfig::new("*")
    }
}
fn row(id: &str, owner: &str, sequence: u64, kind: &str) -> PromptViewEntry {
    PromptViewEntry {
        request: serde_json::from_value(json!({"kind":kind,"requestId":id,"prompt":id,
            "options":[{"id":"yes","label":"Yes"},{"id":"no","label":"No"}],
            "action":{"kind":"tool-call","callId":id,"toolName":"ask","input":{}}}))
        .unwrap(),
        owner_key: owner.into(),
        event: Some(PromptEventCoordinates {
            sequence,
            step_index: 0,
            turn_id: format!("turn_{sequence}"),
        }),
    }
}
fn channel(config: &TwilioChannelConfig) -> ChannelContext<TwilioContext> {
    let state = Arc::new(parking_lot::Mutex::new(state_to_json(
        &TwilioChannelState {
            from: Some("+15550000002".into()),
            to: Some("+15550000001".into()),
            ..Default::default()
        },
    )));
    let context = rebuild_twilio_context(&state, config).unwrap();
    let ctx = adam_context::share(adam_context::ContextContainer::new());
    ChannelContext {
        channel: Arc::new(context),
        state,
        session: adam_channel::build_session_handle(ctx.clone()),
        ctx,
    }
}
fn bind(channel: &ChannelContext<TwilioContext>, rows: Vec<PromptViewEntry>) {
    bind_prompt_view(
        &mut channel.ctx.lock(),
        rows,
        BTreeSet::new(),
        BTreeMap::new(),
    )
    .unwrap();
}
fn roundtrip(channel: &ChannelContext<TwilioContext>) {
    let state = state_from_json(&channel.state.lock());
    assert!(state.prompt_queue.is_some());
    *channel.state.lock() = state_to_json(&state);
}

fn session_context(
    channel: &ChannelContext<TwilioContext>,
) -> Arc<dyn adam_definitions::SessionContext> {
    use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY, SESSION_KEY, Session};
    let mut ctx = channel.ctx.lock();
    ctx.set(&SESSION_ID_KEY, "parent".into());
    ctx.set(&AUTH_KEY, None);
    ctx.set(
        &SESSION_KEY,
        Session {
            auth: Default::default(),
            parent: None,
            session_id: "parent".into(),
            turn: adam_protocol::SessionTurn {
                id: "turn_1".into(),
                sequence: 1,
            },
        },
    );
    Arc::new(adam_context::callback_context::build_callback_context_from(&*ctx).unwrap())
}

#[tokio::test]
async fn twilio_default_wiring_sends_only_one_numbered_native_head_and_advances_after_restore() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({"sid":"SM-positive"})))
        .mount(&server)
        .await;
    let config = config(&server);
    let definition = twilio_channel(config.clone());
    assert!(definition.event_names.contains(&"input.requested"));
    let channel = channel(&config);
    bind(
        &channel,
        vec![
            row("a", "owner-a", 1, "question"),
            row("b", "owner-b", 2, "tool-approval"),
        ],
    );
    crate::defaults::default_input_requested(
        adam_protocol::InputRequestedData {
            requests: vec![row("b", "owner-b", 2, "tool-approval").request],
            sequence: 2,
            step_index: 0,
            turn_id: "turn_2".into(),
        },
        channel.clone(),
        session_context(&channel),
    )
    .await
    .unwrap();
    roundtrip(&channel);
    default_prompt_refresh(channel.clone()).await.unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    bind(&channel, vec![row("b", "owner-b", 2, "tool-approval")]);
    default_prompt_refresh(channel.clone()).await.unwrap();
    bind(&channel, vec![row("a", "replacement-a", 3, "question")]);
    default_prompt_refresh(channel).await.unwrap();
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 3);
    for (request, head) in requests.iter().zip(["a", "b", "a"]) {
        let form: BTreeMap<String, String> = url::form_urlencoded::parse(&request.body)
            .into_owned()
            .collect();
        assert_eq!(form["Body"], format!("{head}\n\n1. Yes\n2. No"));
        assert_eq!(form["To"], "+15550000002");
        assert_eq!(form["From"], "+15550000001");
    }
}

#[tokio::test]
async fn twilio_retries_only_explicit_validation_rejection_and_never_marks_unknown_results_shown() {
    for (status, body, retryable, accepted) in [
        (201, json!({"sid":"SM-positive"}), false, true),
        (
            400,
            json!({"code":21211,"message":"Invalid To"}),
            true,
            false,
        ),
        (400, json!({"code":99999}), false, false),
        (503, json!({"code":21211}), false, false),
        (200, json!({}), false, false),
        (200, json!("malformed response"), false, false),
    ] {
        let server = MockServer::start().await;
        let count = Arc::new(AtomicUsize::new(0));
        let captured = count.clone();
        Mock::given(method("POST"))
            .respond_with(move |_request: &wiremock::Request| {
                if captured.fetch_add(1, Ordering::SeqCst) == 0 {
                    ResponseTemplate::new(status).set_body_json(body.clone())
                } else {
                    ResponseTemplate::new(201).set_body_json(json!({"sid":"SM-next"}))
                }
            })
            .mount(&server)
            .await;
        let channel = channel(&config(&server));
        bind(&channel, vec![row("a", "owner-a", 1, "question")]);
        let result = default_prompt_refresh(channel.clone()).await;
        assert_eq!(result.is_ok(), accepted || retryable);
        roundtrip(&channel);
        default_prompt_refresh(channel.clone()).await.unwrap();
        assert_eq!(count.load(Ordering::SeqCst), if retryable { 2 } else { 1 });
        if !accepted && !retryable {
            // An acknowledged budget interruption cannot make an earlier unknown send safe to replay.
            bind(
                &channel,
                vec![
                    row("a", "owner-a", 1, "question"),
                    row("limit", "budget", 2, "session-limit"),
                ],
            );
            default_prompt_refresh(channel.clone()).await.unwrap();
            bind(&channel, vec![row("a", "owner-a", 1, "question")]);
            roundtrip(&channel);
            default_prompt_refresh(channel).await.unwrap();
            assert_eq!(count.load(Ordering::SeqCst), 2);
        }
    }
}
