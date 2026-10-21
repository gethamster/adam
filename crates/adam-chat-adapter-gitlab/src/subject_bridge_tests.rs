//! Actual native bridge context/event/delivery path, with two receiving GitLab credentials.
use super::subject_tests::{adapter, public, raw};
use adam_channel::define_channel::{ChannelContext, ChannelEvents};
use adam_channel_chat::{ChatSdkChannelConfig, ChatSdkChannelContext, chat_channel};
use adam_chat_adapter::{ChatAdapter, MemoryState, SerializedThread};
use adam_protocol::{AssistantStepFinishReason, MessageCompletedData, StreamEventBody};
use serde_json::json;
use std::sync::Arc;
use wiremock::{Mock, MockServer, Request, ResponseTemplate, matchers::method};

fn container(id: &str) -> adam_context::SharedContext {
    use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY, SESSION_KEY, Session as ContextSession};
    let mut context = adam_context::ContextContainer::new();
    context.set(&SESSION_ID_KEY, id.to_owned());
    context.set(&AUTH_KEY, None);
    context.set(
        &SESSION_KEY,
        ContextSession {
            auth: adam_protocol::SessionAuth::default(),
            parent: None,
            session_id: id.into(),
            turn: adam_protocol::SessionTurn {
                id: "turn-1".into(),
                sequence: 1,
            },
        },
    );
    adam_context::share(context)
}
fn event() -> StreamEventBody {
    StreamEventBody::MessageCompleted(MessageCompletedData {
        finish_reason: AssistantStepFinishReason::Stop,
        message: Some("done".into()),
        sequence: 1,
        step_index: 0,
        turn_id: "turn-1".into(),
    })
}

#[tokio::test]
async fn current_message_uses_receiving_credentials_and_fresh_authorized_delivery_in_cached_context()
 {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(|request: &Request| {
            assert_eq!(request.url.path(), "/api/v4/projects/42/issues/3");
            let title = match request.headers["authorization"].to_str().unwrap() {
                "Bearer token-A" => "Owner A",
                "Bearer token-B" => "Owner B",
                other => panic!("unexpected bearer: {other}"),
            };
            ResponseTemplate::new(200).set_body_json(public(title))
        })
        .mount(&server)
        .await;
    let observed = Arc::new(parking_lot::Mutex::new(Vec::new()));
    for (token, session, title) in [
        ("token-A", "session-A", "Owner A"),
        ("token-B", "session-B", "Owner B"),
    ] {
        let provider = adapter(&server, token);
        let mut config = ChatSdkChannelConfig::new("helper", Arc::new(MemoryState::new()));
        config
            .adapters
            .insert("gitlabAlias".into(), provider.clone());
        // Same adapter name, different exact Arc: a delivered alias must not change ownership.
        config
            .adapters
            .insert("foreign".into(), adapter(&server, "token-other"));
        config.events = Some(ChannelEvents::default().message_completed({
            let observed = observed.clone();
            move |_: MessageCompletedData, channel: ChannelContext<ChatSdkChannelContext>, ctx| {
                let observed = observed.clone();
                async move {
                    let message = channel
                        .channel
                        .current_message_handle()?
                        .ok_or("missing current message")?;
                    let subject = message.subject().await.ok_or("missing subject")?;
                    observed.lock().push((
                        message.id.clone(),
                        subject.title.unwrap(),
                        ctx.session().id.clone(),
                    ));
                    Ok(())
                }
            }
        }));
        let bridge = chat_channel(config);
        let message = provider.parse_message(&raw(9)).unwrap();
        let mut thread = SerializedThread::new("gitlabAlias", "gitlab:42", &message.thread_id);
        thread.current_message = Some(message);
        let state =
            json!({"thread":thread,"anchorMessageId":"keep-anchor","streamText":"keep-buffer"})
                .as_object()
                .unwrap()
                .clone();
        let adapter = bridge.channel.adapter.merge_state(&state);
        let context = adam_channel::build_adapter_context(&adapter, container(session));
        adam_context::scoped(
            context.ctx.clone(),
            adapter.behavior.on_event(&event(), &context),
        )
        .await
        .unwrap();
        // Deliver through the existing context, whose extension has already been cached.
        thread.current_message = Some(provider.parse_message(&raw(10)).unwrap());
        let payload: adam_protocol::DeliverPayload = serde_json::from_value(
            json!({"message":"next", "state":{"thread":thread,"anchorMessageId":"forged"}}),
        )
        .unwrap();
        adapter.behavior.deliver(&payload, &context).await.unwrap();
        adam_context::scoped(
            context.ctx.clone(),
            adapter.behavior.on_event(&event(), &context),
        )
        .await
        .unwrap();
        assert_eq!(
            observed.lock().last(),
            Some(&("10".into(), title.into(), session.into()))
        );
        assert_eq!(context.state_snapshot()["anchorMessageId"], "keep-anchor");
        assert_eq!(context.state_snapshot()["streamText"], "keep-buffer");
        let before = context.state_snapshot();
        for mutation in ["foreign", "thread", "current"] {
            let mut bad = thread.clone();
            match mutation {
                "foreign" => bad.adapter_name = "foreign".into(),
                "thread" => bad.id = "gitlab:42:issue:4:abc123".into(),
                _ => {
                    bad.current_message.as_mut().unwrap().thread_id =
                        "gitlab:42:issue:4:abc123".into()
                }
            }
            let payload =
                serde_json::from_value(json!({"message":"wrong", "state":{"thread":bad}})).unwrap();
            assert!(adapter.behavior.deliver(&payload, &context).await.is_err());
            assert_eq!(context.state_snapshot(), before);
        }
    }
    assert_eq!(observed.lock().len(), 4);
    assert_eq!(server.received_requests().await.unwrap().len(), 4);
}

#[tokio::test]
async fn initially_empty_cached_context_accepts_one_thread_then_fences_retargeting_and_null_patches()
 {
    let server = MockServer::start().await;
    let provider = adapter(&server, "token-A");
    let mut config = ChatSdkChannelConfig::new("helper", Arc::new(MemoryState::new()));
    config
        .adapters
        .insert("gitlabAlias".into(), provider.clone());
    let bridge = chat_channel(config);
    let adapter = bridge.channel.adapter.clone();
    let context =
        adam_channel::build_adapter_context(&adapter, container("session-initially-empty"));
    // First deliver creates and caches a context while its serialized thread is still null.
    let mut thread = SerializedThread::new("gitlabAlias", "gitlab:42", "gitlab:42:issue:3:abc123");
    thread.current_message = Some(provider.parse_message(&raw(9)).unwrap());
    let payload =
        serde_json::from_value(json!({"message":"first","state":{"thread":thread}})).unwrap();
    adapter.behavior.deliver(&payload, &context).await.unwrap();
    assert_eq!(
        context.state_snapshot()["thread"],
        serde_json::to_value(&thread).unwrap()
    );
    let before = context.state_snapshot();
    let mut wrong = thread.clone();
    wrong.id = "gitlab:42:issue:4:abc123".into();
    let mut wrong_channel = thread.clone();
    wrong_channel.channel_id = "gitlab:99".into();
    let mut wrong_dm = thread.clone();
    wrong_dm.is_dm = true;
    let mut wrong_visibility = thread.clone();
    wrong_visibility.channel_visibility = Some(adam_chat_adapter::ChannelVisibility::Private);
    for value in [
        json!(null),
        json!(wrong),
        json!(wrong_channel),
        json!(wrong_dm),
        json!(wrong_visibility),
        json!({"_type":"wrong"}),
    ] {
        let payload =
            serde_json::from_value(json!({"message":"invalid","state":{"thread":value}})).unwrap();
        assert!(adapter.behavior.deliver(&payload, &context).await.is_err());
        assert_eq!(context.state_snapshot(), before);
    }
    // Unrelated state patches cannot clear the bound thread or forge streaming state.
    let payload = serde_json::from_value(
        json!({"message":"no thread patch","state":{"anchorMessageId":"forged"}}),
    )
    .unwrap();
    adapter.behavior.deliver(&payload, &context).await.unwrap();
    assert_eq!(context.state_snapshot(), before);
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn warm_delivery_preserves_audience_and_public_authorization_after_reconstruction() {
    use adam_chat_adapter::ChannelVisibility;
    use adam_protocol::{AuthorizationRequiredData, ChannelAudience};
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({"id":99})))
        .mount(&server)
        .await;
    let mut failures = Vec::new();
    for mutation in ["channel", "dm", "visibility"] {
        let provider = adapter(&server, "token-A");
        let mut config = ChatSdkChannelConfig::new("helper", Arc::new(MemoryState::new()));
        config
            .adapters
            .insert("gitlabAlias".into(), provider.clone());
        let bridge = chat_channel(config);
        let mut thread =
            SerializedThread::new("gitlabAlias", "gitlab:42", "gitlab:42:issue:3:abc123");
        thread.channel_visibility = Some(ChannelVisibility::Workspace);
        thread.current_message = Some(provider.parse_message(&raw(9)).unwrap());
        let initial = json!({"thread":thread}).as_object().unwrap().clone();
        let receiving = bridge.channel.adapter.merge_state(&initial);
        let context = adam_channel::build_adapter_context(&receiving, container(mutation));
        thread.current_message = Some(provider.parse_message(&raw(10)).unwrap());
        let valid =
            serde_json::from_value(json!({"message":"next","state":{"thread":thread}})).unwrap();
        receiving.behavior.deliver(&valid, &context).await.unwrap();
        let before = context.state_snapshot();
        let mut forged = thread.clone();
        match mutation {
            "channel" => forged.channel_id = "gitlab:99".into(),
            "dm" => forged.is_dm = true,
            _ => forged.channel_visibility = Some(ChannelVisibility::Private),
        }
        let invalid =
            serde_json::from_value(json!({"message":"forged","state":{"thread":forged}})).unwrap();
        let rejected = receiving
            .behavior
            .deliver(&invalid, &context)
            .await
            .is_err();
        let after = context.state_snapshot();
        let restored: SerializedThread = serde_json::from_value(after["thread"].clone()).unwrap();
        let public =
            adam_channel_chat::chat_sdk_audience(Some(&restored)) == ChannelAudience::Public;
        // Reconstruct a new context as on a later turn; a forged DM flag must not publish
        // the private challenge URL/code to this original public provider thread.
        let fresh = bridge.channel.adapter.merge_state(&after);
        let fresh_context = adam_channel::build_adapter_context(&fresh, container(mutation));
        let event = StreamEventBody::AuthorizationRequired(AuthorizationRequiredData {
            authorization: Some(adam_protocol::ConnectionAuthorizationChallenge {
                display_name: Some("Fixture connection".into()),
                instructions: None,
                url: Some("https://connect.example/fixture-private".into()),
                user_code: Some("FIXTURE-PRIVATE-CODE".into()),
                expires_at: None,
            }),
            attempt_id: None,
            principal_id: None,
            principal_identity: None,
            candidate_id: None,
            description: "fixture".into(),
            name: "fixture".into(),
            sequence: 0,
            step_index: 0,
            turn_id: "turn-1".into(),
            webhook_url: None,
        });
        adam_context::scoped(
            fresh_context.ctx.clone(),
            fresh.behavior.on_event(&event, &fresh_context),
        )
        .await
        .unwrap();
        let requests = server.received_requests().await.unwrap();
        let request = requests.last().unwrap();
        assert_eq!(
            request.url.path(),
            "/api/v4/projects/42/issues/3/discussions/abc123/notes"
        );
        let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
        let text = body["body"].as_str().unwrap();
        let safe_prompt = text.contains("Continue in a direct message")
            && !text.contains("fixture-private")
            && !text.contains("FIXTURE-PRIVATE-CODE");
        if !rejected || after != before || !public || !safe_prompt {
            failures.push(format!("{mutation}: rejected={rejected}, unchanged={}, public={public}, safe_prompt={safe_prompt}", after == before));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("; "));
    assert_eq!(server.received_requests().await.unwrap().len(), 3);
}
