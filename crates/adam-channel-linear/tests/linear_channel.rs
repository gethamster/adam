//! Transliterated from eve's `public/channels/linear/linearChannel.test.ts`.
//!
//! eve's test harness stubs `ChannelSource`/`from()` directly (`mockChannelContext`). adam's
//! `ChannelSource` only comes from `create_channel_operations`, which is backed by a real
//! `Runtime`; this file implements a minimal in-memory [`MockRuntime`] instead — its
//! `dispatch_continuation` always reports the address unowned, so every send exercises the same
//! "first contact creates a session" path an inbound Linear webhook takes in production, and the
//! mock's `create_session` records the exact `RunInput` (adapter state, auth, message, context,
//! continuation token) the test then asserts against.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_channel::GetEventStreamOptions;
use adam_channel::channel_address::ChannelAddressInput;
use adam_channel::channel_operations::create_channel_operations;
use adam_channel::compiled_channel::{ReceiveInput, as_compiled_channel};
use adam_channel::cross_channel_receive::create_cross_channel_to_fn;
use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::route_context::TypeMap;
use adam_channel::routes::{RouteHandlerArgs, WaitUntilFn};
use adam_channel::runtime::{
    EventStream, ResolvedContinuation, RunHandle, RunInput, Runtime, SharedRuntime,
};
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_protocol::{
    JsonObject, JsonValue, SessionCommand, SessionCommandResult, SessionSendCommandResult,
    UserContent,
};
use async_trait::async_trait;
use http::{Method, StatusCode};
use parking_lot::Mutex;
use url::Url;

use adam_channel_linear::*;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

const SECRET: &str = "linear-secret";

/// One captured `create_session` call.
#[derive(Clone, Debug)]
struct CapturedRun {
    output_schema: Option<adam_protocol::JsonObject>,
    continuation_token: Option<String>,
    /// Kept for parity with what a real dispatcher records; not asserted on directly here.
    #[allow(dead_code)]
    channel_name: Option<String>,
    state: Option<JsonObject>,
    auth: Option<adam_protocol::SessionAuthContext>,
    message: Option<UserContent>,
    context: Option<Vec<String>>,
    history: Option<Vec<adam_protocol::SessionHistoryMessage>>,
    title: Option<String>,
}

#[derive(Default)]
struct MockRuntime {
    runs: Mutex<Vec<CapturedRun>>,
}

#[async_trait]
impl Runtime for MockRuntime {
    fn supports_delivery_publication(&self) -> bool {
        true
    }

    async fn create_delivery(
        &self,
        input: RunInput,
    ) -> Result<adam_channel::delivery::AcceptedCommand, BoxError> {
        self.runs.lock().push(CapturedRun {
            output_schema: input.input.output_schema.clone(),
            continuation_token: input.continuation_token.clone(),
            channel_name: input.channel_name.clone(),
            state: input.adapter.state.clone(),
            auth: input.auth.clone(),
            message: input.input.message.clone(),
            context: input.input.context.clone(),
            history: input.input.history.clone(),
            title: input.title.clone(),
        });
        let session_id = "session_1".to_string();
        Ok(adam_channel::delivery::AcceptedCommand {
            receipt: adam_protocol::DeliveryReceipt {
                session_id,
                delivery_id: "fixture-delivery".into(),
            },
            acknowledgement: None,
        })
    }

    async fn create_session(&self, input: RunInput) -> Result<RunHandle, BoxError> {
        self.runs.lock().push(CapturedRun {
            output_schema: input.input.output_schema.clone(),
            continuation_token: input.continuation_token.clone(),
            channel_name: input.channel_name.clone(),
            state: input.adapter.state.clone(),
            auth: input.auth.clone(),
            message: input.input.message.clone(),
            context: input.input.context.clone(),
            history: input.input.history.clone(),
            title: input.title.clone(),
        });
        Ok(RunHandle {
            session_id: "session_1".to_string(),
            events: Box::pin(futures::stream::empty()) as EventStream,
        })
    }

    async fn dispatch_continuation(
        &self,
        _continuation_token: &str,
        command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        match command {
            SessionCommand::Send(_) => Ok(SessionCommandResult::Send(
                SessionSendCommandResult::SessionNotActive {
                    retryable: Some(false),
                },
            )),
            _ => Err("mock runtime only supports Send continuation commands in this test".into()),
        }
    }

    async fn dispatch_session(
        &self,
        _session_id: &str,
        _command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        Err("mock runtime does not support fixed-session dispatch in this test".into())
    }

    async fn resolve_continuation(
        &self,
        _continuation_token: &str,
    ) -> Result<Option<ResolvedContinuation>, BoxError> {
        Ok(None)
    }

    async fn get_event_stream(
        &self,
        _session_id: &str,
        _options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        Ok(Box::pin(futures::stream::empty()))
    }

    async fn get_stream_tail_index(&self, _session_id: &str) -> Result<i64, BoxError> {
        Ok(-1)
    }
}

fn route_args(
    runtime: SharedRuntime,
    channel: &adam_channel::compiled_channel::Channel,
) -> (
    RouteHandlerArgs,
    Arc<Mutex<Vec<futures::future::BoxFuture<'static, ()>>>>,
) {
    let receive_ctx = create_channel_operations(ChannelAddressInput {
        task_delivery_policy: None,
        adapter: channel.adapter.clone(),
        channel_name: "linear".to_string(),
        metadata: None,
        runtime: runtime.clone(),
        turn_policy: channel.turn_policy,
    });
    let pending: Arc<Mutex<Vec<futures::future::BoxFuture<'static, ()>>>> =
        Arc::new(Mutex::new(Vec::new()));
    let pending_for_closure = pending.clone();
    let wait_until: WaitUntilFn = Arc::new(move |task| pending_for_closure.lock().push(task));

    let args = RouteHandlerArgs {
        from: receive_ctx.from.clone(),
        resolve_session: receive_ctx.resolve_session.clone(),
        attach_session: create_attach_session_fn(runtime.clone(), SessionHandleMetadata::default()),
        to: create_cross_channel_to_fn(runtime.clone(), Vec::new()),
        params: BTreeMap::new(),
        wait_until,
        request_ip: None,
        extensions: TypeMap::default(),
    };
    (args, pending)
}

async fn drain(pending: &Arc<Mutex<Vec<futures::future::BoxFuture<'static, ()>>>>) {
    loop {
        let next = { pending.lock().pop() };
        match next {
            Some(task) => task.await,
            None => break,
        }
    }
}

fn signed_request(payload: serde_json::Value) -> ChannelRequest {
    let mut body = serde_json::json!({
        "type": "AgentSessionEvent",
        "webhookTimestamp": chrono::Utc::now().timestamp_millis(),
    });
    if let (Some(extra), Some(target)) = (payload.as_object(), body.as_object_mut()) {
        for (key, value) in extra {
            target.insert(key.clone(), value.clone());
        }
    }
    let body_text = serde_json::to_string(&body).unwrap();
    let signature = sign_linear_webhook_body(&body_text, SECRET);
    ChannelRequest::new(
        Method::POST,
        Url::parse("https://example.com/eve/v1/linear").unwrap(),
    )
    .with_header("content-type", "application/json")
    .with_header("linear-event", "AgentSessionEvent")
    .with_header("linear-delivery", "delivery_1")
    .with_header("linear-signature", &signature)
    .with_body(body_text.into_bytes())
}

fn session_payload(extra: serde_json::Value) -> serde_json::Value {
    let mut base = serde_json::json!({
        "action": "created",
        "appUserId": "app_user_1",
        "agentSession": {
            "creator": { "displayName": "Ada Lovelace", "id": "user_1" },
            "id": "agent_session_1",
            "issue": {
                "id": "issue_1",
                "identifier": "EVE-123",
                "title": "Implement Linear channel",
                "url": "https://linear.app/acme/issue/EVE-123",
            },
            "issueId": "issue_1",
            "organizationId": "org_1",
            "url": "https://linear.app/acme/agent-session/agent_session_1",
        },
        "organizationId": "org_1",
        "promptContext": "Please handle this issue.",
    });
    if let (Some(extra), Some(target)) = (extra.as_object(), base.as_object_mut()) {
        for (key, value) in extra {
            target.insert(key.clone(), value.clone());
        }
    }
    base
}

async fn fire_post(
    channel: &adam_channel::compiled_channel::Channel,
    request: ChannelRequest,
) -> (ChannelResponse, Arc<MockRuntime>) {
    let runtime = Arc::new(MockRuntime::default());
    let (args, pending) = route_args(runtime.clone() as SharedRuntime, channel);
    let post = channel
        .routes
        .iter()
        .find_map(|route| {
            route
                .as_http()
                .filter(|http| http.method == adam_definitions::channel::ChannelMethod::Post)
        })
        .expect("linear channel exposes a POST route");
    let response = (post.handler)(request, args).await.unwrap();
    drain(&pending).await;
    (response, runtime)
}

#[tokio::test]
async fn dispatches_created_events_with_auth_context_token_and_state() {
    let channel = linear_channel(LinearChannelConfig {
        credentials: Some(LinearChannelCredentials {
            webhook_secret: Some(SECRET.into()),
            ..Default::default()
        }),
        on_agent_session: Some(Arc::new(|_ctx, event| {
            Box::pin(async move {
                Ok(Some(LinearInboundDispatch {
                    auth: Some(default_linear_auth(&event)),
                    context: None,
                    title: Some("Linear run".to_string()),
                }))
            })
        })),
        ..Default::default()
    });

    let (response, runtime) = fire_post(
        &channel,
        signed_request(session_payload(serde_json::json!({}))),
    )
    .await;
    assert_eq!(response.status, StatusCode::OK);

    let runs = runtime.runs.lock();
    assert_eq!(runs.len(), 1);
    let run = &runs[0];
    assert_eq!(
        run.continuation_token.as_deref(),
        Some("linear:agent-session:agent_session_1")
    );
    assert_eq!(
        run.message,
        Some(UserContent::text("Please handle this issue."))
    );
    let context = run.context.as_ref().unwrap();
    assert!(context[0].contains("<linear_context>"));
    assert!(context[0].contains("app_user_id: app_user_1"));
    assert!(context[0].contains("issue_identifier: EVE-123"));
    assert_eq!(
        run.auth.as_ref().unwrap().authenticator,
        "linear-agent-webhook"
    );
    assert_eq!(run.auth.as_ref().unwrap().principal_id, "linear:user_1");
    assert_eq!(run.title.as_deref(), Some("Linear run"));

    let state = run.state.as_ref().unwrap();
    assert_eq!(
        state["agentSessionId"],
        JsonValue::String("agent_session_1".to_string())
    );
    assert_eq!(state["issueId"], JsonValue::String("issue_1".to_string()));
    assert_eq!(
        state["issueIdentifier"],
        JsonValue::String("EVE-123".to_string())
    );
    assert_eq!(
        state["organizationId"],
        JsonValue::String("org_1".to_string())
    );
}

#[tokio::test]
async fn accepts_signed_retries_within_a_configured_timestamp_skew() {
    let channel = linear_channel(LinearChannelConfig {
        credentials: Some(LinearChannelCredentials {
            webhook_secret: Some(SECRET.into()),
            ..Default::default()
        }),
        max_skew_ms: Some(5 * 60_000),
        ..Default::default()
    });
    let stale_timestamp = chrono::Utc::now().timestamp_millis() - 2 * 60_000;
    let request = signed_request(session_payload(
        serde_json::json!({ "webhookTimestamp": stale_timestamp }),
    ));

    let (response, runtime) = fire_post(&channel, request).await;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(runtime.runs.lock().len(), 1);
}

#[tokio::test]
async fn delivers_prompted_values_as_messages_for_the_harness_to_resolve() {
    let channel = linear_channel(LinearChannelConfig {
        credentials: Some(LinearChannelCredentials {
            webhook_secret: Some(SECRET.into()),
            ..Default::default()
        }),
        ..Default::default()
    });
    let request = signed_request(session_payload(serde_json::json!({
        "action": "prompted",
        "agentActivity": {
            "content": { "body": "approve", "type": "prompt" },
            "id": "activity_prompt",
            "user": { "id": "user_1" },
            "userId": "user_1",
        },
    })));

    let (_response, runtime) = fire_post(&channel, request).await;
    let runs = runtime.runs.lock();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].message, Some(UserContent::text("approve")));
}

#[tokio::test]
async fn acks_generic_data_webhooks_without_dispatch_when_no_hook_is_configured() {
    let channel = linear_channel(LinearChannelConfig {
        credentials: Some(LinearChannelCredentials {
            webhook_secret: Some(SECRET.into()),
            ..Default::default()
        }),
        ..Default::default()
    });
    let body = serde_json::json!({
        "action": "create",
        "type": "Issue",
        "webhookTimestamp": chrono::Utc::now().timestamp_millis(),
    })
    .to_string();
    let request = ChannelRequest::new(
        Method::POST,
        Url::parse("https://example.com/eve/v1/linear").unwrap(),
    )
    .with_header("content-type", "application/json")
    .with_header("linear-signature", &sign_linear_webhook_body(&body, SECRET))
    .with_body(body.into_bytes());

    let (response, runtime) = fire_post(&channel, request).await;
    assert_eq!(response.status, StatusCode::OK);
    let body: serde_json::Value = response.body_json().unwrap();
    assert_eq!(body, serde_json::json!({ "ignored": true, "ok": true }));
    assert_eq!(runtime.runs.lock().len(), 0);
}

#[tokio::test]
async fn rejects_unsigned_requests_with_401() {
    let channel = linear_channel(LinearChannelConfig {
        credentials: Some(LinearChannelCredentials {
            webhook_secret: Some(SECRET.into()),
            ..Default::default()
        }),
        ..Default::default()
    });
    let body = serde_json::json!({ "type": "AgentSessionEvent", "webhookTimestamp": chrono::Utc::now().timestamp_millis() }).to_string();
    let request = ChannelRequest::new(
        Method::POST,
        Url::parse("https://example.com/eve/v1/linear").unwrap(),
    )
    .with_header("content-type", "application/json")
    .with_body(body.into_bytes());

    let (response, runtime) = fire_post(&channel, request).await;
    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    assert_eq!(runtime.runs.lock().len(), 0);
}

#[tokio::test]
async fn receive_starts_a_session_from_an_existing_agent_session_id() {
    let channel = linear_channel(LinearChannelConfig::default());
    let compiled = as_compiled_channel(&*channel).expect("compiled channel");
    let receive = compiled
        .receive
        .clone()
        .expect("linear channel implements receive()");

    let runtime = Arc::new(MockRuntime::default());
    let receive_ctx = create_channel_operations(ChannelAddressInput {
        task_delivery_policy: None,
        adapter: compiled.adapter.clone(),
        channel_name: "linear".to_string(),
        metadata: None,
        runtime: runtime.clone() as SharedRuntime,
        turn_policy: compiled.turn_policy,
    });

    let session = receive(
        ReceiveInput {
 history: Some(receive_imported_history()),
            context: Some(vec!["receiver caller context".into()]),
            title: Some("Receiver caller title".into()),
            output_schema: Some(serde_json::json!({"type":"object","properties":{"count":{"type":"number"},"title":{"type":"string"}},"required":["count","title"]}).as_object().unwrap().clone()),
            idempotency_key: None,
            message: UserContent::text("start"),
            target: serde_json::json!({ "agentSessionId": "agent_session_1" }),
            auth: None,
        },
        receive_ctx,
    )
    .await
    .unwrap();
    assert_eq!(session.receipt().session_id, "session_1");

    let runs = runtime.runs.lock();
    assert_eq!(
        runs[0].context,
        Some(vec!["receiver caller context".into()])
    );
    assert_eq!(runs[0].title.as_deref(), Some("Receiver caller title"));
    assert_eq!(runs[0].history, Some(receive_imported_history()));
    assert_eq!(runs[0].output_schema, Some(serde_json::json!({"type":"object","properties":{"count":{"type":"number"},"title":{"type":"string"}},"required":["count","title"]}).as_object().unwrap().clone()));
    assert_eq!(runs.len(), 1);
    assert_eq!(
        runs[0].continuation_token.as_deref(),
        Some("linear:agent-session:agent_session_1")
    );
    let state = runs[0].state.as_ref().unwrap();
    assert_eq!(
        state["agentSessionId"],
        JsonValue::String("agent_session_1".to_string())
    );
    assert_eq!(state["issueId"], JsonValue::Null);
    assert_eq!(state["commentId"], JsonValue::Null);
    assert_eq!(state["organizationId"], JsonValue::Null);
}

#[tokio::test]
async fn receive_can_create_a_linear_agent_session_on_an_issue() {
    let server = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "data": {
                "agentSessionCreateOnIssue": {
                    "success": true,
                    "agentSession": {
                        "id": "agent_session_2",
                        "issue": { "id": "issue_1", "identifier": "EVE-123", "title": "Linear work" },
                        "url": "https://linear.app/acme/agent-session/agent_session_2",
                    }
                }
            }
        })))
        .mount(&server)
        .await;

    let channel = linear_channel(LinearChannelConfig {
        api: Some(LinearApiOptions {
            api_base_url: Some(server.uri()),
            client: None,
        }),
        credentials: Some(LinearChannelCredentials {
            access_token: Some("linear-token".into()),
            ..Default::default()
        }),
        ..Default::default()
    });
    let compiled = as_compiled_channel(&*channel).expect("compiled channel");
    let receive = compiled
        .receive
        .clone()
        .expect("linear channel implements receive()");
    let runtime = Arc::new(MockRuntime::default());
    let receive_ctx = create_channel_operations(ChannelAddressInput {
        task_delivery_policy: None,
        adapter: compiled.adapter.clone(),
        channel_name: "linear".to_string(),
        metadata: None,
        runtime: runtime.clone() as SharedRuntime,
        turn_policy: compiled.turn_policy,
    });

    let session = receive(
        ReceiveInput {
            history: Some(receive_imported_history()),
            context: Some(vec!["receiver caller context".into()]),
            title: Some("Receiver caller title".into()),
            output_schema: None,
            idempotency_key: None,
            message: UserContent::text("start"),
            target: serde_json::json!({ "issueId": "issue_1" }),
            auth: None,
        },
        receive_ctx,
    )
    .await
    .unwrap();
    assert_eq!(session.receipt().session_id, "session_1");

    let requests = server.received_requests().await.unwrap();
    let body: serde_json::Value = requests[0].body_json().unwrap();
    assert_eq!(
        body["variables"]["input"],
        serde_json::json!({ "issueId": "issue_1" })
    );

    let runs = runtime.runs.lock();
    assert_eq!(
        runs[0].context,
        Some(vec!["receiver caller context".into()])
    );
    assert_eq!(runs[0].title.as_deref(), Some("Receiver caller title"));
    assert_eq!(runs[0].history, Some(receive_imported_history()));
    let state = runs[0].state.as_ref().unwrap();
    assert_eq!(
        state["agentSessionId"],
        JsonValue::String("agent_session_2".to_string())
    );
    assert_eq!(state["issueId"], JsonValue::String("issue_1".to_string()));
    assert_eq!(
        state["issueIdentifier"],
        JsonValue::String("EVE-123".to_string())
    );
    assert_eq!(state["organizationId"], JsonValue::Null);
}

#[test]
fn kind_hint_and_default_route_match_eve() {
    let channel = linear_channel(LinearChannelConfig::default());
    assert_eq!(channel.adapter.kind, "linear");
    assert_eq!(LINEAR_CHANNEL_DEFAULT_ROUTE, "/eve/v1/linear");
    let post = channel
        .routes
        .iter()
        .find_map(|route| route.as_http())
        .expect("linear channel exposes an HTTP route");
    assert_eq!(post.path, "/eve/v1/linear");
}

#[tokio::test]
async fn attaches_authenticated_linear_upload_images_to_prompted_messages() {
    use adam_protocol::{FileData, UserContentPart};

    let uploads = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/acme/image.webp"))
        .and(wiremock::matchers::header(
            "authorization",
            "Bearer linear-token",
        ))
        .respond_with(
            wiremock::ResponseTemplate::new(200)
                .insert_header("content-type", "image/webp")
                .set_body_bytes(vec![1u8, 2, 3]),
        )
        .expect(1)
        .mount(&uploads)
        .await;
    let channel = linear_channel(LinearChannelConfig {
        credentials: Some(LinearChannelCredentials {
            access_token: Some("linear-token".into()),
            webhook_secret: Some(SECRET.into()),
            ..Default::default()
        }),
        upload_base_url_override: Some(uploads.uri()),
        ..Default::default()
    });
    let request = signed_request(session_payload(serde_json::json!({
        "action": "prompted",
        "agentActivity": {
            "content": {
                "body": "Inspect ![screenshot](https://uploads.linear.app/acme/image.webp).",
                "type": "prompt",
            },
            "id": "activity_prompt",
            "user": { "id": "user_1" },
            "userId": "user_1",
        },
    })));

    let (_response, runtime) = fire_post(&channel, request).await;
    let runs = runtime.runs.lock();
    let Some(UserContent::Parts(parts)) = runs[0].message.clone() else {
        panic!("expected structured content: {:?}", runs[0].message);
    };
    assert_eq!(
        parts[0],
        UserContentPart::Text {
            text: "Inspect screenshot.".to_string(),
            provider_options: None,
        }
    );
    match &parts[1] {
        UserContentPart::File {
            data, media_type, ..
        } => {
            assert_eq!(media_type, "image/webp");
            assert_eq!(*data, FileData::Bytes(vec![1, 2, 3]));
        }
        other => panic!("expected a file part, got {other:?}"),
    }
}

fn receive_imported_history() -> Vec<adam_protocol::SessionHistoryMessage> {
    vec![
        adam_protocol::SessionHistoryMessage {
            id: Some("receiver-user".into()),
            role: adam_protocol::SessionHistoryRole::User,
            text: "prior receiver user".into(),
        },
        adam_protocol::SessionHistoryMessage {
            id: None,
            role: adam_protocol::SessionHistoryRole::Assistant,
            text: "prior receiver assistant".into(),
        },
    ]
}
