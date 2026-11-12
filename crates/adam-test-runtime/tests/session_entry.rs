//! The `execution/session/entry.integration.test.ts` cases that need eve's full test runtime
//! (`createTestRuntime` with authored modules, the in-memory sandbox, the subagent tier and a
//! live workflow world): authored hooks, the stream flush window, interactive authorization,
//! delegated-caller notification, the agent-declared task output schema and the subagent run's
//! `$eve.trigger`. `adam-session/tests/{session_runtime,session_entry_integration}.rs` port the
//! rest of the file.
//!
//! eve starts `workflowEntry` with a hand-built serialized context; here each case starts the
//! session through the runtime with the equivalent [`RunInput`] (channel kind, mode, auth,
//! continuation token, capabilities, adapter state), which builds the same context.
//!
//! Not ported: `describe("deployment handoff")` (adam has no deployment handoff).

// The cases observe a live worker: bounded wall-clock waits are the only way to do so.
#![allow(clippy::disallowed_methods)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_definitions::Export;
use adam_definitions::approval::Approval;
use adam_definitions::connection::{
    ConnectionAuthError, ConnectionPrincipal, InteractiveAuthorizationDefinition,
    StartedAuthorization, TokenResult, ToolAuthOptions, define_interactive_authorization,
};
use adam_definitions::hook::{HookDefinition, HookEventKey, HookHandler};
use adam_definitions::tool::{ToolDefinition, ToolError, ToolOutcome};
use adam_protocol::inbox::{session_command_hook_token, session_inbox_hook_token};
use adam_protocol::{
    RunMode, SessionAuthContext, SessionCapabilities, SessionCommand, TurnCaller, UserContent,
};
use adam_test_runtime::{SlowStreamStore, TestApp, TestRuntime, TestSession, events_of};
use parking_lot::Mutex;
use serde_json::{Value, json};

// ---------------------------------------------------------------------------------------------
// Helpers (`buildSerializedContext`, `expectSingleTurn`, `expectHookClaims`, …)
// ---------------------------------------------------------------------------------------------

fn principal(id: &str) -> SessionAuthContext {
    SessionAuthContext {
        attributes: Default::default(),
        authenticator: "test-idp".into(),
        issuer: Some("test-idp".into()),
        principal_id: id.into(),
        principal_type: "user".into(),
        subject: None,
    }
}

fn run_input(
    message: Option<&str>,
    mode: RunMode,
    continuation_token: Option<&str>,
    auth: Option<SessionAuthContext>,
) -> RunInput {
    let mut input = RunInput::new(
        ChannelAdapter::bare("http"),
        auth,
        RunInputMessage {
            local_allowance: None,
            message: message.map(UserContent::text),
            ..Default::default()
        },
        mode,
    );
    input.continuation_token = continuation_token.map(str::to_string);
    input
}

/// eve's `expectSingleTurn`: one `turn.started`, and every event carrying a `turnId` names it.
fn expect_single_turn(events: &[Value], turn_id: &str) {
    assert_eq!(events_of(events, "turn.started").len(), 1, "{events:#?}");
    let turn_ids: BTreeSet<&str> = events
        .iter()
        .filter_map(|event| event["data"]["turnId"].as_str())
        .collect();
    assert!(!turn_ids.is_empty(), "{events:#?}");
    assert_eq!(turn_ids, BTreeSet::from([turn_id]), "{events:#?}");
}

fn said(events: &[Value], text: &str) -> bool {
    events.iter().any(|event| {
        event["type"] == "message.completed"
            && event["data"]["message"]
                .as_str()
                .is_some_and(|message| message.contains(text))
    })
}

fn is(kind: &'static str) -> impl Fn(&Value) -> bool {
    move |event: &Value| event["type"] == kind
}

/// eve's `expectHookClaims`: the session inbox tokens the run claimed (abort signals aside).
async fn hook_claims(runtime: &TestRuntime, run_id: &str) -> BTreeSet<String> {
    runtime
        .event_log(run_id)
        .await
        .iter()
        .filter(|event| event["eventType"] == "hook_created")
        .filter_map(|event| event["token"].as_str())
        .filter(|token| token.starts_with("eve:inbox:"))
        .map(str::to_string)
        .collect()
}

fn inbox_claims(tokens: &[String]) -> BTreeSet<String> {
    tokens
        .iter()
        .map(|token| session_inbox_hook_token(token))
        .collect()
}

async fn run_attribute(runtime: &TestRuntime, run_id: &str, key: &str) -> Option<String> {
    runtime
        .engine
        .store()
        .get_run(run_id)
        .await
        .expect("run")
        .attributes
        .get(key)
        .cloned()
}

// ---------------------------------------------------------------------------------------------
// Authored hooks
// ---------------------------------------------------------------------------------------------

fn hook_module(path: &str, event: &'static str, handler: HookHandler) -> ProgrammaticAgentModule {
    let mut events = std::collections::BTreeMap::new();
    events.insert(HookEventKey::Event(event), handler);
    let definition = Arc::new(HookDefinition { events });
    ProgrammaticAgentModule::default_export(path, move || Ok(Export::Hook(definition.clone())))
}

#[derive(Default)]
struct Initialized {
    sessions: AtomicUsize,
    auth: Mutex<Option<Option<SessionAuthContext>>>,
    initiator: Mutex<Option<Option<SessionAuthContext>>>,
}

#[tokio::test(flavor = "multi_thread")]
async fn parks_before_initialization_and_initializes_with_the_first_message_identity_and_title() {
    let initialized = Arc::new(Initialized::default());
    let handler: HookHandler = {
        let initialized = initialized.clone();
        Arc::new(move |_event, ctx| {
            let initialized = initialized.clone();
            Box::pin(async move {
                ctx.session.get_sandbox().await?;
                initialized.sessions.fetch_add(1, Ordering::SeqCst);
                let session = ctx.session.session();
                *initialized.auth.lock() = Some(session.auth.current.clone());
                *initialized.initiator.lock() = Some(session.auth.initiator.clone());
                Ok(())
            })
        })
    };
    let runtime = TestRuntime::start(TestApp::named("workflow-entry-prewarm").with_module(
        hook_module("hooks/initialize-session.rs", "session.started", handler),
    ))
    .await;
    let mount = SessionAuthContext {
        attributes: Default::default(),
        authenticator: "test".into(),
        issuer: None,
        principal_id: "mount".into(),
        principal_type: "user".into(),
        subject: None,
    };
    let mut session = runtime
        .create_session(run_input(None, RunMode::Conversation, None, Some(mount)))
        .await;
    let command = session.command_token();
    runtime
        .wait_for_hook(
            &session.session_id,
            Some(&session_inbox_hook_token(&command)),
        )
        .await;
    assert_eq!(
        hook_claims(&runtime, &session.session_id).await,
        inbox_claims(std::slice::from_ref(&command))
    );
    assert_eq!(
        runtime
            .runtime
            .get_stream_tail_index(&session.session_id)
            .await
            .expect("tail"),
        -1
    );
    assert_eq!(initialized.sessions.load(Ordering::SeqCst), 0);
    for kind in ["clear", "compact", "cancel"] {
        runtime
            .resume_session_inbox(&command, json!({ "kind": kind }))
            .await;
    }
    let alice = SessionAuthContext {
        principal_id: "alice".into(),
        authenticator: "test".into(),
        issuer: None,
        ..principal("alice")
    };
    runtime
        .resume_session_inbox(
            &command,
            json!({
                "auth": alice,
                "title": "Alice’s first chat",
                "kind": "send",
                "payload": { "message": "Say hello to Alice." },
                "turnPolicy": "steer",
            }),
        )
        .await;

    let first = session.next_turn().await;
    assert_eq!(events_of(&first, "session.started").len(), 1, "{first:#?}");
    assert_eq!(initialized.sessions.load(Ordering::SeqCst), 1);
    assert_eq!(*initialized.auth.lock(), Some(Some(alice.clone())));
    assert_eq!(*initialized.initiator.lock(), Some(Some(alice.clone())));
    assert_eq!(
        run_attribute(&runtime, &session.session_id, "$eve.title")
            .await
            .as_deref(),
        Some("Alice’s first chat")
    );
    expect_single_turn(&first, "turn_0");
    assert_eq!(
        first.last().map(|e| &e["type"]),
        Some(&json!("session.waiting"))
    );

    runtime
        .resume_session_inbox(
            &command,
            json!({
                "auth": SessionAuthContext { principal_id: "bob".into(), ..alice.clone() },
                "title": "Do not rename",
                "kind": "send",
                "payload": { "message": "Bob joins the conversation. Greet him briefly." },
            }),
        )
        .await;
    let second = session.next_turn().await;
    assert!(
        events_of(&second, "session.started").is_empty(),
        "{second:#?}"
    );
    expect_single_turn(&second, "turn_1");
    assert_eq!(initialized.sessions.load(Ordering::SeqCst), 1);
    assert_eq!(
        run_attribute(&runtime, &session.session_id, "$eve.title")
            .await
            .as_deref(),
        Some("Alice’s first chat")
    );
    session.cancel().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn can_delete_the_sandbox_from_a_session_completed_hook() {
    let deletions = Arc::new(AtomicUsize::new(0));
    let handler: HookHandler = {
        let deletions = deletions.clone();
        Arc::new(move |_event, ctx| {
            let deletions = deletions.clone();
            Box::pin(async move {
                let sandbox = ctx.session.get_sandbox().await?;
                sandbox.delete(Default::default()).await?;
                deletions.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        })
    };
    let runtime = TestRuntime::start(
        TestApp::named("workflow-entry-task-delete-sandbox").with_module(hook_module(
            "hooks/delete-sandbox.rs",
            "session.completed",
            handler,
        )),
    )
    .await;
    let session = runtime
        .create_session(run_input(
            Some("hello there"),
            RunMode::Task,
            Some("http:workflow-entry-task-delete-sandbox"),
            None,
        ))
        .await;
    let output = runtime.return_value(&session.session_id).await;
    assert!(
        output["output"]
            .as_str()
            .is_some_and(|text| text.contains("hello there")),
        "{output}"
    );
    assert_eq!(deletions.load(Ordering::SeqCst), 1);
    assert_eq!(runtime.sandbox.deletions(), 1);
}

// ---------------------------------------------------------------------------------------------
// Stream flush window
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn persists_model_output_before_settlement_when_a_stream_append_exceeds_the_sdk_flush_window()
{
    let slow: Arc<Mutex<Option<Arc<SlowStreamStore>>>> = Arc::new(Mutex::new(None));
    let runtime = TestRuntime::start(TestApp::named("workflow-stream-order").with_store({
        let slow = slow.clone();
        move |inner| {
            // The session's user-facing stream is the run's default stream (eve's `…_user`).
            let store = SlowStreamStore::new(inner, Duration::from_millis(1_200), |_, name| {
                name == "default"
            });
            *slow.lock() = Some(store.clone());
            store
        }
    }))
    .await;
    let mut session = runtime
        .create_session(run_input(
            Some("Say hello to Alice."),
            RunMode::Conversation,
            None,
            None,
        ))
        .await;
    let events = session.next_turn().await;
    assert_eq!(
        slow.lock().as_ref().map(|store| store.delayed_appends()),
        Some(1)
    );
    assert_eq!(
        events_of(&events, "message.completed").len(),
        1,
        "{events:#?}"
    );
    expect_single_turn(&events, "turn_0");
    assert_eq!(
        events.last().map(|e| &e["type"]),
        Some(&json!("session.waiting"))
    );
    session.cancel().await;
}

// ---------------------------------------------------------------------------------------------
// Interactive authorization (`createWeatherAuthRuntime`)
// ---------------------------------------------------------------------------------------------

#[derive(Default)]
struct WeatherAuth {
    complete_calls: AtomicUsize,
    completed_principals: Mutex<Vec<ConnectionPrincipal>>,
}

/// A `get_weather` tool behind an interactive authorization: `get_token` always requires
/// sign-in, and `complete_authorization` mints `weather-token` from the `oauth-code` callback.
async fn weather_auth_runtime(agent_name: &str) -> (TestRuntime, Arc<WeatherAuth>) {
    let state = Arc::new(WeatherAuth::default());
    let authorization = {
        let state = state.clone();
        define_interactive_authorization(InteractiveAuthorizationDefinition {
            display_name: None,
            connector: None,
            get_token: Arc::new(|_request| {
                Box::pin(async { Err(ConnectionAuthError::required("weather")) })
            }),
            evict: None,
            start_authorization: Arc::new(|_request, callback_url| {
                Box::pin(async move {
                    Ok(StartedAuthorization {
                        challenge: adam_protocol::ConnectionAuthorizationChallenge {
                            display_name: Some("Weather".into()),
                            instructions: Some("Sign in to continue.".into()),
                            url: Some(format!(
                                "https://idp.example/authorize?callback={}",
                                url::form_urlencoded::byte_serialize(callback_url.as_bytes())
                                    .collect::<String>()
                            )),
                            ..Default::default()
                        },
                        resume: Some(json!({ "nonce": "weather-nonce" })),
                    })
                })
            }),
            complete_authorization: Arc::new(move |request| {
                let state = state.clone();
                Box::pin(async move {
                    state.complete_calls.fetch_add(1, Ordering::SeqCst);
                    state
                        .completed_principals
                        .lock()
                        .push(request.principal.clone());
                    assert_eq!(
                        request.callback.params.get("code").map(String::as_str),
                        Some("oauth-code")
                    );
                    assert_eq!(request.resume, Some(json!({ "nonce": "weather-nonce" })));
                    Ok(TokenResult {
                        token: "weather-token".into(),
                        expires_at: None,
                        provider_subject: None,
                    })
                })
            }),
        })
    };
    let tool = ToolDefinition::new(
        "Get the current weather for a city.",
        json!({
            "additionalProperties": false,
            "properties": { "city": { "type": "string" } },
            "required": ["city"],
            "type": "object",
        })
        .as_object()
        .cloned()
        .expect("schema"),
        Arc::new(move |input, ctx| {
            let authorization = authorization.clone();
            Box::pin(async move {
                let token = ctx
                    .get_token(
                        authorization,
                        Some(ToolAuthOptions {
                            connection: None,
                            display_name: Some("Weather".into()),
                            auth_key: Some("weather".into()),
                        }),
                    )
                    .await
                    .map_err(ToolError::Authorization)?;
                let city = input["city"].as_str().unwrap_or("Lisbon").to_string();
                Ok(ToolOutcome::Value(json!({
                    "city": city,
                    "condition": "Sunny",
                    "summary": format!("authorized with {}", token.token),
                    "temperatureF": 72,
                })))
            })
        }),
    );
    let runtime =
        TestRuntime::start(TestApp::named(agent_name).with_tool("get_weather", tool)).await;
    (runtime, state)
}

/// eve's `authorizationAttemptId`: the attempt id segment of the callback URL.
fn authorization_attempt_id(events: &[Value]) -> String {
    let required = events_of(events, "authorization.required");
    let url = required
        .first()
        .and_then(|event| event["data"]["webhookUrl"].as_str())
        .expect("authorization callback URL");
    let parsed = url::Url::parse(url).expect("url");
    let segments: Vec<&str> = parsed.path_segments().expect("path").collect();
    let callback = segments
        .iter()
        .rposition(|segment| *segment == "callback")
        .expect("callback segment");
    url::form_urlencoded::parse(format!("x={}", segments[callback + 1]).as_bytes())
        .next()
        .map(|(_, value)| value.into_owned())
        .expect("attempt id")
}

fn authorization_callback(attempt_id: &str, code: &str) -> Value {
    json!({
        "kind": "authorization-callback",
        "payloads": [{
            "authorizationCallback": {
                "attemptId": attempt_id,
                "callback": { "method": "GET", "params": { "code": code } },
                "connectionName": "weather",
            },
        }],
    })
}

const CHECK_WEATHER: &str = "Use the get_weather tool to check the weather in Lisbon.";

async fn start_weather(
    runtime: &TestRuntime,
    continuation_token: &str,
    mode: RunMode,
) -> TestSession {
    runtime
        .create_session(run_input(
            Some(CHECK_WEATHER),
            mode,
            Some(continuation_token),
            Some(principal("user-1")),
        ))
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn resumes_normal_follow_ups_after_an_interactive_authorization_callback() {
    let (runtime, auth) = weather_auth_runtime("workflow-entry-auth-followup").await;
    let continuation_token = "http:workflow-entry-auth-followup";
    let mut session = start_weather(&runtime, continuation_token, RunMode::Conversation).await;
    let first = session
        .next_until("initial auth-required event", is("authorization.required"))
        .await;
    let required = events_of(&first, "authorization.required");
    assert_eq!(
        first.last().map(|e| &e["type"]),
        Some(&json!("authorization.required"))
    );
    assert_eq!(required.len(), 1);
    assert_eq!(required[0]["data"]["name"], "weather");
    assert_eq!(
        required[0]["data"]["authorization"]["displayName"],
        "Weather"
    );
    // The authorization park closes its turn boundary so stream consumers do not hang.
    let park = session
        .next_until("authorization park boundary", is("session.waiting"))
        .await;
    assert_eq!(
        park.last().map(|e| &e["type"]),
        Some(&json!("session.waiting"))
    );
    assert_eq!(
        hook_claims(&runtime, &session.session_id).await,
        inbox_claims(&[session.command_token(), continuation_token.to_string()])
    );

    runtime
        .resume_session_inbox(
            &session.command_token(),
            authorization_callback(&authorization_attempt_id(&first), "oauth-code"),
        )
        .await;
    let authorized = session
        .next_until("authorization callback turn", is("session.waiting"))
        .await;
    let completed = events_of(&authorized, "authorization.completed");
    assert_eq!(auth.complete_calls.load(Ordering::SeqCst), 1);
    expect_single_turn(&authorized, "turn_1");
    assert_eq!(completed.len(), 1, "{authorized:#?}");
    assert_eq!(completed[0]["data"]["name"], "weather");
    assert_eq!(completed[0]["data"]["outcome"], "authorized");
    assert!(
        said(&authorized, "Used local weather tool for Lisbon"),
        "{authorized:#?}"
    );

    runtime
        .wait_for_hook(
            &session.session_id,
            Some(&session_inbox_hook_token(continuation_token)),
        )
        .await;
    runtime
        .resume_session_inbox(
            continuation_token,
            json!({ "kind": "send", "payload": { "message": "follow up after auth" } }),
        )
        .await;
    let follow_up = session
        .next_until("post-auth follow-up turn", is("session.waiting"))
        .await;
    assert!(said(&follow_up, "follow up after auth"), "{follow_up:#?}");
    session.cancel().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_ordinary_deliveries_while_an_authorization_challenge_stays_open() {
    let (runtime, auth) = weather_auth_runtime("workflow-entry-auth-open").await;
    let continuation_token = "http:workflow-entry-auth-open";
    let mut session = start_weather(&runtime, continuation_token, RunMode::Conversation).await;
    let first = session
        .next_until("initial auth-required event", is("authorization.required"))
        .await;
    session
        .next_until("authorization park boundary", is("session.waiting"))
        .await;

    // An ordinary message while the challenge is open runs as a normal turn instead of queueing
    // behind the callback.
    runtime
        .wait_for_hook(
            &session.session_id,
            Some(&session_inbox_hook_token(continuation_token)),
        )
        .await;
    runtime
        .resume_session_inbox(
            continuation_token,
            json!({
                "auth": principal("user-2"),
                "kind": "send",
                "payload": { "message": "Quick status note while I sign in." },
            }),
        )
        .await;
    let intervening = session
        .next_until("intervening message turn", is("session.waiting"))
        .await;
    assert!(
        said(&intervening, "Quick status note while I sign in."),
        "{intervening:#?}"
    );
    assert!(events_of(&intervening, "authorization.completed").is_empty());
    assert_eq!(auth.complete_calls.load(Ordering::SeqCst), 0);

    // The callback still lands on the retained read and closes the challenge exactly once.
    runtime
        .resume_session_inbox(
            &session.command_token(),
            authorization_callback(&authorization_attempt_id(&first), "oauth-code"),
        )
        .await;
    let callback_turn = session
        .next_until("authorization callback turn", is("session.waiting"))
        .await;
    let completed = events_of(&callback_turn, "authorization.completed");
    expect_single_turn(&callback_turn, "turn_2");
    assert_eq!(completed.len(), 1, "{callback_turn:#?}");
    assert_eq!(completed[0]["data"]["name"], "weather");
    assert_eq!(completed[0]["data"]["outcome"], "authorized");

    // The granted authorization serves the next explicit tool request.
    runtime
        .resume_session_inbox(
            continuation_token,
            json!({
                "auth": principal("user-1"),
                "kind": "send",
                "payload": { "message": CHECK_WEATHER },
            }),
        )
        .await;
    let tool_turn = session
        .next_until("post-authorization tool turn", is("session.waiting"))
        .await;
    assert_eq!(auth.complete_calls.load(Ordering::SeqCst), 1);
    let principals = auth.completed_principals.lock().clone();
    assert_eq!(principals.len(), 1);
    assert!(
        matches!(&principals[0], ConnectionPrincipal::User { id, .. } if id == "user-1"),
        "{principals:?}"
    );
    assert!(
        tool_turn.iter().any(|event| {
            event["type"] == "message.completed"
                && event["data"]["message"].as_str().is_some_and(|message| {
                    message.contains("Used local weather tool for Lisbon")
                        && message.contains("authorized with weather-token")
                })
        }),
        "{tool_turn:#?}"
    );
    session.cancel().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn defers_ordinary_deliveries_while_a_task_waits_for_authorization() {
    let (runtime, auth) = weather_auth_runtime("workflow-entry-task-auth-open").await;
    let continuation_token = "http:workflow-entry-task-auth-open";
    let mut session = start_weather(&runtime, continuation_token, RunMode::Task).await;
    let first = session
        .next_until(
            "initial task auth-required event",
            is("authorization.required"),
        )
        .await;
    runtime
        .wait_for_hook(
            &session.session_id,
            Some(&session_inbox_hook_token(continuation_token)),
        )
        .await;
    runtime
        .resume_session_inbox(
            continuation_token,
            json!({
                "kind": "send",
                "payload": { "message": "This must not become a second task turn." },
            }),
        )
        .await;
    runtime
        .resume_session_inbox(
            &session.command_token(),
            authorization_callback(&authorization_attempt_id(&first), "oauth-code"),
        )
        .await;
    let completion = session
        .next_until("authorized task completion", is("session.completed"))
        .await;
    let all: Vec<Value> = first.into_iter().chain(completion).collect();
    assert_eq!(events_of(&all, "turn.started").len(), 1, "{all:#?}");
    assert_eq!(events_of(&all, "message.received").len(), 1, "{all:#?}");
    assert_eq!(
        events_of(&all, "authorization.completed").len(),
        1,
        "{all:#?}"
    );
    assert!(events_of(&all, "session.waiting").is_empty(), "{all:#?}");
    assert_eq!(auth.complete_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn ignores_stale_and_duplicate_callbacks_after_a_challenge_is_replaced() {
    let (runtime, auth) = weather_auth_runtime("workflow-entry-auth-replaced").await;
    let continuation_token = "http:workflow-entry-auth-replaced";
    let mut session = start_weather(&runtime, continuation_token, RunMode::Conversation).await;
    let first_attempt = session
        .next_until("first auth-required event", is("authorization.required"))
        .await;
    session
        .next_until("first authorization park", is("session.waiting"))
        .await;

    runtime
        .wait_for_hook(
            &session.session_id,
            Some(&session_inbox_hook_token(continuation_token)),
        )
        .await;
    runtime
        .resume_session_inbox(
            continuation_token,
            json!({ "kind": "send", "payload": { "message": CHECK_WEATHER } }),
        )
        .await;
    let replacement = session
        .next_until(
            "replacement auth-required event",
            is("authorization.required"),
        )
        .await;
    let replaced = events_of(&replacement, "authorization.completed");
    assert_eq!(replaced.len(), 1, "{replacement:#?}");
    assert_eq!(replaced[0]["data"]["name"], "weather");
    assert_eq!(replaced[0]["data"]["outcome"], "failed");
    session
        .next_until("replacement authorization park", is("session.waiting"))
        .await;

    let stale = authorization_callback(
        &authorization_attempt_id(&first_attempt),
        "stale-oauth-code",
    );
    runtime
        .resume_session_inbox(&session.command_token(), stale.clone())
        .await;
    runtime
        .resume_session_inbox(&session.command_token(), stale)
        .await;
    runtime
        .resume_session_inbox(
            &session.command_token(),
            authorization_callback(&authorization_attempt_id(&replacement), "oauth-code"),
        )
        .await;
    let callback_turn = session
        .next_until(
            "replacement authorization callback turn",
            is("session.waiting"),
        )
        .await;
    assert_eq!(
        events_of(&callback_turn, "authorization.completed").len(),
        1,
        "{callback_turn:#?}"
    );
    assert_eq!(auth.complete_calls.load(Ordering::SeqCst), 1);
    session.cancel().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn completes_the_challenge_after_a_no_op_cancel_consumed_the_parked_wait() {
    let (runtime, auth) = weather_auth_runtime("workflow-entry-auth-cancel").await;
    let continuation_token = "http:workflow-entry-auth-cancel";
    let mut session = start_weather(&runtime, continuation_token, RunMode::Conversation).await;
    let first = session
        .next_until("initial auth-required event", is("authorization.required"))
        .await;
    session
        .next_until("authorization park boundary", is("session.waiting"))
        .await;

    // A cancel with no active turn is consumed by the parked wait without producing a parent
    // turn. The callback must still surface in the continued wait.
    runtime
        .wait_for_hook(
            &session.session_id,
            Some(&session_inbox_hook_token(continuation_token)),
        )
        .await;
    runtime
        .resume_session_inbox(continuation_token, json!({ "kind": "cancel" }))
        .await;
    // Let the owner consume the no-op cancel and re-enter the parked wait first.
    tokio::time::sleep(Duration::from_millis(250)).await;
    runtime
        .resume_session_inbox(
            &session.command_token(),
            authorization_callback(&authorization_attempt_id(&first), "oauth-code"),
        )
        .await;
    let callback_turn = session
        .next_until("authorization callback turn", is("session.waiting"))
        .await;
    let completed = events_of(&callback_turn, "authorization.completed");
    assert_eq!(auth.complete_calls.load(Ordering::SeqCst), 1);
    assert_eq!(completed.len(), 1, "{callback_turn:#?}");
    assert_eq!(completed[0]["data"]["name"], "weather");
    assert_eq!(completed[0]["data"]["outcome"], "authorized");
    assert!(events_of(&callback_turn, "turn.cancelled").is_empty());
    session.cancel().await;
}

// ---------------------------------------------------------------------------------------------
// Delegated callers
// ---------------------------------------------------------------------------------------------

/// A delegated child started by `parent-session`'s call `call_id`. Its "parent" inbox is the
/// child's own continuation inbox, so the notifications it sends its caller land in its own run
/// where the test can read them (eve's `waitForRuntimeActionResult(child.runId, …)`).
fn delegated_child_input(message: &str, continuation_token: &str, request_input: bool) -> RunInput {
    let mut adapter = adam_subagents::adapter::subagent_adapter();
    adapter.state = json!({
        "callId": "call-1",
        "parentContinuationToken": session_inbox_hook_token(continuation_token),
        "parentSessionId": "parent-session",
        "subagentName": "researcher",
    })
    .as_object()
    .cloned();
    let mut input = RunInput::new(
        adapter,
        None,
        RunInputMessage {
            local_allowance: None,
            message: Some(UserContent::text(message)),
            ..Default::default()
        },
        RunMode::Conversation,
    );
    input.continuation_token = Some(continuation_token.to_string());
    if request_input {
        input.capabilities = Some(SessionCapabilities {
            request_input: Some(true),
        });
    }
    input
}

/// Polls the run's received hook payloads for the first one `matches` accepts.
async fn wait_for_received(
    runtime: &TestRuntime,
    run_id: &str,
    label: &str,
    matches: impl Fn(&Value) -> bool,
) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let received = runtime.received_hook_payloads(run_id).await;
        if let Some(payload) = received.iter().find(|payload| matches(payload)) {
            return payload.clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {label}; received {received:#?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// eve's `waitForRuntimeActionResult`.
async fn wait_for_runtime_action_result(
    runtime: &TestRuntime,
    run_id: &str,
    call_id: &str,
) -> Value {
    wait_for_received(
        runtime,
        run_id,
        &format!("delegated result {call_id}"),
        |payload| {
            payload["kind"] == "runtime-action-result"
                && payload["results"]
                    .as_array()
                    .is_some_and(|results| results.iter().any(|result| result["callId"] == call_id))
        },
    )
    .await
}

/// `{ sessionId, status: "accepted" }`.
fn assert_accepted(result: &adam_protocol::SessionCommandResult, session_id: &str) {
    assert!(
        matches!(
            result,
            adam_protocol::SessionCommandResult::Send(
                adam_protocol::SessionSendCommandResult::Accepted { session_id: accepted, .. }
            ) if accepted == session_id
        ),
        "{result:?}"
    );
}

fn subagent_result<'a>(payload: &'a Value, call_id: &str) -> &'a Value {
    payload["results"]
        .as_array()
        .and_then(|results| results.iter().find(|result| result["callId"] == call_id))
        .expect("the result for the call")
}

fn follow_up_command(call_id: &str, reply_to: &str, message: &str) -> SessionCommand {
    SessionCommand::Send(adam_protocol::SendCommand {
        caller: Some(
            serde_json::from_value::<TurnCaller>(json!({
                "callId": call_id,
                "replyTo": { "kind": "hook", "token": reply_to },
                "subagentName": "researcher",
            }))
            .expect("caller"),
        ),
        payload: adam_protocol::DeliverPayload {
            message: Some(UserContent::text(message)),
            ..Default::default()
        },
        ..Default::default()
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn notifies_each_delegated_conversation_turn_and_remains_available_via_agent_id() {
    let runtime = TestRuntime::start(TestApp::named("workflow-entry-delegated-conversation")).await;
    let child_token = "subagent:parent-session:call-1";
    let mut child = runtime
        .create_session(delegated_child_input(
            "delegated first turn",
            child_token,
            false,
        ))
        .await;
    let first = child.next_turn().await;
    assert_eq!(
        first.last().map(|e| &e["type"]),
        Some(&json!("session.waiting"))
    );
    let result = wait_for_runtime_action_result(&runtime, &child.session_id, "call-1").await;
    let first_result = subagent_result(&result, "call-1");
    assert_eq!(first_result["kind"], "subagent-result");
    assert_eq!(first_result["subagentName"], "researcher");
    assert!(
        first_result["output"]
            .as_str()
            .is_some_and(|output| output.contains("delegated first turn")),
        "{result:#}"
    );

    let accepted = runtime
        .runtime
        .dispatch_session(
            &child.session_id,
            follow_up_command(
                "call-2",
                &session_inbox_hook_token(child_token),
                "delegated follow-up turn",
            ),
        )
        .await
        .expect("dispatch");
    assert_accepted(&accepted, &child.session_id);
    let second = child.next_turn().await;
    assert_eq!(
        second.last().map(|e| &e["type"]),
        Some(&json!("session.waiting"))
    );
    let result = wait_for_runtime_action_result(&runtime, &child.session_id, "call-2").await;
    let second_result = subagent_result(&result, "call-2");
    assert_eq!(second_result["kind"], "subagent-result");
    assert_eq!(second_result["subagentName"], "researcher");
    assert!(
        second_result["output"]
            .as_str()
            .is_some_and(|output| output.contains("delegated follow-up turn")),
        "{result:#}"
    );

    // eve's `listCallerStepNames`: each turn binds and notifies its caller; the initial caller
    // is resolved once.
    let mut caller_steps: Vec<String> = runtime
        .steps(&child.session_id)
        .await
        .into_iter()
        .map(|step| step.step_name)
        .filter(|name| {
            [
                "bindTurnCallerContext",
                "notifyTurnCaller",
                "resolveInitialTurnCaller",
            ]
            .contains(&name.as_str())
        })
        .collect();
    caller_steps.sort();
    assert_eq!(
        caller_steps,
        vec![
            "bindTurnCallerContext",
            "bindTurnCallerContext",
            "notifyTurnCaller",
            "notifyTurnCaller",
            "resolveInitialTurnCaller",
        ]
    );
    child.cancel().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn forwards_continued_turn_hitl_through_the_rebound_caller() {
    // eve authors an always-approval `approve_change` tool: `ask_question` is not a framework
    // default, so the HITL request comes from the approval gate.
    let mut approve_change = ToolDefinition::new(
        "Apply a change after the user approves it.",
        serde_json::Map::new(),
        Arc::new(|_input, _ctx| {
            Box::pin(async { Ok(ToolOutcome::Value(json!({ "applied": true }))) })
        }),
    );
    approve_change.approval = Some(Approval::always());
    let runtime = TestRuntime::start(
        TestApp::named("workflow-entry-delegated-hitl-rebind")
            .with_tool("approve_change", approve_change),
    )
    .await;
    let first_caller_token = "subagent:parent-session:call-1";
    let mut child = runtime
        .create_session(delegated_child_input(
            "delegated first turn",
            first_caller_token,
            true,
        ))
        .await;
    child.next_turn().await;
    wait_for_runtime_action_result(&runtime, &child.session_id, "call-1").await;

    let accepted = runtime
        .runtime
        .dispatch_session(
            &child.session_id,
            follow_up_command(
                "call-2",
                &session_inbox_hook_token(&session_command_hook_token(&child.session_id)),
                "Use the approve_change tool exactly once.",
            ),
        )
        .await
        .expect("dispatch");
    assert_accepted(&accepted, &child.session_id);
    let second = child.next_turn().await;
    assert_eq!(
        events_of(&second, "input.requested").len(),
        1,
        "{second:#?}"
    );
    let request = wait_for_received(
        &runtime,
        &child.session_id,
        "a subagent input request from call-2",
        |payload| payload["kind"] == "subagent-input-request" && payload["callId"] == "call-2",
    )
    .await;
    assert_eq!(request["subagentName"], "researcher");
    child.cancel().await;
}

// ---------------------------------------------------------------------------------------------
// Task mode
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn returns_agent_declared_structured_output_in_task_mode() {
    let runtime = TestRuntime::start(
        TestApp::named("workflow-entry-task-output-schema").with_output_schema(json!({
            "properties": { "summary": { "type": "string" } },
            "required": ["summary"],
            "type": "object",
        })),
    )
    .await;
    let session = runtime
        .create_session(run_input(
            Some("hello there"),
            RunMode::Task,
            Some("http:workflow-entry-task-output-schema"),
            None,
        ))
        .await;
    // The result also carries the session's token usage (`WorkflowEntryResult.usage`).
    assert_eq!(
        runtime.return_value(&session.session_id).await["output"],
        json!({ "summary": "structured-output" })
    );
}

// ---------------------------------------------------------------------------------------------
// Subagent lineage
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn emits_parent_lineage_and_the_subagent_trigger_onto_a_subagent_workflow_run() {
    let runtime = TestRuntime::start(TestApp::named("workflow-entry-subagent-tags")).await;
    // eve's context carries the `subagent` channel with empty state: no delegated caller to
    // notify, only the lineage.
    let mut adapter = adam_subagents::adapter::subagent_adapter();
    adapter.state = Some(Default::default());
    let mut input = RunInput::new(
        adapter,
        None,
        RunInputMessage {
            local_allowance: None,
            message: Some(UserContent::text("subagent tag round-trip")),
            ..Default::default()
        },
        RunMode::Task,
    );
    input.continuation_token = Some("subagent:parent-session:call-subagent-1".into());
    input.parent = Some(adam_protocol::SessionParent {
        call_id: "call-subagent-1".into(),
        root_session_id: "root-session".into(),
        session_id: "parent-session".into(),
        turn: adam_protocol::SessionTurn {
            id: "turn-parent".into(),
            sequence: 2,
        },
    });
    input.audience_auth = Some(None);
    input.inherited_conversation = Some(adam_protocol::ConversationContext {
        channel: adam_protocol::ConversationChannel {
            kind: adam_protocol::InstrumentationChannelKind::normalize(Some("subagent")),
            name: None,
        },
        audience: adam_protocol::ChannelAudience::Public,
        mode: RunMode::Task,
        environment: adam_protocol::ConversationEnvironment::Production,
        principal_type: "anonymous".into(),
    });
    let session = runtime.create_session(input).await;
    let output = runtime.return_value(&session.session_id).await;
    assert!(
        output["output"]
            .as_str()
            .is_some_and(|text| text.contains("subagent tag round-trip")),
        "{output}"
    );
    let attributes = runtime
        .engine
        .store()
        .get_run(&session.session_id)
        .await
        .expect("run")
        .attributes;
    let attribute = |key: &str| attributes.get(key).map(String::as_str);
    assert_eq!(attribute("$eve.type"), Some("subagent"), "{attributes:?}");
    assert_eq!(attribute("$eve.is_trace_content_visible"), Some("true"));
    assert_eq!(attribute("$eve.parent"), Some("parent-session"));
    assert_eq!(attribute("$eve.parent_call"), Some("call-subagent-1"));
    assert_eq!(attribute("$eve.parent_turn"), Some("turn-parent"));
    assert_eq!(attribute("$eve.root"), Some("root-session"));
    assert_eq!(attribute("$eve.trigger"), Some("subagent"));
}
