//! Cases ported from eve's `public/definitions/channel.test.ts` (`describe("defineChannel")`).
//!
//! "advertises typed cross-channel receive targets from raw defineChannel" is ported below as
//! `advertises_typed_cross_channel_receive_targets_from_raw_definechannel` (the typed view is
//! `ReceiveInput::target_as::<T>()`).
//!
//! Five cases are TS type-level-only in eve (no runtime `expect()`, purely `@ts-expect-error`/
//! type-assignment checks) and have no Rust test to port to; they are enforced by the Rust
//! signatures instead: "infers channel metadata from metadata() return values", "infers state,
//! context, and metadata without explicit channel generics", "falls back to open metadata for
//! channels without metadata()", "preserves wrapper metadata on Slack and Twilio channel return
//! types", and "type-checks channel metadata projections against the declared shape" (`metadata()`
//! returns a `JsonValue` projection; `ChannelDefinition<C>` fixes the context type).

use std::sync::Arc;

use adam_context::keys::{
    CONTINUATION_HOOK_TOKENS_KEY, CONTINUATION_TOKEN_KEY, SESSION_ID_KEY, SESSION_KEY, Session,
};
use adam_context::{ContextContainer, scoped, share};
use adam_definitions::channel::{
    ChannelCors, ChannelCorsOptions, ChannelRouteMethod, CorsMaxAge, CorsOrigin, CorsPreflight,
    WildcardOrList,
};
use adam_protocol::{
    AudienceCaller, ChannelAudience, ConversationChannel, ConversationEnvironment,
    InstrumentationChannelKind, ReasoningAppendedData, ReasoningCompletedData, RunMode,
    SessionAuth, SessionFailedData, SessionTurn, StreamEventBody, TurnPolicy, TurnStartedData,
};
use http::StatusCode;
use parking_lot::Mutex;
use serde_json::json;

use super::*;
use crate::adapter::call_adapter_event_handler;
use crate::adapter_context::build_adapter_context;
use crate::audience::{ChannelAudienceSource, resolve_audience};
use crate::http::ChannelResponse;
use crate::routes::{WebSocketRouteHooks, post, ws};

fn routes() -> Vec<RouteDefinition> {
    vec![post("/x", |_, _| async {
        Ok(ChannelResponse::text(StatusCode::OK, "ok"))
    })]
}

fn fetch_file() -> FetchFileFn {
    Arc::new(|_url, _ctx| Box::pin(async { Ok(None) }))
}

fn audience_input(kind: &str, state: Option<JsonObject>) -> AudienceContext {
    AudienceContext {
        state,
        auth: None,
        caller: AudienceCaller::Anonymous,
        channel: ConversationChannel {
            kind: InstrumentationChannelKind::normalize(Some(kind)),
            name: None,
        },
        mode: RunMode::Conversation,
        environment: ConversationEnvironment::Production,
    }
}

fn session_context(session_id: &str, continuation_token: Option<&str>) -> SharedContext {
    let mut container = ContextContainer::new();
    container.set(&SESSION_ID_KEY, session_id.to_string());
    container.set(
        &SESSION_KEY,
        Session {
            auth: SessionAuth {
                current: None,
                initiator: None,
            },
            parent: None,
            session_id: session_id.to_string(),
            turn: SessionTurn {
                id: "turn-1".into(),
                sequence: 0,
            },
        },
    );
    if let Some(token) = continuation_token {
        container.set(&CONTINUATION_TOKEN_KEY, token.to_string());
    }
    share(container)
}

/// "preserves the configured turn policy"
#[test]
fn preserves_the_configured_turn_policy() {
    let channel =
        define_channel(ChannelDefinition::<()>::new(routes()).turn_policy(TurnPolicy::Queue));
    assert_eq!(channel.turn_policy, Some(TurnPolicy::Queue));
}

/// "returns the bare passthrough adapter when nothing is configured"
#[test]
fn returns_the_bare_passthrough_adapter_when_nothing_is_configured() {
    let channel = define_channel(ChannelDefinition::<()>::new(routes()));
    assert_eq!(channel.adapter.kind, "http");
    assert!(channel.adapter.fetch_file().is_none());
    assert!(channel.cors.is_none());
}

/// "normalizes channel CORS options"
#[test]
fn normalizes_channel_cors_options() {
    let channel = define_channel(ChannelDefinition::<()>::new(routes()).cors(
        ChannelCors::Options(ChannelCorsOptions {
            allow_headers: Some(WildcardOrList::List(vec![
                "authorization".into(),
                "content-type".into(),
            ])),
            credentials: Some(true),
            expose_headers: Some(WildcardOrList::List(vec!["x-eve-session-id".into()])),
            max_age: Some(CorsMaxAge::Seconds(600)),
            methods: Some(WildcardOrList::List(vec!["POST".into()])),
            origin: Some(CorsOrigin::List(vec!["https://app.example.com".into()])),
            preflight: Some(CorsPreflight {
                status_code: Some(200),
            }),
        }),
    ));
    assert_eq!(
        serde_json::to_value(&channel.cors).unwrap(),
        json!({
            "allowHeaders": ["authorization", "content-type"],
            "credentials": true,
            "exposeHeaders": ["x-eve-session-id"],
            "maxAge": "600",
            "methods": ["POST"],
            "origin": ["https://app.example.com"],
            "preflight": { "statusCode": 200 },
        })
    );
}

/// "uses an empty options object for permissive CORS"
#[test]
fn uses_an_empty_options_object_for_permissive_cors() {
    let channel =
        define_channel(ChannelDefinition::<()>::new(routes()).cors(ChannelCors::Enabled(true)));
    assert_eq!(serde_json::to_value(&channel.cors).unwrap(), json!({}));
}

/// "declares websocket routes with an eve-owned route discriminator"
#[test]
fn declares_websocket_routes_with_an_eve_owned_route_discriminator() {
    let channel = define_channel(ChannelDefinition::<()>::new(vec![ws(
        "/ws",
        |_, _| async {
            Ok(
                WebSocketRouteHooks::default().on_message(|peer, message| async move {
                    peer.send(message.data);
                    Ok(())
                }),
            )
        },
    )]));
    assert_eq!(channel.routes.len(), 1);
    assert_eq!(channel.routes[0].method(), ChannelRouteMethod::Websocket);
    assert_eq!(channel.routes[0].path(), "/ws");
    assert!(channel.routes[0].is_websocket());
}

/// "puts a declared fetchFile on the built adapter"
#[test]
fn puts_a_declared_fetchfile_on_the_built_adapter() {
    let fetch = fetch_file();
    let mut definition = ChannelDefinition::<()>::new(routes());
    definition.fetch_file = Some(fetch.clone());
    let channel = define_channel(definition);
    assert!(Arc::ptr_eq(&channel.adapter.fetch_file().unwrap(), &fetch));
}

/// "escapes the bare-passthrough fast path when only fetchFile is declared"
#[test]
fn escapes_the_bare_passthrough_fast_path_when_only_fetchfile_is_declared() {
    // fetchFile counts as behavior, so the adapter must be registered under a non-framework
    // kind for the staging layer to reach it.
    let fetch = fetch_file();
    let mut definition = ChannelDefinition::<()>::new(routes());
    definition.fetch_file = Some(fetch.clone());
    let channel = define_channel(definition);
    assert_eq!(channel.adapter.kind, "defineChannel");
    assert!(Arc::ptr_eq(&channel.adapter.fetch_file().unwrap(), &fetch));
}

/// "types and attaches channel metadata projections"
#[test]
fn types_and_attaches_channel_metadata_projections() {
    let channel = define_channel(
        ChannelDefinition::<()>::new(routes())
            .state(json!({ "threadTs": null }))
            .metadata(|state| Ok(json!({ "threadTs": state.get("threadTs").cloned() }))),
    );
    assert_eq!(channel.adapter.kind, "defineChannel");
    let metadata = channel.adapter.instrumentation().metadata.unwrap();
    assert_eq!(
        metadata(channel.adapter.state.as_ref()).unwrap(),
        json!({ "threadTs": null })
    );
}

/// "keeps the HTTP fast path when only an audience classifier is declared"
#[test]
fn keeps_the_http_fast_path_when_only_an_audience_classifier_is_declared() {
    let channel = define_channel(
        ChannelDefinition::<()>::new(routes()).audience(|_| Ok(ChannelAudience::Public)),
    );
    assert_eq!(channel.adapter.kind, "http");
    let instrumentation = channel.adapter.instrumentation();
    assert!(instrumentation.metadata.is_none());
    let audience = instrumentation.audience.unwrap();
    assert_eq!(
        audience(&audience_input("http", None)).unwrap(),
        ChannelAudience::Public
    );
}

/// "drops the former audience key from custom metadata"
#[test]
fn drops_the_former_audience_key_from_custom_metadata() {
    let channel = define_channel(
        ChannelDefinition::<()>::new(routes())
            .metadata(|_| Ok(json!({ "audience": "public", "custom": "value" }))),
    );
    let metadata = channel.adapter.instrumentation().metadata.unwrap();
    assert_eq!(
        metadata(channel.adapter.state.as_ref()).unwrap(),
        json!({ "custom": "value" })
    );
}

/// "classifies legacy metadata audience after defineChannel strips it"
///
/// eve also asserts the one-shot deprecation `console.warn`; adam emits it through `tracing`
/// (`audience::warn_deprecated_metadata_audience`, deduplicated per kind), which this test does
/// not capture.
#[test]
fn classifies_legacy_metadata_audience_after_definechannel_strips_it() {
    let channel = define_channel(
        ChannelDefinition::<()>::new(routes())
            .metadata(|_| Ok(json!({ "audience": "public", "custom": "value" }))),
    );
    let instrumentation = channel.adapter.instrumentation();
    let source = ChannelAudienceSource {
        kind: &channel.adapter.kind,
        state: channel.adapter.state.as_ref(),
        instrumentation: instrumentation.clone(),
    };
    assert_eq!(
        resolve_audience(
            &source,
            &audience_input("channel:legacy", channel.adapter.state.clone())
        ),
        ChannelAudience::Public
    );
    let metadata = instrumentation.metadata.unwrap();
    assert_eq!(
        metadata(channel.adapter.state.as_ref()).unwrap(),
        json!({ "custom": "value" })
    );
}

/// "wires a turn.cancelled handler onto the built adapter"
#[test]
fn wires_a_turn_cancelled_handler_onto_the_built_adapter() {
    let channel = define_channel(ChannelDefinition::<()>::new(routes()).events(
        ChannelEvents::default().turn_cancelled(|event, _, _| async move {
            let _turn_id: String = event.turn_id;
            Ok(())
        }),
    ));
    assert!(
        channel
            .adapter
            .behavior
            .event_types()
            .contains(&"turn.cancelled")
    );
    assert_eq!(channel.event_names, vec!["turn.cancelled"]);
}

/// "preserves state + context + events when fetchFile is also declared"
#[test]
fn preserves_state_context_events_when_fetchfile_is_also_declared() {
    let fetch = fetch_file();
    let mut definition = ChannelDefinition::<()>::new(routes()).state(json!({ "turnId": null }));
    definition.fetch_file = Some(fetch.clone());
    let channel = define_channel(definition);
    assert_eq!(channel.adapter.kind, "defineChannel");
    assert_eq!(
        channel.adapter.state.clone().map(JsonValue::Object),
        Some(json!({ "turnId": null }))
    );
    assert!(channel.adapter.behavior.has_deliver());
    assert!(channel.adapter.behavior.has_adapter_context_factory());
    assert!(Arc::ptr_eq(&channel.adapter.fetch_file().unwrap(), &fetch));
}

/// "honors kindHint on the bare-passthrough fast path"
#[test]
fn honors_kindhint_on_the_bare_passthrough_fast_path() {
    let channel = define_channel(ChannelDefinition::<()>::new(routes()).kind_hint("slack"));
    assert_eq!(channel.adapter.kind, "slack");
    assert!(!channel.adapter.carries_behavior());
}

/// "honors kindHint on the full-behavior adapter"
#[test]
fn honors_kindhint_on_the_full_behavior_adapter() {
    let channel = define_channel(
        ChannelDefinition::<()>::new(routes())
            .kind_hint("slack")
            .state(json!({ "turnId": null })),
    );
    assert_eq!(channel.adapter.kind, "slack");
    assert!(channel.adapter.carries_behavior());
}

/// "hands the live SessionHandle to the context() factory and exposes it on ctx.session"
///
/// adam builds the channel context lazily, on the first `deliver` / event of a step, so the
/// factory runs when the first handler needs it rather than inside `build_adapter_context`.
#[tokio::test]
async fn hands_the_live_sessionhandle_to_the_context_factory_and_exposes_it_on_ctx_session() {
    struct SlackContext {
        session: crate::session::SessionHandle,
    }
    let captured: Arc<Mutex<Vec<crate::session::SessionHandle>>> = Arc::default();
    let exposed: Arc<Mutex<Vec<String>>> = Arc::default();
    let channel = define_channel(
        ChannelDefinition::<SlackContext>::new(routes())
            .kind_hint("slack")
            .state(json!({ "threadTs": null }))
            .context({
                let captured = captured.clone();
                move |_state, session| {
                    captured.lock().push(session.clone());
                    Ok(SlackContext { session })
                }
            })
            .events(ChannelEvents::default().turn_started({
                let exposed = exposed.clone();
                move |_, channel: ChannelContext<SlackContext>, _| {
                    exposed.lock().push(channel.channel.session.id());
                    exposed.lock().push(channel.session.id());
                    async { Ok(()) }
                }
            })),
    );

    let ctx = session_context("sess-slack", Some("slack:C123:"));
    let adapter_ctx = build_adapter_context(&channel.adapter, ctx.clone());
    let event = StreamEventBody::TurnStarted(TurnStartedData {
        sequence: 0,
        turn_id: "turn-1".into(),
        trace: None,
    });
    scoped(
        ctx.clone(),
        call_adapter_event_handler(&channel.adapter, &event, &adapter_ctx),
    )
    .await
    .expect("channel event handler");

    assert_eq!(captured.lock().len(), 1);
    // The context value and ctx.session expose the same live session.
    assert_eq!(*exposed.lock(), vec!["sess-slack", "sess-slack"]);

    let session = captured.lock()[0].clone();
    session
        .continuation()
        .expect("continuation in scope")
        .alias("C123:T456")
        .unwrap();
    let guard = ctx.lock();
    assert_eq!(
        guard.get_cloned(&CONTINUATION_HOOK_TOKENS_KEY),
        Some(vec![
            "slack:C123:".to_string(),
            "slack:C123:T456".to_string()
        ])
    );
    assert_eq!(
        guard.get_cloned(&CONTINUATION_TOKEN_KEY),
        Some("slack:C123:T456".to_string())
    );
}

/// "passes SessionContext as third arg to event handlers inside the ALS scope"
#[tokio::test]
async fn passes_sessioncontext_as_third_arg_to_event_handlers_inside_the_als_scope() {
    let observed: Arc<Mutex<Vec<String>>> = Arc::default();
    let channel = define_channel(ChannelDefinition::<()>::new(routes()).events(
        ChannelEvents::default().turn_started({
            let observed = observed.clone();
            move |_, _, ctx| {
                let session = ctx.session();
                observed.lock().push(session.id.clone());
                observed
                    .lock()
                    .push(serde_json::to_string(&session.turn).unwrap());
                async { Ok(()) }
            }
        }),
    ));
    let ctx = session_context("sess-channel-test", None);
    let adapter_ctx = build_adapter_context(&channel.adapter, ctx.clone());
    let event = StreamEventBody::TurnStarted(TurnStartedData {
        sequence: 0,
        turn_id: "turn-1".into(),
        trace: None,
    });
    scoped(
        ctx,
        call_adapter_event_handler(&channel.adapter, &event, &adapter_ctx),
    )
    .await
    .expect("channel event handler");
    assert_eq!(
        *observed.lock(),
        vec![
            "sess-channel-test".to_string(),
            json!({ "id": "turn-1", "sequence": 0 }).to_string(),
        ]
    );
}

/// "registers reasoning event handlers with channel and session context"
#[tokio::test]
async fn registers_reasoning_event_handlers_with_channel_and_session_context() {
    let appended: Arc<Mutex<Vec<ReasoningAppendedData>>> = Arc::default();
    let completed: Arc<Mutex<Vec<ReasoningCompletedData>>> = Arc::default();
    let sessions: Arc<Mutex<Vec<String>>> = Arc::default();
    let channel = define_channel(
        ChannelDefinition::<()>::new(routes()).events(
            ChannelEvents::default()
                .reasoning_appended({
                    let appended = appended.clone();
                    let sessions = sessions.clone();
                    move |data, _, ctx| {
                        appended.lock().push(data);
                        sessions.lock().push(ctx.session().id.clone());
                        async { Ok(()) }
                    }
                })
                .reasoning_completed({
                    let completed = completed.clone();
                    move |data, _, _| {
                        completed.lock().push(data);
                        async { Ok(()) }
                    }
                }),
        ),
    );
    let ctx = session_context("sess-channel-test", None);
    let adapter_ctx = build_adapter_context(&channel.adapter, ctx.clone());
    let events = [
        StreamEventBody::ReasoningAppended(ReasoningAppendedData {
            reasoning_delta: "Need".into(),
            sequence: 0,
            step_index: 0,
            turn_id: "turn-1".into(),
        }),
        StreamEventBody::ReasoningCompleted(ReasoningCompletedData {
            reasoning: "Need to inspect the repo.".into(),
            sequence: 0,
            step_index: 0,
            turn_id: "turn-1".into(),
        }),
    ];
    for event in &events {
        scoped(
            ctx.clone(),
            call_adapter_event_handler(&channel.adapter, event, &adapter_ctx),
        )
        .await
        .expect("channel event handler");
    }
    assert_eq!(appended.lock()[0].reasoning_delta, "Need");
    assert_eq!(appended.lock()[0].turn_id, "turn-1");
    assert_eq!(completed.lock()[0].reasoning, "Need to inspect the repo.");
    assert_eq!(completed.lock()[0].turn_id, "turn-1");
    assert_eq!(*sessions.lock(), vec!["sess-channel-test"]);
}

/// "session.failed exposes its session id in event data without a ctx parameter"
#[tokio::test]
async fn session_failed_exposes_its_session_id_in_event_data_without_a_ctx_parameter() {
    let observed: Arc<Mutex<Vec<String>>> = Arc::default();
    let channel = define_channel(ChannelDefinition::<()>::new(routes()).events(
        ChannelEvents::default().session_failed({
            let observed = observed.clone();
            // Two parameters: `session.failed` handlers get no session context.
            move |data, _channel| {
                observed.lock().push(data.session_id);
                async { Ok(()) }
            }
        }),
    ));
    // No session in scope: the handler must not need one.
    let ctx = share(ContextContainer::new());
    let adapter_ctx = build_adapter_context(&channel.adapter, ctx);
    call_adapter_event_handler(
        &channel.adapter,
        &StreamEventBody::SessionFailed(SessionFailedData {
            code: "INTERNAL".into(),
            details: None,
            message: "boom".into(),
            session_id: "sess-1".into(),
        }),
        &adapter_ctx,
    )
    .await
    .expect("channel event handler");
    assert_eq!(*observed.lock(), vec!["sess-1"]);
}

/// "advertises typed cross-channel receive targets from raw defineChannel"
#[test]
fn advertises_typed_cross_channel_receive_targets_from_raw_definechannel() {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct ReceiveTarget {
        channel_id: String,
        thread_ts: Option<String>,
    }
    let input = crate::compiled_channel::ReceiveInput {
        history: None,
        context: None,
        title: None,
        output_schema: None,
        idempotency_key: None,
        message: adam_protocol::UserContent::text("hi"),
        target: json!({ "channelId": "C123" }),
        auth: None,
    };
    let target: ReceiveTarget = input.target_as().unwrap();
    assert_eq!(target.channel_id, "C123");
    assert_eq!(target.thread_ts, None);
    let missing = crate::compiled_channel::ReceiveInput {
        idempotency_key: None,
        target: json!({}),
        ..input
    };
    assert!(missing.target_as::<ReceiveTarget>().is_err());
}

#[path = "typed_channel_delivery_tests.rs"]
mod typed_channel_delivery_tests;

#[tokio::test]
async fn event_sessioncontext_uses_live_receiver_without_ambient_or_under_foreign_ambient() {
    for foreign_ambient in [false, true] {
        let expected = adam_definitions::context::SessionInfo {
            id: "receiver-session".into(),
            auth: serde_json::from_value(json!({"current":{"authenticator":"fixture",
                "principalId":"receiver-caller","principalType":"user","attributes":{}},
                "initiator":null}))
            .unwrap(),
            turn: SessionTurn {
                id: "receiver-turn".into(),
                sequence: 7,
            },
            parent: Some(adam_protocol::SessionParent {
                session_id: "receiving-parent".into(),
                root_session_id: "receiving-root".into(),
                call_id: "receiving-call".into(),
                turn: SessionTurn {
                    id: "parent-turn".into(),
                    sequence: 3,
                },
            }),
        };
        let receiver = session_context(&expected.id, None);
        receiver.lock().set(
            &SESSION_KEY,
            Session {
                session_id: expected.id.clone(),
                auth: expected.auth.clone(),
                turn: expected.turn.clone(),
                parent: expected.parent.clone(),
            },
        );
        let observed = Arc::new(Mutex::new(Vec::new()));
        let channel = define_channel(ChannelDefinition::<()>::new(routes()).events(
            ChannelEvents::default().turn_started({
                let observed = observed.clone();
                move |_, channel, callback| {
                    observed
                        .lock()
                        .push((channel.session.id(), callback.session().clone()));
                    async { Ok(()) }
                }
            }),
        ));
        let adapter = build_adapter_context(&channel.adapter, receiver);
        let event = StreamEventBody::TurnStarted(TurnStartedData {
            sequence: 7,
            turn_id: "receiver-turn".into(),
            trace: None,
        });
        if foreign_ambient {
            scoped(
                session_context("foreign-session", None),
                channel.adapter.behavior.on_event(&event, &adapter),
            )
            .await
            .unwrap();
        } else {
            assert!(adam_context::current_context().is_none());
            channel
                .adapter
                .behavior
                .on_event(&event, &adapter)
                .await
                .unwrap();
        }
        assert_eq!(*observed.lock(), vec![(expected.id.clone(), expected)]);
    }
}

#[tokio::test]
async fn event_sessioncontext_refuses_missing_receiver_even_with_valid_ambient_and_saved_state() {
    let observed = Arc::new(Mutex::new(false));
    let channel = define_channel(
        ChannelDefinition::<()>::new(routes())
            .state(json!({"sessionId":"saved-foreign","turnId":"saved-turn"}))
            .events(ChannelEvents::default().turn_started({
                let observed = observed.clone();
                move |_, _, _| {
                    *observed.lock() = true;
                    async { Ok(()) }
                }
            })),
    );
    let mut receiver = ContextContainer::new();
    receiver.set(&SESSION_ID_KEY, "receiver-without-live-session".into());
    let adapter = build_adapter_context(&channel.adapter, share(receiver));
    let event = StreamEventBody::TurnStarted(TurnStartedData {
        sequence: 0,
        turn_id: "saved-turn".into(),
        trace: None,
    });
    let result = scoped(
        session_context("ambient-session", None),
        channel.adapter.behavior.on_event(&event, &adapter),
    )
    .await;
    assert!(
        result.is_err(),
        "saved state and ambient context cannot supply receiver identity"
    );
    assert!(!*observed.lock());
}
