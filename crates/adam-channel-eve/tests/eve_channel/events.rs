//! `describe("eveChannel — events")`.

use std::sync::Arc;

use adam_channel::adapter::call_adapter_event_handler;
use adam_channel::adapter_context::build_adapter_context;
use adam_channel_eve::{
    EveChannelCors, EveChannelCorsOptions, EveChannelEvents, EveCorsList, EveCorsOrigin,
    eve_channel,
};
use adam_context::keys::{CONTINUATION_TOKEN_KEY, SESSION_ID_KEY, SESSION_KEY, Session};
use adam_context::{ContextContainer, scoped, share};
use adam_definitions::channel::ChannelMethod;
use adam_protocol::{SessionAuth, SessionTurn, StreamEventBody, create_message_completed_event};
use parking_lot::Mutex;
use serde_json::json;

use crate::support::none_input;

fn cors_json(input: adam_channel_eve::EveChannelInput) -> serde_json::Value {
    serde_json::to_value(&eve_channel(input).cors).unwrap()
}

/// "leaves CORS disabled by default"
#[test]
fn leaves_cors_disabled_by_default() {
    assert!(eve_channel(none_input()).cors.is_none());
}

/// "accepts true for explicit permissive CORS"
#[test]
fn accepts_true_for_explicit_permissive_cors() {
    assert_eq!(
        cors_json(none_input().cors(EveChannelCors::Enabled(true))),
        json!({})
    );
}

/// "allows CORS to be disabled"
#[test]
fn allows_cors_to_be_disabled() {
    assert!(
        eve_channel(none_input().cors(EveChannelCors::Enabled(false)))
            .cors
            .is_none()
    );
}

/// "normalizes higher-level CORS options"
#[test]
fn normalizes_higher_level_cors_options() {
    let cors = EveChannelCors::Options(EveChannelCorsOptions {
        allowed_headers: Some(EveCorsList::List(vec!["authorization".into()])),
        credentials: Some(true),
        exposed_headers: Some(EveCorsList::List(vec!["x-eve-session-id".into()])),
        max_age: Some(Some(300)),
        methods: Some(EveCorsList::List(vec![
            ChannelMethod::Post,
            ChannelMethod::Get,
        ])),
        origin: Some(EveCorsOrigin::One("https://app.example.com".into())),
        preflight_status: Some(200),
    });
    assert_eq!(
        cors_json(none_input().cors(cors)),
        json!({
            "allowHeaders": ["authorization"],
            "credentials": true,
            "exposeHeaders": ["x-eve-session-id"],
            "maxAge": "300",
            "methods": ["POST", "GET"],
            "origin": ["https://app.example.com"],
            "preflight": { "statusCode": 200 },
        })
    );
}

/// "passes wildcard values through inside CORS options"
#[test]
fn passes_wildcard_values_through_inside_cors_options() {
    let cors = EveChannelCors::Options(EveChannelCorsOptions {
        allowed_headers: Some(EveCorsList::Any),
        exposed_headers: Some(EveCorsList::Any),
        methods: Some(EveCorsList::Any),
        origin: Some(EveCorsOrigin::Any),
        ..Default::default()
    });
    assert_eq!(
        cors_json(none_input().cors(cors)),
        json!({
            "allowHeaders": "*",
            "exposeHeaders": "*",
            "methods": "*",
            "origin": "*",
        })
    );
}

/// "passes configured event handlers through with session context"
#[tokio::test]
async fn passes_configured_event_handlers_through_with_session_context() {
    let observed = Arc::new(Mutex::new(Vec::<String>::new()));
    let events = EveChannelEvents::default().message_completed({
        let observed = observed.clone();
        move |data, channel, ctx| {
            let observed = observed.clone();
            async move {
                let mut observed = observed.lock();
                observed.push(data.message.unwrap_or_default());
                observed.push(
                    channel
                        .continuation()
                        .map(|continuation| continuation.token)
                        .unwrap_or_default(),
                );
                observed.push(ctx.session().id.clone());
                Ok(())
            }
        }
    });
    let channel = eve_channel(none_input().events(events));

    let mut container = ContextContainer::new();
    container.set(&CONTINUATION_TOKEN_KEY, "eve:continuation".to_string());
    container.set(&SESSION_ID_KEY, "sess-eve-event".to_string());
    container.set(
        &SESSION_KEY,
        Session {
            auth: SessionAuth {
                current: None,
                initiator: None,
            },
            parent: None,
            session_id: "sess-eve-event".into(),
            turn: SessionTurn {
                id: "turn-1".into(),
                sequence: 1,
            },
        },
    );
    let ctx = share(container);
    let adapter_ctx = build_adapter_context(&channel.adapter, ctx.clone());
    let event: StreamEventBody =
        create_message_completed_event(None, Some("done".into()), 1, 0, "turn-1");
    scoped(
        ctx,
        call_adapter_event_handler(&channel.adapter, &event, &adapter_ctx),
    )
    .await
    .expect("channel event handler");

    assert_eq!(
        *observed.lock(),
        vec!["done", "continuation", "sess-eve-event"]
    );
}
