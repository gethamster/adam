//! Chat-style channel for continuation-addressed session-control evals.
//!
//! Messages address a thread by channel-local continuation token. The stop and session-control
//! routes act through channel operations without knowing the runtime session id.
//!
//! `adam::channel! { .. }` is not in the macro set yet (see `hello/agent/channels/webhook.rs`),
//! so this is authored through the generic `adam::export!` escape hatch, same as that fixture.

use adam_protocol::{AuthAttributeValue, SessionAuthContext, TurnPolicy, UserContent};

const AUTHENTICATOR: &str = "threads";
const DEFAULT_PRINCIPAL_ID: &str = "cancellation-eval";

fn base_auth(principal_id: &str) -> SessionAuthContext {
    let mut attributes = adam_protocol::AuthAttributes::new();
    attributes.insert(
        "source".to_string(),
        AuthAttributeValue::One("cancellation-eval".to_string()),
    );
    SessionAuthContext {
        attributes,
        authenticator: AUTHENTICATOR.to_string(),
        issuer: None,
        principal_id: principal_id.to_string(),
        principal_type: "service".to_string(),
        subject: None,
    }
}

/// `actor` is tri-state on the wire: absent or a string picks/falls back to the default
/// principal; an explicit JSON `null` means anonymous (no auth).
fn auth_from_actor(body: &adam::JsonValue) -> Option<SessionAuthContext> {
    match body.get("actor") {
        Some(adam::JsonValue::Null) => None,
        Some(adam::JsonValue::String(actor)) => Some(base_auth(actor)),
        _ => Some(base_auth(DEFAULT_PRINCIPAL_ID)),
    }
}

fn turn_policy_from(body: &adam::JsonValue) -> Option<TurnPolicy> {
    match body.get("turnPolicy").and_then(|v| v.as_str()) {
        Some("queue") => Some(TurnPolicy::Queue),
        Some("steer") => Some(TurnPolicy::Steer),
        _ => None,
    }
}

fn thread_id(args: &adam::channel::routes::RouteHandlerArgs) -> String {
    args.params.get("threadId").cloned().unwrap_or_default()
}

fn parse_body(request: &adam::channel::http::ChannelRequest) -> adam::JsonValue {
    serde_json::from_slice(&request.body).unwrap_or(adam::JsonValue::Object(Default::default()))
}

adam::export!(
    adam::channel::define_channel::define_channel(
        adam::channel::define_channel::ChannelDefinition::<()>::new(vec![
            adam::channel::routes::post("/threads/:threadId/messages", |request, args| async move {
                let body = parse_body(&request);
                let message = body
                    .get("message")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_string();
                let source = (args.from)(&thread_id(&args))?;
                let session = source
                    .send(
                        UserContent::Text(message),
                        adam::channel::ChannelSendOptions {
                            auth: auth_from_actor(&body),
                            turn_policy: turn_policy_from(&body),
                            ..Default::default()
                        },
                    )
                    .await?;
                Ok(adam::channel::http::ChannelResponse::ok_json(
                    &adam::serde_json::json!({ "ok": true, "sessionId": session.id }),
                ))
            }),
            adam::channel::routes::post("/threads/:threadId/stop", |_request, args| async move {
                let source = (args.from)(&thread_id(&args))?;
                let result = source.cancel(None).await?;
                Ok(adam::channel::http::ChannelResponse::ok_json(
                    &adam_protocol::CancelTurnResponse { result },
                ))
            }),
            adam::channel::routes::post("/threads/:threadId/new", |_request, args| async move {
                let source = (args.from)(&thread_id(&args))?;
                let result = source
                    .reset(Some("E2E user requested /new".to_string()))
                    .await?;
                let mut body = serde_json::to_value(&adam_protocol::ResetResponse { result })
                    .map_err(|error| -> adam::channel::BoxError { Box::new(error) })?;
                if let adam::JsonValue::Object(map) = &mut body {
                    map.insert(
                        "acknowledgement".to_string(),
                        adam::JsonValue::String("Started a new conversation.".to_string()),
                    );
                }
                Ok(adam::channel::http::ChannelResponse::ok_json(&body))
            }),
            adam::channel::routes::post("/threads/:threadId/compact", |_request, args| async move {
                let source = (args.from)(&thread_id(&args))?;
                let result = source.compact().await?;
                Ok(adam::channel::http::ChannelResponse::ok_json(
                    &adam_protocol::SessionMaintenanceResponse { result },
                ))
            }),
            adam::channel::routes::post("/threads/:threadId/clear", |_request, args| async move {
                let source = (args.from)(&thread_id(&args))?;
                let result = source.clear().await?;
                Ok(adam::channel::http::ChannelResponse::ok_json(
                    &adam_protocol::SessionMaintenanceResponse { result },
                ))
            }),
            adam::channel::routes::post("/threads/:threadId/owner", |_request, args| async move {
                let session = (args.resolve_session)(&thread_id(&args)).await?;
                Ok(adam::channel::http::ChannelResponse::ok_json(
                    &adam::serde_json::json!({ "sessionId": session.map(|s| s.id) }),
                ))
            }),
        ])
    )
    .into_export()
);
