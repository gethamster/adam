//! Chat-style channel addressed by channel-local continuation token, for the session-timeout
//! rollover eval (see `hello/agent/channels/webhook.rs` for the `adam::export!` pattern this
//! follows).

use adam_protocol::{AuthAttributeValue, SessionAuthContext, UserContent};

fn auth() -> SessionAuthContext {
    let mut attributes = adam_protocol::AuthAttributes::new();
    attributes.insert(
        "source".to_string(),
        AuthAttributeValue::One("session-timeout-eval".to_string()),
    );
    SessionAuthContext {
        attributes,
        authenticator: "threads".to_string(),
        issuer: None,
        principal_id: "session-timeout-eval".to_string(),
        principal_type: "service".to_string(),
        subject: None,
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
                            auth: Some(auth()),
                            ..Default::default()
                        },
                    )
                    .await?;
                Ok(adam::channel::http::ChannelResponse::ok_json(
                    &adam::serde_json::json!({ "sessionId": session.id }),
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
