//! Exercises the cross-channel `ctx.to(channel, target).send(...)` path (`agent/channels/webhook.ts`):
//! the `/webhook` handler does not start a session of its own; it hands the message off to the
//! `target` channel and returns the new session id so the eval can stream the resulting turn.
//!
//! `adam::channel!` is not in the macro set yet (see `hello/agent/channels/webhook.rs`), so this
//! definition is exported through the generic `adam::export!` escape hatch.

use adam::channel::{
    ChannelDefinition, ChannelResponse, CrossChannelSendOptions, define_channel, post,
};
use adam_protocol::{AuthAttributeValue, AuthAttributes, SessionAuthContext, TurnPolicy};

#[derive(serde::Deserialize, Default)]
struct WebhookBody {
    message: Option<String>,
    #[serde(rename = "sessionRef")]
    session_ref: Option<String>,
    #[serde(rename = "turnPolicy")]
    turn_policy: Option<TurnPolicy>,
}

fn smoke_test_auth() -> SessionAuthContext {
    let mut attributes = AuthAttributes::new();
    attributes.insert(
        "source".to_string(),
        AuthAttributeValue::One("smoke-test".to_string()),
    );
    SessionAuthContext {
        attributes,
        authenticator: "webhook".to_string(),
        issuer: None,
        principal_id: "smoke-test".to_string(),
        principal_type: "service".to_string(),
        subject: None,
    }
}

adam::export!(
    define_channel(ChannelDefinition::<()>::new(vec![post(
        "/webhook",
        |request, args| async move {
            let body: WebhookBody = request.json().unwrap_or_default();
            let session_ref = body
                .session_ref
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
            let message = body
                .message
                .unwrap_or_else(|| "Reply with the single word: hello.".to_string());

            let target_channel = crate::__adam_modules::channels::target::channel();
            let session = (args.to)(
                target_channel.as_ref(),
                adam::serde_json::json!({ "sessionRef": session_ref }),
            )?
            .send(
                message,
                CrossChannelSendOptions {
                    context: None,
                    title: None,
                    task_delivery_policy: None,
                    auth: Some(smoke_test_auth()),
                    turn_policy: body.turn_policy,
                    ..Default::default()
                },
            )
            .await?;

            Ok(ChannelResponse::ok_json(&adam::serde_json::json!({
                "ok": true,
                "sessionId": session.receipt().session_id,
            })))
        },
    )]))
    .into_export()
);
