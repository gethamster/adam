//! Overrides the framework default `channels/eve` auth walk with a deterministic e2e-fixture
//! principal, forwarding a caller-supplied principal id (`agent/channels/eve.ts`).
//!
//! The framework's own `channels/eve` slot (`crates/adam/src/channels.rs::default_eve_channel`)
//! ships `[local_dev(), dev_server_auth(), placeholder_auth()]`; authoring this file replaces it
//! entirely, exactly as eve's `eveChannel({ auth })` does.

adam::export!(
    adam::channels::eve::channel::eve_channel(adam::channels::eve::types::EveChannelInput::new(vec![
        fixture_auth(),
    ]))
    .into_export()
);

fn fixture_auth() -> adam::channels::auth::AuthFn {
    adam::channels::auth::AuthFn::new(|request: adam::channel::http::ChannelRequest| async move {
        let principal_id = request
            .headers
            .get("x-eve-forwarded-principal-id")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string)
            .unwrap_or_else(|| "workflow-e2e-user".to_string());

        let mut attributes = adam_protocol::AuthAttributes::new();
        attributes.insert(
            "fixture".to_string(),
            adam_protocol::AuthAttributeValue::One("workflow-agent-probes".to_string()),
        );

        Ok(Some(adam_protocol::SessionAuthContext {
            attributes,
            authenticator: "e2e-fixture".to_string(),
            issuer: Some("e2e".to_string()),
            principal_id: principal_id.clone(),
            principal_type: "user".to_string(),
            subject: Some(principal_id),
        }))
    })
}
