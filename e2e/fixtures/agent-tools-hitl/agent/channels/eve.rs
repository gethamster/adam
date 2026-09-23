//! Fixture-only authentication for interactive authorization evals: identifies the caller from
//! the `x-eve-fixture-user` header (defaulting to `e2e-approval-responder`), matching eve's
//! `agent/channels/eve.ts`.
use std::collections::BTreeMap;

use adam_channel::http::ChannelRequest;
use adam::channels::auth::AuthFn;
use adam::channels::eve::channel::eve_channel;
use adam::channels::eve::types::EveChannelInput;
use adam_protocol::session::{AuthAttributeValue, SessionAuthContext};

fn header(request: &ChannelRequest, name: &str) -> Option<String> {
    request
        .headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
}

fn authenticate_fixture_user() -> AuthFn {
    AuthFn::new(|request| async move {
        let principal_id =
            header(&request, "x-eve-fixture-user").unwrap_or_else(|| "e2e-approval-responder".to_string());
        let mut attributes = BTreeMap::new();
        attributes.insert(
            "fixture".to_string(),
            AuthAttributeValue::One("authorized-response".to_string()),
        );
        Ok(Some(SessionAuthContext {
            attributes,
            authenticator: "e2e-fixture".to_string(),
            issuer: Some("e2e".to_string()),
            principal_id: principal_id.clone(),
            principal_type: "user".to_string(),
            subject: Some(principal_id),
        }))
    })
}

pub fn __adam_default() -> adam::Export {
    eve_channel(EveChannelInput::new(vec![authenticate_fixture_user()])).into_export()
}
