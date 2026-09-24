//! Port of eve's `agent/channels/eve.ts`: the authored eve channel for the remote
//! principal-forwarding eval. Four deterministic principals, no injected env (the deployment is
//! deliberately open; fixture-only, do not pattern production channels off this):
//!
//! - The `remote-loopback` hop authenticates with a fixture authorization and runs as the
//!   `router-app` service principal, the trusted forwarder.
//! - Bob and the observer each have a fixture authorization, so the eval can continue Alice's
//!   child as two distinct callers. Bob has his own user grant; the observer deliberately has
//!   none.
//! - Every other caller (the local eval driver is anonymous) falls through to Alice's fixed user
//!   principal.

use std::collections::BTreeMap;

use adam_channel::forwarded_principal::trusted_forwarders;
use adam_channel::http::ChannelRequest;
use adam::channels::auth::AuthFn;
use adam::channels::eve::channel::eve_channel;
use adam::channels::eve::types::EveChannelInput;
use adam_protocol::session::SessionAuthContext;

const ROUTER_AUTHORIZATION: &str = "Bearer e2e-workspace-label-router";
const BOB_AUTHORIZATION: &str = "Bearer e2e-workspace-label-bob";
const OBSERVER_AUTHORIZATION: &str = "Bearer e2e-workspace-label-observer";

fn fixture_user_principal(principal_id: &str) -> SessionAuthContext {
    SessionAuthContext {
        attributes: BTreeMap::new(),
        authenticator: "e2e-fixture".to_string(),
        issuer: Some("e2e".to_string()),
        principal_id: principal_id.to_string(),
        principal_type: "user".to_string(),
        subject: Some(principal_id.to_string()),
    }
}

fn authorization(request: &ChannelRequest) -> Option<&str> {
    request
        .headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
}

fn authenticate_router() -> AuthFn {
    AuthFn::new(|request| async move {
        Ok((authorization(&request) == Some(ROUTER_AUTHORIZATION)).then(|| SessionAuthContext {
            attributes: BTreeMap::new(),
            authenticator: "e2e-bearer".to_string(),
            issuer: None,
            principal_id: "router-app".to_string(),
            principal_type: "service".to_string(),
            subject: None,
        }))
    })
}

fn authenticate_bob() -> AuthFn {
    AuthFn::new(|request| async move {
        Ok((authorization(&request) == Some(BOB_AUTHORIZATION))
            .then(|| fixture_user_principal("e2e-user-2")))
    })
}

fn authenticate_observer() -> AuthFn {
    AuthFn::new(|request| async move {
        Ok((authorization(&request) == Some(OBSERVER_AUTHORIZATION))
            .then(|| fixture_user_principal("e2e-observer")))
    })
}

fn authenticate_default_user() -> AuthFn {
    AuthFn::new(|_request| async move { Ok(Some(fixture_user_principal("e2e-user"))) })
}

pub fn __adam_default() -> adam::Export {
    eve_channel(
        EveChannelInput::new(vec![
            authenticate_router(),
            authenticate_bob(),
            authenticate_observer(),
            authenticate_default_user(),
        ])
        .trusted_forwarders(trusted_forwarders(|forwarder, _assertion| async move {
            Ok(forwarder.principal_id == "router-app")
        })),
    )
    .into_export()
}
