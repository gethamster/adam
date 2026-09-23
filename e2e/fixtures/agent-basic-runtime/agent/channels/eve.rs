//! `agent/channels/eve.ts`: overrides the framework default `channels/eve` auth walk with three
//! authenticators used by this fixture's own evals:
//!
//! - `authenticate_a` / `authenticate_b` recognize two fixed bearer tokens and both resolve to
//!   the SAME `principal_id`/`subject` under different `issuer`s — eve's "create-once" session
//!   idempotency-by-principal setup (`runtime/session-create-idempotency`).
//! - `authenticate_eval_driver` is unconditional (never returns `None`), so it is the catch-all
//!   every other request in this fixture's evals falls through to; it also copies the
//!   `x-e2e-deny-boundary` request header into `attributes.denyBoundary`, read by
//!   `agent/hooks/admission.rs`.
use std::collections::BTreeMap;

use adam::Export;
use adam::channels::auth::AuthFn;
use adam::channels::eve::channel::eve_channel;
use adam::channels::eve::types::EveChannelInput;
use adam_protocol::session::{AuthAttributeValue, SessionAuthContext};

const PRINCIPAL_A: &str = "Bearer e2e-create-once-a";
const PRINCIPAL_B: &str = "Bearer e2e-create-once-b";

fn principal(issuer: &str) -> SessionAuthContext {
    SessionAuthContext {
        attributes: BTreeMap::new(),
        authenticator: "e2e-create-once".to_string(),
        issuer: Some(issuer.to_string()),
        principal_id: "shared-principal-id".to_string(),
        principal_type: "user".to_string(),
        subject: Some("shared-subject".to_string()),
    }
}

fn header(request: &adam_channel::http::ChannelRequest, name: &str) -> Option<String> {
    request
        .headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
}

fn authenticate_a() -> AuthFn {
    AuthFn::new(|request| async move {
        Ok(if header(&request, "authorization").as_deref() == Some(PRINCIPAL_A) {
            Some(principal("issuer-a"))
        } else {
            None
        })
    })
}

fn authenticate_b() -> AuthFn {
    AuthFn::new(|request| async move {
        Ok(if header(&request, "authorization").as_deref() == Some(PRINCIPAL_B) {
            Some(principal("issuer-b"))
        } else {
            None
        })
    })
}

fn authenticate_eval_driver() -> AuthFn {
    AuthFn::new(|request| async move {
        let mut context = principal("eval-driver");
        context.attributes.insert(
            "denyBoundary".to_string(),
            AuthAttributeValue::One(header(&request, "x-e2e-deny-boundary").unwrap_or_default()),
        );
        Ok(Some(context))
    })
}

pub fn __adam_default() -> Export {
    eve_channel(EveChannelInput::new(vec![
        authenticate_a(),
        authenticate_b(),
        authenticate_eval_driver(),
    ]))
    .into_export()
}
