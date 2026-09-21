//! `agent/hooks/admission.ts`: a wildcard hook that denies admission to a `turn.started` or
//! `step.started` boundary when the current request's `x-e2e-deny-boundary` header (copied into
//! `attributes.denyBoundary` by `agent/channels/eve.rs`) names that exact boundary. Exercised by
//! `runtime/boundary-hook-failure`.
use adam::HookContext;
use adam_protocol::message::StreamEvent;
use adam_protocol::session::AuthAttributeValue;

adam::hook! {
    "*": admission
}

async fn admission(event: StreamEvent, ctx: HookContext) -> Result<(), anyhow::Error> {
    let event_type = event.event_type();
    if event_type != "turn.started" && event_type != "step.started" {
        return Ok(());
    }
    let deny_boundary = ctx
        .session
        .session()
        .auth
        .current
        .as_ref()
        .and_then(|auth| auth.attributes.get("denyBoundary"))
        .and_then(|value| match value {
            AuthAttributeValue::One(value) => Some(value.as_str()),
            AuthAttributeValue::Many(_) => None,
        });
    if deny_boundary == Some(event_type) {
        anyhow::bail!("Fixture admission denied.");
    }
    Ok(())
}
