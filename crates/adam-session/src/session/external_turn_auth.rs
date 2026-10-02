//! A steering delivery cannot borrow another actor's active external authority.
use crate::error::{SessionError, SessionResult};
use adam_protocol::SessionAuthContext;

fn external(auth: &SessionAuthContext) -> bool {
    auth.authenticator == "external-agent"
        || auth.attributes.contains_key("foundry_external_grant_id")
}

fn same_actor_and_scope(previous: &SessionAuthContext, incoming: &SessionAuthContext) -> bool {
    previous.authenticator == incoming.authenticator
        && previous.issuer == incoming.issuer
        && previous.principal_type == incoming.principal_type
        && previous.principal_id == incoming.principal_id
        && previous.subject == incoming.subject
        && [
            "foundry_actor_id",
            "foundry_organization_id",
            "browser_tenant_id",
            "browser_project_id",
        ]
        .iter()
        .all(|key| previous.attributes.get(*key) == incoming.attributes.get(*key))
}

pub(super) fn delivery_auth(
    previous: Option<&SessionAuthContext>,
    incoming: Option<SessionAuthContext>,
    between_turns: bool,
) -> SessionResult<Option<SessionAuthContext>> {
    if between_turns {
        return Ok(incoming);
    }
    let previous_external = previous.is_some_and(external);
    let incoming_external = incoming.as_ref().is_some_and(external);
    if previous_external || incoming_external {
        // Check before adapter delivery/model input. Foundry's conversation principal is
        // shared, so its actor attribute is part of identity as well as its project scope.
        if !matches!((previous, incoming.as_ref()), (Some(a), Some(b)) if same_actor_and_scope(a,b))
        {
            return Err(SessionError::message(
                "An active external turn cannot accept steering from another actor or project. Start a separate turn after it settles.",
            ));
        }
        if previous_external {
            return Ok(previous.cloned());
        }
    }
    // A same-actor human turn may be narrowed by an external grant, never widened back.
    Ok(incoming)
}
