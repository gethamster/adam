//! A steering delivery cannot borrow another actor's active external authority.
use crate::error::{SessionError, SessionResult};
use adam_protocol::SessionAuthContext;

fn external(auth: &SessionAuthContext) -> bool {
    auth.authenticator == "external-agent"
        || auth.attributes.contains_key("studio_external_grant_id")
        || auth.attributes.contains_key("foundry_external_grant_id")
}

// Read aliases as one scope only when both names agree. Never let a canonical
// attribute hide a different legacy actor or organization in a stored context.
fn same_attribute(previous: &SessionAuthContext, incoming: &SessionAuthContext, key: &str) -> bool {
    let legacy = key.replacen("studio_", "foundry_", 1);
    let read = |auth: &SessionAuthContext| {
        let canonical = auth.attributes.get(key);
        let old = auth.attributes.get(&legacy);
        if canonical.is_some() && old.is_some() && canonical != old {
            return Err(());
        }
        Ok(canonical.or(old).cloned())
    };
    matches!((read(previous), read(incoming)), (Ok(a), Ok(b)) if a == b)
}

fn same_actor_and_scope(previous: &SessionAuthContext, incoming: &SessionAuthContext) -> bool {
    previous.authenticator == incoming.authenticator
        && previous.issuer == incoming.issuer
        && previous.principal_type == incoming.principal_type
        && previous.principal_id == incoming.principal_id
        && previous.subject == incoming.subject
        && [
            "studio_actor_id",
            "studio_organization_id",
            "browser_tenant_id",
            "browser_project_id",
        ]
        .iter()
        .all(|key| same_attribute(previous, incoming, key))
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
        // Check before adapter delivery/model input. Studio's conversation principal is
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

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::AuthAttributeValue;

    fn identity(namespace: &str, grant: Option<&str>) -> SessionAuthContext {
        let mut attributes = [
            (format!("{namespace}_actor_id"), "actor"),
            (format!("{namespace}_organization_id"), "org"),
            ("browser_tenant_id".into(), "tenant"),
            ("browser_project_id".into(), "project"),
        ]
        .into_iter()
        .map(|(key, value)| (key, AuthAttributeValue::One(value.into())))
        .collect::<std::collections::BTreeMap<_, _>>();
        if let Some(grant) = grant {
            attributes.insert(
                format!("{namespace}_external_grant_id"),
                AuthAttributeValue::One(grant.into()),
            );
        }
        SessionAuthContext {
            attributes,
            authenticator: format!("{namespace}-service"),
            issuer: Some(namespace.into()),
            principal_id: format!("{namespace}:org:conversation"),
            principal_type: "service".into(),
            subject: Some(format!("{namespace}:org:conversation")),
        }
    }

    #[test]
    fn canonical_and_legacy_external_turns_keep_the_original_grant() {
        for namespace in ["studio", "foundry"] {
            let previous = identity(namespace, Some("grant-one"));
            for incoming in [
                identity(namespace, None),
                identity(namespace, Some("grant-two")),
            ] {
                assert_eq!(
                    delivery_auth(Some(&previous), Some(incoming), false).unwrap(),
                    Some(previous.clone())
                );
            }
        }
    }

    #[test]
    fn actor_organization_project_and_ambiguous_aliases_cannot_borrow_authority() {
        for namespace in ["studio", "foundry"] {
            let previous = identity(namespace, Some("grant"));
            for key in [
                format!("{namespace}_actor_id"),
                format!("{namespace}_organization_id"),
                "browser_project_id".into(),
            ] {
                let mut incoming = identity(namespace, None);
                incoming
                    .attributes
                    .insert(key, AuthAttributeValue::One("other".into()));
                assert!(delivery_auth(Some(&previous), Some(incoming), false).is_err());
            }
            let mut ambiguous = previous.clone();
            let other_namespace = if namespace == "studio" {
                "foundry"
            } else {
                "studio"
            };
            ambiguous.attributes.insert(
                format!("{other_namespace}_actor_id"),
                AuthAttributeValue::One("other".into()),
            );
            assert!(delivery_auth(Some(&ambiguous), Some(ambiguous.clone()), false).is_err());
        }
    }

    #[test]
    fn identity_namespace_changes_require_a_turn_boundary() {
        let previous = identity("foundry", Some("legacy-grant"));
        let incoming = identity("studio", None);
        assert!(delivery_auth(Some(&previous), Some(incoming.clone()), false).is_err());
        assert_eq!(
            delivery_auth(Some(&previous), Some(incoming.clone()), true).unwrap(),
            Some(incoming)
        );
    }
}
