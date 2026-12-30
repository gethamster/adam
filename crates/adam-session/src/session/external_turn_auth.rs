//! A steering delivery cannot borrow another actor's active external authority.
use crate::error::{SessionError, SessionResult};
use adam_protocol::SessionAuthContext;

use super::turn_principal::Speakers;

fn external(auth: &SessionAuthContext) -> bool {
    auth.authenticator == "external-agent"
        || auth
            .attributes
            .keys()
            .any(|key| key.ends_with("_external_grant_id"))
}

/// Attributes that tell apart people and scopes sharing one principal. A conversation several
/// people write in names whoever speaks; its owner is sent without a speaker.
pub(super) fn scope_attribute(key: &str, speakers: Speakers) -> bool {
    matches!(key, "browser_tenant_id" | "browser_project_id")
        || (key.ends_with("_actor_id") && !key.ends_with("_initiating_actor_id"))
        || (key.ends_with("_speaker_id") && speakers == Speakers::Apart)
        || key.ends_with("_organization_id")
}

fn unambiguous_scope(auth: &SessionAuthContext) -> bool {
    ["_actor_id", "_organization_id"].iter().all(|suffix| {
        auth.attributes
            .keys()
            .filter(|key| key.ends_with(suffix) && !key.ends_with("_initiating_actor_id"))
            .count()
            <= 1
    })
}

fn same_actor_and_scope(
    previous: &SessionAuthContext,
    incoming: &SessionAuthContext,
    speakers: Speakers,
) -> bool {
    previous.authenticator == incoming.authenticator
        && previous.issuer == incoming.issuer
        && previous.principal_type == incoming.principal_type
        && previous.principal_id == incoming.principal_id
        && previous.subject == incoming.subject
        && unambiguous_scope(previous)
        && unambiguous_scope(incoming)
        && previous
            .attributes
            .iter()
            .filter(|(key, _)| scope_attribute(key, speakers))
            .eq(incoming
                .attributes
                .iter()
                .filter(|(key, _)| scope_attribute(key, speakers)))
}

pub(super) fn delivery_auth(
    previous: Option<&SessionAuthContext>,
    incoming: Option<SessionAuthContext>,
    between_turns: bool,
) -> SessionResult<Option<SessionAuthContext>> {
    delivery_auth_with(previous, incoming, between_turns, Speakers::Apart)
}

pub(super) fn delivery_auth_with(
    previous: Option<&SessionAuthContext>,
    incoming: Option<SessionAuthContext>,
    between_turns: bool,
    speakers: Speakers,
) -> SessionResult<Option<SessionAuthContext>> {
    if between_turns {
        return Ok(incoming);
    }
    let previous_external = previous.is_some_and(external);
    let incoming_external = incoming.as_ref().is_some_and(external);
    if previous_external || incoming_external {
        // Check before adapter delivery/model input. Studio's conversation principal is
        // shared, so its actor attribute is part of identity as well as its project scope.
        if !matches!((previous, incoming.as_ref()), (Some(a), Some(b)) if same_actor_and_scope(a, b, speakers))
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
    fn external_turns_keep_the_original_grant_for_each_namespace() {
        for namespace in ["studio", "previous"] {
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
        for namespace in ["studio", "previous"] {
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
                "previous"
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
    fn only_the_same_speaker_steers_an_external_turn() {
        for namespace in ["studio", "previous"] {
            let spoken = |grant: Option<&str>, speaker: Option<&str>| {
                let mut auth = identity(namespace, grant);
                if let Some(speaker) = speaker {
                    auth.attributes.insert(
                        format!("{namespace}_speaker_id"),
                        AuthAttributeValue::One(speaker.into()),
                    );
                }
                auth
            };
            let turn = spoken(Some("grant"), Some("bob"));
            assert_eq!(
                delivery_auth(Some(&turn), Some(spoken(None, Some("bob"))), false).unwrap(),
                Some(turn.clone())
            );
            for speaker in [None, Some("carol")] {
                assert!(delivery_auth(Some(&turn), Some(spoken(None, speaker)), false).is_err());
            }
            let owners = spoken(Some("grant"), None);
            assert!(delivery_auth(Some(&owners), Some(spoken(None, Some("bob"))), false).is_err());
        }
    }

    #[test]
    fn audit_initiator_does_not_add_an_actor_scope_or_replace_stored_authority() {
        let mut previous = identity("studio", Some("grant-one"));
        previous.attributes.insert(
            "studio_initiating_actor_id".into(),
            AuthAttributeValue::One("initiating-actor".into()),
        );
        let mut incoming = previous.clone();
        incoming.attributes.insert(
            "studio_initiating_actor_id".into(),
            AuthAttributeValue::One("different-initiator".into()),
        );
        assert_eq!(
            delivery_auth(Some(&previous), Some(incoming), false).unwrap(),
            Some(previous)
        );
    }

    #[test]
    fn identity_namespace_changes_require_a_turn_boundary() {
        let previous = identity("previous", Some("legacy-grant"));
        let incoming = identity("studio", None);
        assert!(delivery_auth(Some(&previous), Some(incoming.clone()), false).is_err());
        assert_eq!(
            delivery_auth(Some(&previous), Some(incoming.clone()), true).unwrap(),
            Some(incoming)
        );
    }
}
