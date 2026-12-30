//! Identity checks for deliveries joining an existing conversational turn.

use adam_protocol::{DeliverHookPayload, JsonObject, SessionAuthContext};

use crate::error::SessionResult;

/// Whether people who write in one conversation under one principal share its turns.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Speakers {
    /// Each speaker's messages wait for turns of their own.
    #[default]
    Apart,
    /// The order earlier builds wrote into history: any speaker's message joined the turn that ran.
    /// Only recorded choices are read this way; see [`super::speaker_order`].
    Together,
}

/// Whether two authenticated identities can share a turn while refreshing their claims.
pub fn same_turn_principal(
    owner: Option<&SessionAuthContext>,
    incoming: Option<&SessionAuthContext>,
) -> bool {
    same_turn_principal_with(owner, incoming, Speakers::Apart)
}

fn same_turn_principal_with(
    owner: Option<&SessionAuthContext>,
    incoming: Option<&SessionAuthContext>,
    speakers: Speakers,
) -> bool {
    match (owner, incoming) {
        (None, None) => true,
        (Some(owner), Some(incoming)) => {
            owner.authenticator == incoming.authenticator
                && owner.issuer == incoming.issuer
                && owner.principal_type == incoming.principal_type
                && owner.principal_id == incoming.principal_id
                && actor_scope(owner, speakers) == actor_scope(incoming, speakers)
        }
        _ => false,
    }
}

fn actor_scope(
    auth: &SessionAuthContext,
    speakers: Speakers,
) -> Vec<(&str, &adam_protocol::AuthAttributeValue)> {
    auth.attributes
        .iter()
        .filter(|(key, _)| super::external_turn_auth::scope_attribute(key, speakers))
        .map(|(key, value)| (key.as_str(), value))
        .collect()
}

/// Missing delivery auth inherits the owner; explicit anonymous auth does not borrow it.
pub fn delivery_matches_turn_principal(
    owner: Option<&SessionAuthContext>,
    delivery: &DeliverHookPayload,
) -> bool {
    delivery_matches_turn_principal_with(owner, delivery, Speakers::Apart)
}

pub(super) fn delivery_matches_turn_principal_with(
    owner: Option<&SessionAuthContext>,
    delivery: &DeliverHookPayload,
    speakers: Speakers,
) -> bool {
    delivery
        .auth
        .as_ref()
        .is_none_or(|incoming| same_turn_principal_with(owner, incoming.as_ref(), speakers))
}

/// Whether two identities are one principal for whom different people speak.
pub(super) fn differs_only_by_speaker(
    owner: Option<&SessionAuthContext>,
    incoming: Option<&SessionAuthContext>,
) -> bool {
    same_turn_principal_with(owner, incoming, Speakers::Together)
        && !same_turn_principal_with(owner, incoming, Speakers::Apart)
}

/// Whether a delivery comes from another person who speaks for the turn's principal.
pub(super) fn is_another_speakers(
    owner: Option<&SessionAuthContext>,
    delivery: &DeliverHookPayload,
) -> bool {
    delivery
        .auth
        .as_ref()
        .is_some_and(|incoming| differs_only_by_speaker(owner, incoming.as_ref()))
}

/// Whether another speaker's own words, and not only an answer, are in `delivery`. A turn takes
/// them only when an earlier build chose so.
pub(super) fn has_another_speakers_text(
    owner: Option<&SessionAuthContext>,
    delivery: &DeliverHookPayload,
) -> bool {
    is_another_speakers(owner, delivery)
        && delivery.payloads.iter().any(|payload| {
            payload.message.is_some()
                || payload.context.is_some()
                || payload.output_schema.is_some()
        })
}

/// Whose rights the conversation's current turn has.
pub(super) fn serialized_turn_principal(
    serialized_context: &JsonObject,
) -> SessionResult<Option<SessionAuthContext>> {
    Ok(serialized_context
        .get(adam_context::keys::AUTH_KEY.name())
        .cloned()
        .map(serde_json::from_value::<Option<SessionAuthContext>>)
        .transpose()?
        .flatten())
}

/// Checks a delivery against the durable owner before proxying text to a child.
pub fn delivery_matches_serialized_turn_principal(
    serialized_context: &JsonObject,
    delivery: &DeliverHookPayload,
) -> SessionResult<bool> {
    if delivery.auth.is_none() {
        return Ok(true);
    }
    Ok(delivery_matches_turn_principal(
        serialized_turn_principal(serialized_context)?.as_ref(),
        delivery,
    ))
}

/// Human input keeps its owner's identity while the harness is parked on its request.
pub fn holds_turn_principal(session: &adam_harness::types::HarnessSession) -> bool {
    !adam_harness::emission_state::is_harness_between_turns(session)
        || adam_harness::input_requests::has_pending_input_batch(session.state.as_ref())
        || adam_harness::authorization::get_pending_authorization(session.state.as_ref()).is_some()
        || !adam_harness::proxy_input_requests::get_proxy_input_requests(session.state.as_ref())
            .is_empty()
}

/// Refreshes the same owner's claims without replacing an existing external grant.
pub fn refreshed_turn_auth(
    owner: Option<&SessionAuthContext>,
    incoming: Option<SessionAuthContext>,
) -> SessionResult<Option<SessionAuthContext>> {
    super::external_turn_auth::delivery_auth(owner, incoming, false)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn auth(id: &str) -> SessionAuthContext {
        SessionAuthContext {
            attributes: Default::default(),
            authenticator: "test".into(),
            issuer: Some("issuer".into()),
            principal_id: id.into(),
            principal_type: "user".into(),
            subject: None,
        }
    }

    #[test]
    fn omitted_auth_inherits_but_explicit_anonymous_is_an_identity_change() {
        let owner = auth("alice");
        assert!(delivery_matches_turn_principal(
            Some(&owner),
            &Default::default()
        ));
        assert!(!delivery_matches_turn_principal(
            Some(&owner),
            &DeliverHookPayload {
                auth: Some(None),
                ..Default::default()
            },
        ));
        assert!(!same_turn_principal(None, Some(&owner)));
        assert!(same_turn_principal(None, None));
    }

    #[test]
    fn claims_refresh_without_changing_identity_or_actor_scope() {
        let owner = auth("alice");
        let mut refreshed = owner.clone();
        refreshed.subject = Some("refreshed subject".into());
        refreshed.attributes.insert(
            "scope".into(),
            adam_protocol::AuthAttributeValue::One("new".into()),
        );
        assert!(same_turn_principal(Some(&owner), Some(&refreshed)));
        refreshed.attributes.insert(
            "studio_actor_id".into(),
            adam_protocol::AuthAttributeValue::One("bob".into()),
        );
        assert!(!same_turn_principal(Some(&owner), Some(&refreshed)));
        assert!(!same_turn_principal(Some(&owner), Some(&auth("bob"))));
    }

    #[test]
    fn people_who_share_a_principal_are_told_apart_by_their_speaker() {
        let spoken = |speaker: &str| {
            let mut auth = auth("conversation");
            auth.attributes.insert(
                "studio_speaker_id".into(),
                adam_protocol::AuthAttributeValue::One(speaker.into()),
            );
            auth
        };
        // The person who owns the conversation is sent without a speaker.
        let owner = auth("conversation");
        assert!(same_turn_principal(Some(&owner), Some(&owner)));
        assert!(same_turn_principal(
            Some(&spoken("bob")),
            Some(&spoken("bob"))
        ));
        for (running, incoming) in [
            (&owner, &spoken("bob")),
            (&spoken("bob"), &owner),
            (&spoken("bob"), &spoken("carol")),
        ] {
            assert!(!same_turn_principal(Some(running), Some(incoming)));
        }
    }
}
