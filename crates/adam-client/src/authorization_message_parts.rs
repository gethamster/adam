//! Projects `authorization.required`/`authorization.completed` events onto message parts
//! (`client/authorization-message-parts.ts`).

use adam_protocol::message::{AuthorizationCompletedData, AuthorizationRequiredData};

use crate::message_reducer_types::{AuthorizationPartState, EveAuthorizationPart};

pub fn create_authorization_required_part(
    data: &AuthorizationRequiredData,
) -> EveAuthorizationPart {
    let display_name = data
        .authorization
        .as_ref()
        .and_then(|a| a.display_name.clone())
        .unwrap_or_else(|| format_authorization_display_name(&data.name));

    EveAuthorizationPart {
        attempt_id: data.attempt_id.clone(),
        sequence: data.sequence,
        authorization: data.authorization.clone().map(Into::into),
        description: normalize_authorization_description(
            &data.description,
            &data.name,
            &display_name,
        ),
        display_name,
        name: data.name.clone(),
        state: AuthorizationPartState::Required,
        step_index: data.step_index,
        turn_id: data.turn_id.clone(),
    }
}

pub fn create_authorization_completed_part(
    data: &AuthorizationCompletedData,
    existing: Option<&EveAuthorizationPart>,
) -> EveAuthorizationPart {
    let display_name = data
        .authorization
        .as_ref()
        .and_then(|a| a.display_name.clone())
        .or_else(|| existing.map(|e| e.display_name.clone()))
        .unwrap_or_else(|| format_authorization_display_name(&data.name));

    let authorization = match (
        existing.and_then(|e| e.authorization.clone()),
        data.authorization.clone(),
    ) {
        (None, None) => None,
        (existing_auth, incoming) => Some(merge_challenge(existing_auth, incoming.map(Into::into))),
    };

    let description = existing.map(|e| e.description.clone()).unwrap_or_else(|| {
        build_completed_authorization_description(
            &display_name,
            data.outcome,
            data.reason.as_deref(),
        )
    });

    EveAuthorizationPart {
        attempt_id: data.attempt_id.clone(),
        sequence: data.sequence,
        authorization,
        description,
        display_name,
        name: data.name.clone(),
        state: AuthorizationPartState::Completed {
            outcome: data.outcome,
            reason: data.reason.clone(),
        },
        step_index: existing.map(|e| e.step_index).unwrap_or(data.step_index),
        turn_id: existing
            .map(|e| e.turn_id.clone())
            .unwrap_or_else(|| data.turn_id.clone()),
    }
}

fn merge_challenge(
    existing: Option<crate::message_reducer_types::EveAuthorizationChallenge>,
    incoming: Option<crate::message_reducer_types::EveAuthorizationChallenge>,
) -> crate::message_reducer_types::EveAuthorizationChallenge {
    let existing = existing.unwrap_or_default();
    let incoming = incoming.unwrap_or_default();
    crate::message_reducer_types::EveAuthorizationChallenge {
        display_name: incoming.display_name.or(existing.display_name),
        expires_at: incoming.expires_at.or(existing.expires_at),
        instructions: incoming.instructions.or(existing.instructions),
        url: incoming.url.or(existing.url),
        user_code: incoming.user_code.or(existing.user_code),
    }
}

fn build_completed_authorization_description(
    display_name: &str,
    outcome: adam_protocol::message::AuthorizationOutcome,
    reason: Option<&str>,
) -> String {
    if outcome == adam_protocol::message::AuthorizationOutcome::Authorized {
        return format!("{display_name} connected.");
    }
    let tail = reason.map(|r| format!(" ({r})")).unwrap_or_default();
    format!(
        "{display_name} authorization {}{tail}.",
        outcome_str(outcome)
    )
}

fn outcome_str(outcome: adam_protocol::message::AuthorizationOutcome) -> &'static str {
    use adam_protocol::message::AuthorizationOutcome::*;
    match outcome {
        Authorized => "authorized",
        Declined => "declined",
        Failed => "failed",
        TimedOut => "timed-out",
    }
}

fn normalize_authorization_description(
    description: &str,
    name: &str,
    display_name: &str,
) -> String {
    if description == format!("Authorization required for {name}") {
        format!("Authorization required for {display_name}")
    } else {
        description.to_string()
    }
}

fn format_authorization_display_name(name: &str) -> String {
    let mut chars = name.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
        None => name.to_string(),
    }
}
