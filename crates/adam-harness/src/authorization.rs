//! Authorization request/result API for tool execution (`harness/authorization.ts`).
//!
//! `resume` is journaled across the park so a custom PKCE strategy can carry its verifier from
//! `start_authorization` to `complete_authorization`; provider-owned flows omit it.

use adam_context::keys::{ACTIVITY_ROOT_TURN_ID_KEY, SESSION_ID_KEY};
use adam_context::{ContextReaderExt, current_context};
use adam_definitions::connection::{AuthorizationCallback, ConnectionPrincipal};
use adam_protocol::inbox::{session_command_hook_token, session_inbox_hook_token};
use adam_protocol::routes::create_eve_connection_callback_route_path;
use adam_protocol::{JsonObject, JsonValue};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

pub use adam_definitions::authorization::{AuthorizationChallenge, AuthorizationSignal};

use crate::error::{HarnessError, HarnessResult};
use crate::types::{SessionStateMap, remove_state_entry, state_entry, write_state_entry};

pub const AUTHORIZATION_BRAND: &str = "__eveAuthorization";
pub const AUTHORIZATION_PENDING_BRAND: &str = "__eveAuthorizationPending";

/// Opaque tool output the model sees while authorization is pending: connection names only.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorizationPendingModelOutput {
    #[serde(rename = "__eveAuthorizationPending")]
    pub pending: adam_protocol::True,
    pub connections: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume: Option<JsonValue>,
    pub callback: AuthorizationCallback,
    pub hook_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal: Option<ConnectionPrincipal>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NamedAuthorizationResult {
    pub name: String,
    #[serde(flatten)]
    pub result: AuthorizationResult,
}

/// Creates an authorization signal. Return this from a tool's execute to suspend the session.
pub fn request_authorization(challenges: Vec<AuthorizationChallenge>) -> AuthorizationSignal {
    AuthorizationSignal { challenges }
}

/// A model-safe copy of `signal` with runtime-only challenge state stripped.
pub fn redact_signal_resume(signal: &AuthorizationSignal) -> AuthorizationSignal {
    request_authorization(
        signal
            .challenges
            .iter()
            .map(|entry| AuthorizationChallenge {
                attempt_id: entry.attempt_id.clone(),
                candidate_id: entry.candidate_id.clone(),
                instance_id: None,
                name: entry.name.clone(),
                challenge: entry.challenge.clone(),
                hook_url: entry.hook_url.clone(),
                principal: None,
                resume: None,
            })
            .collect(),
    )
}

/// Serializes a signal with its brand so JSON consumers can recognize it.
pub fn authorization_signal_to_json(signal: &AuthorizationSignal) -> JsonValue {
    let mut object = JsonObject::new();
    object.insert(AUTHORIZATION_BRAND.into(), JsonValue::Bool(true));
    object.insert(
        "challenges".into(),
        serde_json::to_value(&signal.challenges).expect("serializes"),
    );
    JsonValue::Object(object)
}

/// Reads a branded signal back from JSON (`isAuthorizationSignal` + payload).
pub fn parse_authorization_signal(value: &JsonValue) -> Option<AuthorizationSignal> {
    let object = value.as_object()?;
    if object.get(AUTHORIZATION_BRAND) != Some(&JsonValue::Bool(true)) {
        return None;
    }
    let challenges = serde_json::from_value(object.get("challenges")?.clone()).ok()?;
    Some(AuthorizationSignal { challenges })
}

pub fn is_authorization_signal(value: &JsonValue) -> bool {
    value
        .as_object()
        .is_some_and(|object| object.get(AUTHORIZATION_BRAND) == Some(&JsonValue::Bool(true)))
}

pub fn is_authorization_pending_model_output(value: &JsonValue) -> bool {
    value.as_object().is_some_and(|object| {
        object.get(AUTHORIZATION_PENDING_BRAND) == Some(&JsonValue::Bool(true))
    })
}

/// Reads the connection names from a pending model output.
pub fn read_pending_connections(value: &JsonValue) -> Vec<String> {
    value
        .as_object()
        .and_then(|object| object.get("connections"))
        .and_then(JsonValue::as_array)
        .map(|entries| {
            entries
                .iter()
                .filter_map(JsonValue::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

/// JSON-safe pending authorization output for model-facing tool results and wire surfaces.
pub fn authorization_pending_as_json_object(connections: &[String]) -> JsonValue {
    serde_json::to_value(AuthorizationPendingModelOutput {
        pending: adam_protocol::True,
        connections: connections.to_vec(),
    })
    .expect("serializes")
}

/// Projects a full signal to the opaque shape recorded in model-facing tool results.
pub fn model_facing_authorization_output(signal: &AuthorizationSignal) -> JsonValue {
    let connections: Vec<String> = signal
        .challenges
        .iter()
        .map(|entry| entry.name.clone())
        .collect();
    authorization_pending_as_json_object(&connections)
}

/// Human-readable tool output for [`model_facing_authorization_output`].
pub fn authorization_pending_model_text(connections: &[String]) -> String {
    match connections.len() {
        0 => "Authorization required. Waiting for the user to sign in.".into(),
        1 => format!(
            "Authorization required for {}. Waiting for the user to sign in.",
            connections[0]
        ),
        _ => format!(
            "Authorization required for {}. Waiting for the user to sign in.",
            connections.join(", ")
        ),
    }
}

pub fn is_pending_authorization_tool_output(value: &JsonValue) -> bool {
    is_authorization_pending_model_output(value) || is_authorization_signal(value)
}

/// Physical hook token embedded in a session's authorization callback URLs.
pub fn auth_hook_token(session_id: &str) -> String {
    session_inbox_hook_token(&session_command_hook_token(session_id))
}

// ---------------------------------------------------------------------------------------------
// Context keys
// ---------------------------------------------------------------------------------------------

adam_context::context_key!(
    /// Callback results available to the active step.
    pub static PENDING_AUTHORIZATION_RESULT_KEY: Vec<NamedAuthorizationResult> = "eve.pendingAuthorizationResult"
);
adam_context::context_key!(
    /// Deployment base URL for building callback URLs; set by the turn step from workflow metadata.
    pub static CALLBACK_BASE_URL_KEY: String = "eve.callbackBaseUrl"
);
adam_context::context_key!(
    /// Hook token of a runtime that owns its callback instead of using the session hook.
    pub static AUTHORIZATION_HOOK_KEY: String = "eve.authorizationHook"
);

/// Reads the authorization callback on resume; `None` when not resuming from a request. With
/// no `name`, returns the first result.
pub fn get_authorization_result(name: Option<&str>) -> Option<AuthorizationResult> {
    let ctx = current_context()?;
    let guard = ctx.lock();
    let results = guard.get(&PENDING_AUTHORIZATION_RESULT_KEY)?;
    match name {
        None => results.first().map(|entry| entry.result.clone()),
        Some(name) => results
            .iter()
            .find(|entry| entry.name == name)
            .map(|entry| entry.result.clone()),
    }
}

/// Every callback result available to the active step.
pub fn get_authorization_results() -> Vec<NamedAuthorizationResult> {
    current_context()
        .and_then(|ctx| ctx.lock().get(&PENDING_AUTHORIZATION_RESULT_KEY).cloned())
        .unwrap_or_default()
}

/// Removes and returns one authorization callback result (one-shot inputs to
/// `complete_authorization`).
pub fn consume_authorization_result(
    name: &str,
    instance_id: Option<&str>,
) -> HarnessResult<Option<AuthorizationResult>> {
    let Some(ctx) = current_context() else {
        return Ok(None);
    };
    let mut guard = ctx.lock();
    let Some(results) = guard.get(&PENDING_AUTHORIZATION_RESULT_KEY).cloned() else {
        return Ok(None);
    };
    if results.is_empty() {
        return Ok(None);
    }
    let index = results
        .iter()
        .position(|entry| entry.name == name && entry.result.instance_id.as_deref() == instance_id);
    if index.is_none()
        && instance_id.is_some()
        && results
            .iter()
            .any(|entry| entry.name == name && entry.result.instance_id.is_some())
    {
        return Err(HarnessError::message(format!(
            "Authorization for \"{name}\" cannot complete because its resolved connection changed while sign-in was pending. Start sign-in again."
        )));
    }
    let Some(index) = index else {
        return Ok(None);
    };
    let mut remaining = results;
    let result = remaining.remove(index);
    guard.delete(&PENDING_AUTHORIZATION_RESULT_KEY);
    if !remaining.is_empty() {
        guard.set(&PENDING_AUTHORIZATION_RESULT_KEY, remaining);
    }
    Ok(Some(result.result))
}

/// Builds a callback URL for external systems; `None` when no callback address is available.
pub fn get_hook_url(name: &str, attempt_id: &str) -> Option<String> {
    let ctx = current_context()?;
    let guard = ctx.lock();
    let session_id = guard.get(&SESSION_ID_KEY).cloned();
    let base_url = guard.get(&CALLBACK_BASE_URL_KEY).cloned()?;
    let token = guard
        .get(&AUTHORIZATION_HOOK_KEY)
        .cloned()
        .or_else(|| session_id.as_deref().map(auth_hook_token))?;
    Some(create_workflow_callback_url(
        &base_url,
        &create_eve_connection_callback_route_path(name, attempt_id, &token),
    ))
}

/// Builds a framework-owned callback URL from a resolved callback base URL. `callback_path` is
/// appended to the full base (the base may carry a public route prefix path).
pub fn create_workflow_callback_url(base_url: &str, callback_path: &str) -> String {
    let callback = url::Url::parse("http://eve.local")
        .and_then(|base| base.join(callback_path))
        .ok();
    let Ok(mut url) = url::Url::parse(base_url) else {
        return format!("{}{}", base_url.trim_end_matches('/'), callback_path);
    };
    let (path, query) = match &callback {
        Some(callback) => (
            callback.path().to_string(),
            callback.query().map(str::to_string),
        ),
        None => (callback_path.to_string(), None),
    };
    let joined = adam_protocol::routes::join_eve_route_path(url.path(), &path);
    url.set_path(&joined);
    url.set_query(query.as_deref());
    url.to_string()
}

/// Mints the identity and callback URL for one interactive authorization attempt.
pub fn create_authorization_attempt(name: &str) -> Option<(String, String)> {
    let attempt_id = adam_protocol::ulid::create_ulid();
    let hook_url = get_hook_url(name, &attempt_id)?;
    Some((attempt_id, hook_url))
}

// ---------------------------------------------------------------------------------------------
// Session state persistence (internal)
// ---------------------------------------------------------------------------------------------

pub const PENDING_AUTHORIZATION_KEY: &str = "eve.runtime.pendingAuthorization";

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingAuthorizationState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_root_turn_ids: Option<IndexMap<String, String>>,
    pub challenges: Vec<AuthorizationChallenge>,
}

pub fn set_pending_authorization(
    session_state: Option<&SessionStateMap>,
    challenges: &[AuthorizationChallenge],
) -> SessionStateMap {
    let active = resolve_active_authorization_challenges(challenges);
    let pending = get_pending_authorization(session_state);
    let previous = pending
        .as_ref()
        .map(|pending| pending.challenges.clone())
        .unwrap_or_default();
    let superseded = get_superseded_authorization_challenges(session_state, &active);
    let root_turn_id =
        current_context().and_then(|ctx| ctx.lock().get(&ACTIVITY_ROOT_TURN_ID_KEY).cloned());
    let mut activity_root_turn_ids = pending
        .as_ref()
        .and_then(|pending| pending.activity_root_turn_ids.clone())
        .unwrap_or_default();
    for challenge in &superseded {
        activity_root_turn_ids.shift_remove(&authorization_attempt_key(challenge));
    }
    if let Some(root_turn_id) = root_turn_id {
        for challenge in &active {
            activity_root_turn_ids
                .insert(authorization_attempt_key(challenge), root_turn_id.clone());
        }
    }
    let challenges: Vec<AuthorizationChallenge> = previous
        .into_iter()
        .filter(|challenge| !superseded.contains(challenge))
        .chain(active)
        .collect();
    let value = PendingAuthorizationState {
        activity_root_turn_ids: (!activity_root_turn_ids.is_empty())
            .then_some(activity_root_turn_ids),
        challenges,
    };
    write_state_entry(
        session_state,
        PENDING_AUTHORIZATION_KEY,
        serde_json::to_value(value).expect("serializes"),
    )
}

/// Keeps the last challenge for each authorization name and principal scope.
pub fn resolve_active_authorization_challenges(
    challenges: &[AuthorizationChallenge],
) -> Vec<AuthorizationChallenge> {
    challenges
        .iter()
        .enumerate()
        .filter(|(index, candidate)| {
            !challenges[index + 1..].iter().any(|replacement| {
                candidate.name == replacement.name
                    && same_principal(candidate.principal.as_ref(), replacement.principal.as_ref())
            })
        })
        .map(|(_, challenge)| challenge.clone())
        .collect()
}

/// Existing same-scope attempts replaced by newer attempts for the same principal.
pub fn get_superseded_authorization_challenges(
    session_state: Option<&SessionStateMap>,
    replacements: &[AuthorizationChallenge],
) -> Vec<AuthorizationChallenge> {
    get_pending_authorization(session_state)
        .map(|pending| pending.challenges)
        .unwrap_or_default()
        .into_iter()
        .filter(|candidate| {
            replacements.iter().any(|replacement| {
                candidate.name == replacement.name
                    && same_principal(candidate.principal.as_ref(), replacement.principal.as_ref())
            })
        })
        .collect()
}

fn same_principal(left: Option<&ConnectionPrincipal>, right: Option<&ConnectionPrincipal>) -> bool {
    match (left, right) {
        (None, None) => true,
        (None, Some(_)) | (Some(_), None) => false,
        (Some(ConnectionPrincipal::App), Some(ConnectionPrincipal::App)) => true,
        (Some(ConnectionPrincipal::App), _) | (_, Some(ConnectionPrincipal::App)) => false,
        (
            Some(ConnectionPrincipal::User {
                id: left_id,
                issuer: left_issuer,
                ..
            }),
            Some(ConnectionPrincipal::User {
                id: right_id,
                issuer: right_issuer,
                ..
            }),
        ) => left_id == right_id && left_issuer == right_issuer,
    }
}

pub fn clear_pending_authorization(
    session_state: Option<&SessionStateMap>,
    attempt_ids: Option<&[String]>,
) -> Option<SessionStateMap> {
    let state = session_state?;
    if !state.contains_key(PENDING_AUTHORIZATION_KEY) {
        return Some(state.clone());
    }
    if let Some(attempt_ids) = attempt_ids {
        if attempt_ids.is_empty() {
            return Some(state.clone());
        }
        if let Some(pending) = get_pending_authorization(session_state) {
            let challenges: Vec<AuthorizationChallenge> = pending
                .challenges
                .iter()
                .filter(|challenge| !attempt_ids.contains(&authorization_attempt_key(challenge)))
                .cloned()
                .collect();
            if !challenges.is_empty() {
                return Some(write_state_entry(
                    session_state,
                    PENDING_AUTHORIZATION_KEY,
                    serde_json::to_value(pending_authorization_value(&pending, challenges))
                        .expect("serializes"),
                ));
            }
        }
    }
    remove_state_entry(session_state, PENDING_AUTHORIZATION_KEY)
}

fn pending_authorization_value(
    pending: &PendingAuthorizationState,
    challenges: Vec<AuthorizationChallenge>,
) -> PendingAuthorizationState {
    let mut activity_root_turn_ids = IndexMap::new();
    for challenge in &challenges {
        let key = authorization_attempt_key(challenge);
        if let Some(root_turn_id) = pending
            .activity_root_turn_ids
            .as_ref()
            .and_then(|ids| ids.get(&key))
        {
            activity_root_turn_ids.insert(key, root_turn_id.clone());
        }
    }
    PendingAuthorizationState {
        activity_root_turn_ids: (!activity_root_turn_ids.is_empty())
            .then_some(activity_root_turn_ids),
        challenges,
    }
}

pub fn authorization_attempt_key(challenge: &AuthorizationChallenge) -> String {
    challenge
        .attempt_id
        .clone()
        .or_else(|| challenge.candidate_id.clone())
        .unwrap_or_else(|| challenge.name.clone())
}

pub fn get_pending_authorization(
    session_state: Option<&SessionStateMap>,
) -> Option<PendingAuthorizationState> {
    let value = state_entry(session_state, PENDING_AUTHORIZATION_KEY)?;
    if !value.is_object() {
        return None;
    }
    serde_json::from_value(value.clone()).ok()
}

pub fn has_pending_authorization(session_state: Option<&SessionStateMap>) -> bool {
    get_pending_authorization(session_state).is_some()
}
