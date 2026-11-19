//! Authorization request/result API for tool execution (`harness/authorization.ts`).
//!
//! `resume` is journaled across the park so a custom PKCE strategy can carry its verifier from
//! `start_authorization` to `complete_authorization`; provider-owned flows omit it.

use adam_context::keys::{ACTIVITY_ROOT_TURN_ID_KEY, AUTH_KEY, SESSION_ID_KEY};
use adam_context::{ContextContainer, ContextReaderExt, current_context};
use adam_definitions::connection::{AuthorizationCallback, ConnectionPrincipal};
use adam_protocol::inbox::{session_command_hook_token, session_inbox_hook_token};
use adam_protocol::routes::create_eve_connection_callback_route_path;
use adam_protocol::{JsonObject, JsonValue, SessionAuthContext};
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

mod completion;
#[doc(hidden)]
pub use completion::{
    AuthorizationCompletionReporter, BeforeAuthorizationCompletion, CancelledSignInPublication,
    CompletionReport, CompletionReportOwner, NativeAuthorizationScope,
    SignInPublicationObservation, before_authorization_completion, cancelled_signin_publications,
    captured_signin_fingerprint, check_completion_report, check_unhandled_completion_report,
    completion_report_owner, current_completion_report, fold_completion_reports,
    fold_logged_signin_publications, install_before_authorization_completion,
    install_completion_reporter, install_native_authorization_scope,
    report_authorization_completion, require_captured_signin_calls,
};
pub(crate) use completion::{
    completion_failure_settled, current_native_authorization_scope, is_matched_completion,
    report_completion_to, required_signin_calls, restore_completion_report,
};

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
                principal_identity: None,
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

/// Serializes a signal for display. JSON brands do not establish runtime authorization.
pub fn authorization_signal_to_json(signal: &AuthorizationSignal) -> JsonValue {
    let mut object = JsonObject::new();
    object.insert(AUTHORIZATION_BRAND.into(), JsonValue::Bool(true));
    object.insert(
        "challenges".into(),
        serde_json::to_value(&signal.challenges).expect("serializes"),
    );
    JsonValue::Object(object)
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

adam_context::context_key!(
    transient
    static AUTHORIZATION_REQUESTERS_KEY: IndexMap<String, Option<SessionAuthContext>> = "eve.authorizationRequesters"
);

/// Captures the executor's requester before its typed interrupt leaves a per-call fork.
pub(crate) fn capture_authorization_requesters(
    ctx: &mut ContextContainer,
    challenges: &[AuthorizationChallenge],
) {
    let requester = ctx.get(&AUTH_KEY).cloned().flatten();
    let mut requesters = ctx
        .get(&AUTHORIZATION_REQUESTERS_KEY)
        .cloned()
        .unwrap_or_default();
    for challenge in challenges
        .iter()
        .filter(|challenge| challenge.candidate_id.is_none())
    {
        requesters
            .entry(authorization_attempt_key(challenge))
            .or_insert_with(|| requester.clone());
    }
    ctx.set_virtual_context(&AUTHORIZATION_REQUESTERS_KEY, requesters);
}

pub(crate) fn authorization_requesters(
    ctx: &ContextContainer,
    challenges: &[AuthorizationChallenge],
) -> IndexMap<String, Option<SessionAuthContext>> {
    challenges
        .iter()
        .filter_map(|challenge| {
            let key = authorization_attempt_key(challenge);
            ctx.get(&AUTHORIZATION_REQUESTERS_KEY)?
                .get(&key)
                .map(|requester| (key, requester.clone()))
        })
        .collect()
}

pub(crate) fn retain_authorization_requesters(
    ctx: &mut ContextContainer,
    requesters: IndexMap<String, Option<SessionAuthContext>>,
) {
    let mut retained = ctx
        .get(&AUTHORIZATION_REQUESTERS_KEY)
        .cloned()
        .unwrap_or_default();
    retained.extend(requesters);
    ctx.set_virtual_context(&AUTHORIZATION_REQUESTERS_KEY, retained);
}

pub const PENDING_AUTHORIZATION_KEY: &str = "eve.runtime.pendingAuthorization";

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingAuthorizationState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_root_turn_ids: Option<IndexMap<String, String>>,
    /// Private execution requester by exact attempt, independent of sign-in recipient/candidate.
    /// A present null is anonymous; a missing entry has no verified snapshot.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub requesters: IndexMap<String, Option<SessionAuthContext>>,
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
    let mut requesters = pending
        .as_ref()
        .map(|pending| pending.requesters.clone())
        .unwrap_or_default();
    for challenge in &superseded {
        requesters.shift_remove(&authorization_attempt_key(challenge));
    }
    if let Some(ctx) = current_context() {
        let mut ctx = ctx.lock();
        capture_authorization_requesters(&mut ctx, &active);
        requesters.extend(authorization_requesters(&ctx, &active));
    }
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
        requesters,
        activity_root_turn_ids: (!activity_root_turn_ids.is_empty())
            .then_some(activity_root_turn_ids),
        challenges,
    };
    let state = write_state_entry(
        session_state,
        PENDING_AUTHORIZATION_KEY,
        serde_json::to_value(value).expect("serializes"),
    );
    crate::clear_context::prune_authorization_coordinates(Some(state))
        .expect("state remains present")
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
                    && candidate.principal_identity == replacement.principal_identity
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
                    && candidate.principal_identity == replacement.principal_identity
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
                return crate::clear_context::prune_authorization_coordinates(Some(
                    write_state_entry(
                        session_state,
                        PENDING_AUTHORIZATION_KEY,
                        serde_json::to_value(pending_authorization_value(&pending, challenges))
                            .expect("serializes"),
                    ),
                ));
            }
        }
    }
    crate::clear_context::prune_authorization_coordinates(remove_state_entry(
        session_state,
        PENDING_AUTHORIZATION_KEY,
    ))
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
    let requesters = challenges
        .iter()
        .filter_map(|challenge| {
            let key = authorization_attempt_key(challenge);
            pending
                .requesters
                .get(&key)
                .map(|requester| (key, requester.clone()))
        })
        .collect();
    PendingAuthorizationState {
        requesters,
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    use adam_context::{ContextContainer, share, with_context};
    use adam_protocol::ConnectionAuthorizationChallenge;

    fn challenge_url(id: &str) -> ConnectionAuthorizationChallenge {
        ConnectionAuthorizationChallenge {
            url: Some(format!("https://idp.example/{id}")),
            ..Default::default()
        }
    }

    fn candidate_challenge(name: &str, candidate_id: &str) -> AuthorizationChallenge {
        AuthorizationChallenge {
            principal_identity: None,
            attempt_id: None,
            candidate_id: Some(candidate_id.into()),
            instance_id: None,
            name: name.into(),
            challenge: challenge_url(candidate_id),
            hook_url: format!("https://eve.example/{candidate_id}"),
            principal: None,
            resume: None,
        }
    }

    fn attempt_challenge(
        name: &str,
        attempt_id: &str,
        principal: ConnectionPrincipal,
    ) -> AuthorizationChallenge {
        AuthorizationChallenge {
            principal_identity: None,
            attempt_id: Some(attempt_id.into()),
            candidate_id: None,
            instance_id: None,
            name: name.into(),
            challenge: challenge_url(attempt_id),
            hook_url: format!("https://agent.example/{attempt_id}"),
            principal: Some(principal),
            resume: None,
        }
    }

    fn app_challenge(name: &str, attempt_id: &str) -> AuthorizationChallenge {
        attempt_challenge(name, attempt_id, ConnectionPrincipal::App)
    }

    fn user(id: &str) -> ConnectionPrincipal {
        ConnectionPrincipal::User {
            id: id.into(),
            issuer: Some("idp".into()),
            attributes: None,
        }
    }

    fn pending_challenges(state: Option<&SessionStateMap>) -> Vec<AuthorizationChallenge> {
        get_pending_authorization(state)
            .map(|pending| pending.challenges)
            .unwrap_or_default()
    }

    fn named_result(
        name: &str,
        attempt_id: Option<&str>,
        instance_id: Option<&str>,
        code: &str,
        hook_url: &str,
    ) -> NamedAuthorizationResult {
        NamedAuthorizationResult {
            name: name.into(),
            result: AuthorizationResult {
                attempt_id: attempt_id.map(str::to_string),
                instance_id: instance_id.map(str::to_string),
                resume: None,
                callback: AuthorizationCallback {
                    params: BTreeMap::from([("code".to_string(), code.to_string())]),
                    method: "GET".into(),
                    body: None,
                },
                hook_url: hook_url.into(),
                principal: Some(ConnectionPrincipal::App),
            },
        }
    }

    fn callback_code(result: &AuthorizationResult) -> Option<&String> {
        result.callback.params.get("code")
    }

    // --- authorization callback URLs ---

    #[test]
    fn builds_the_session_hook_callback_url() {
        let mut container = ContextContainer::new();
        container.set(
            &CALLBACK_BASE_URL_KEY,
            "https://agent.example.com".to_string(),
        );
        container.set(&SESSION_ID_KEY, "session-1".to_string());
        let ctx = share(container);

        assert_eq!(
            with_context(&ctx, || get_hook_url("linear", "attempt-1")).as_deref(),
            Some(
                "https://agent.example.com/eve/v1/connections/linear/callback/attempt-1/eve%3Ainbox%3Av1%3Aeve%3Asession%3Asession-1%3Ainbox"
            )
        );
    }

    // --- authorization callback results ---

    #[test]
    fn consumes_each_callback_result_once() {
        let mut container = ContextContainer::new();
        container.set(
            &PENDING_AUTHORIZATION_RESULT_KEY,
            vec![
                named_result(
                    "notion",
                    Some("attempt-notion"),
                    None,
                    "notion-code",
                    "https://agent.example.com/notion",
                ),
                named_result(
                    "linear",
                    Some("attempt-linear"),
                    None,
                    "linear-code",
                    "https://agent.example.com/linear",
                ),
            ],
        );
        let ctx = share(container);

        with_context(&ctx, || {
            let first = consume_authorization_result("notion", None).expect("consumed");
            assert_eq!(
                callback_code(&first.expect("a result")),
                Some(&"notion-code".to_string())
            );
            let remaining = ctx
                .lock()
                .get(&PENDING_AUTHORIZATION_RESULT_KEY)
                .cloned()
                .unwrap_or_default();
            assert_eq!(
                remaining
                    .iter()
                    .map(|r| r.name.as_str())
                    .collect::<Vec<_>>(),
                vec!["linear"]
            );
            assert_eq!(
                consume_authorization_result("notion", None).expect("ok"),
                None
            );
            let second = consume_authorization_result("linear", None).expect("consumed");
            assert_eq!(
                callback_code(&second.expect("a result")),
                Some(&"linear-code".to_string())
            );
            assert!(ctx.lock().get(&PENDING_AUTHORIZATION_RESULT_KEY).is_none());
            assert_eq!(
                consume_authorization_result("linear", None).expect("ok"),
                None
            );
        });
    }

    #[test]
    fn does_not_confuse_same_named_tool_and_connection_callbacks() {
        let mut container = ContextContainer::new();
        container.set(
            &PENDING_AUTHORIZATION_RESULT_KEY,
            vec![
                named_result(
                    "linear",
                    None,
                    None,
                    "tool-code",
                    "https://agent.example.com/tool",
                ),
                named_result(
                    "linear",
                    None,
                    Some("connection:linear-account"),
                    "connection-code",
                    "https://agent.example.com/connection",
                ),
            ],
        );
        let ctx = share(container);

        with_context(&ctx, || {
            let error = consume_authorization_result("linear", Some("connection:other-account"))
                .expect_err("a changed connection is rejected");
            assert!(
                error
                    .to_string()
                    .contains("resolved connection changed while sign-in was pending"),
                "{error}"
            );
            let tool = consume_authorization_result("linear", None).expect("consumed");
            assert_eq!(
                callback_code(&tool.expect("a result")),
                Some(&"tool-code".to_string())
            );
            let connection =
                consume_authorization_result("linear", Some("connection:linear-account"))
                    .expect("consumed");
            assert_eq!(
                callback_code(&connection.expect("a result")),
                Some(&"connection-code".to_string())
            );
        });
    }

    // --- pending authorization state ---

    #[test]
    fn captures_the_originating_activity_turn() {
        let mut container = ContextContainer::new();
        container.set(
            &adam_context::keys::ACTIVITY_ROOT_TURN_ID_KEY,
            "turn-origin".to_string(),
        );
        let ctx = share(container);
        let state = with_context(&ctx, || {
            set_pending_authorization(None, &[candidate_challenge("github", "candidate-1")])
        });

        assert_eq!(
            get_pending_authorization(Some(&state))
                .and_then(|pending| pending.activity_root_turn_ids),
            Some(IndexMap::from([(
                "candidate-1".to_string(),
                "turn-origin".to_string()
            )]))
        );
    }

    #[test]
    fn merges_concurrent_candidate_challenges_by_authorization_name() {
        let first = set_pending_authorization(
            None,
            &[candidate_challenge("candidate-1:github", "candidate-1")],
        );
        let second = set_pending_authorization(
            Some(&first),
            &[candidate_challenge("candidate-2:github", "candidate-2")],
        );

        let challenges = pending_challenges(Some(&second));
        assert_eq!(
            challenges
                .iter()
                .map(|c| (c.candidate_id.as_deref(), c.name.as_str()))
                .collect::<Vec<_>>(),
            vec![
                (Some("candidate-1"), "candidate-1:github"),
                (Some("candidate-2"), "candidate-2:github"),
            ]
        );
    }

    #[test]
    fn replaces_a_repeated_challenge_without_duplicating_it() {
        let first = set_pending_authorization(
            None,
            &[candidate_challenge("candidate-1:github", "candidate-1")],
        );
        let mut refreshed = candidate_challenge("candidate-1:github", "candidate-1");
        refreshed.hook_url = "https://eve.example/refreshed".into();
        let second = set_pending_authorization(Some(&first), &[refreshed]);

        let challenges = pending_challenges(Some(&second));
        assert_eq!(challenges.len(), 1);
        assert_eq!(challenges[0].hook_url, "https://eve.example/refreshed");
    }

    #[test]
    fn clears_by_candidate_id() {
        let state =
            set_pending_authorization(None, &[candidate_challenge("github", "candidate-1")]);

        assert_eq!(
            clear_pending_authorization(Some(&state), Some(&["candidate-1".to_string()])),
            None
        );
    }

    // --- pending authorization attempts ---

    #[test]
    fn separates_same_user_ids_across_authenticators_and_legacy_bindings() {
        let mut first = attempt_challenge("linear", "first", user("same-id"));
        first.principal_identity = Some(adam_protocol::AuthorizationPrincipalIdentity {
            authenticator: "auth-a".into(),
            issuer: Some("issuer".into()),
            principal_id: "same-id".into(),
            principal_type: "user".into(),
        });
        let mut other = first.clone();
        other.attempt_id = Some("other".into());
        other.principal_identity.as_mut().unwrap().authenticator = "auth-b".into();
        let mut legacy = first.clone();
        legacy.attempt_id = Some("legacy".into());
        legacy.principal_identity = None;
        let all = vec![first.clone(), other.clone(), legacy.clone()];
        assert_eq!(resolve_active_authorization_challenges(&all), all);
        let state = set_pending_authorization(None, &all);
        assert_eq!(
            get_superseded_authorization_challenges(Some(&state), &[first.clone()]),
            vec![first.clone()]
        );
        let redacted = redact_signal_resume(&request_authorization(vec![first]));
        assert!(redacted.challenges[0].principal_identity.is_none());
        assert!(redacted.challenges[0].principal.is_none());
        assert!(
            !serde_json::to_value(redacted).unwrap()["challenges"][0]
                .as_object()
                .unwrap()
                .contains_key("principalIdentity")
        );
    }

    #[test]
    fn keeps_same_name_attempts_owned_by_different_principals() {
        let first = set_pending_authorization(
            None,
            &[attempt_challenge("linear", "linear-a", user("user-a"))],
        );
        let second = set_pending_authorization(
            Some(&first),
            &[attempt_challenge("linear", "linear-b", user("user-b"))],
        );

        assert_eq!(
            pending_challenges(Some(&second)),
            vec![
                attempt_challenge("linear", "linear-a", user("user-a")),
                attempt_challenge("linear", "linear-b", user("user-b")),
            ]
        );
    }

    #[test]
    fn merges_distinct_names_and_replaces_only_the_same_name() {
        let first = set_pending_authorization(
            None,
            &[
                app_challenge("linear", "linear-1"),
                app_challenge("github", "github-1"),
            ],
        );
        let replaced =
            set_pending_authorization(Some(&first), &[app_challenge("linear", "linear-2")]);

        assert_eq!(
            pending_challenges(Some(&replaced)),
            vec![
                app_challenge("github", "github-1"),
                app_challenge("linear", "linear-2"),
            ]
        );
    }

    #[test]
    fn keeps_only_the_latest_same_scope_challenge_from_one_batch() {
        let first = attempt_challenge("linear", "linear-a-1", user("user-a"));
        let other_principal = attempt_challenge("linear", "linear-b", user("user-b"));
        let latest = attempt_challenge("linear", "linear-a-2", user("user-a"));
        let batch = [first, other_principal.clone(), latest.clone()];

        assert_eq!(
            resolve_active_authorization_challenges(&batch),
            vec![other_principal.clone(), latest.clone()]
        );
        assert_eq!(
            pending_challenges(Some(&set_pending_authorization(None, &batch))),
            vec![other_principal, latest]
        );
    }

    #[test]
    fn clears_by_exact_attempt_identity() {
        let state = set_pending_authorization(
            None,
            &[
                app_challenge("linear", "linear-2"),
                app_challenge("github", "github-1"),
            ],
        );

        assert_eq!(
            clear_pending_authorization(Some(&state), Some(&["linear-1".to_string()])),
            Some(state.clone())
        );
        assert_eq!(
            pending_challenges(
                clear_pending_authorization(Some(&state), Some(&["linear-2".to_string()])).as_ref()
            ),
            vec![app_challenge("github", "github-1")]
        );
    }
    #[test]
    fn requester_snapshots_follow_exact_attempt_supersession_and_clear() {
        let mut ctx = ContextContainer::new();
        ctx.set(&AUTH_KEY, None);
        with_context(&share(ctx), || {
            let first = set_pending_authorization(
                None,
                &[
                    app_challenge("linear", "old"),
                    app_challenge("github", "kept"),
                ],
            );
            let next = set_pending_authorization(Some(&first), &[app_challenge("linear", "new")]);
            let pending = get_pending_authorization(Some(&next)).unwrap();
            assert!(!pending.requesters.contains_key("old"));
            assert_eq!(pending.requesters.get("new"), Some(&None));
            assert_eq!(pending.requesters.get("kept"), Some(&None));
            let cleared = clear_pending_authorization(Some(&next), Some(&["new".into()])).unwrap();
            let pending = get_pending_authorization(Some(&cleared)).unwrap();
            assert_eq!(
                pending
                    .requesters
                    .keys()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
                ["kept"]
            );
        });
    }
}
