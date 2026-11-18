//! Port of eve's `cli/dev/tui/errors.ts`.
//!
//! Error classification and display formatting shared by the TUI runner and terminal renderer.
//! One module owns the interrupt sentinel and the failure-event projections so the two sides
//! cannot drift apart.

use adam_protocol::message::{SessionFailedData, StepFailedData, TurnFailedData};

/// One of the failure events a session stream can carry.
///
/// All three share the same `{ code, message, details? }` payload shape — the harness emits them
/// as a cascade (`step.failed` → `turn.failed` → `session.failed` / `session.waiting`) describing
/// a single underlying failure.
#[derive(Clone, Debug, PartialEq)]
pub enum FailureStreamEvent {
    /// `step.failed`.
    Step(StepFailedData),
    /// `turn.failed`.
    Turn(TurnFailedData),
    /// `session.failed`.
    Session(SessionFailedData),
}

impl FailureStreamEvent {
    /// The failure's machine-readable code.
    #[must_use]
    pub fn code(&self) -> &str {
        match self {
            Self::Step(data) => &data.code,
            Self::Turn(data) => &data.code,
            Self::Session(data) => &data.code,
        }
    }

    /// The failure's human-readable message.
    #[must_use]
    pub fn message(&self) -> &str {
        match self {
            Self::Step(data) => &data.message,
            Self::Turn(data) => &data.message,
            Self::Session(data) => &data.message,
        }
    }

    /// The untyped `details` payload the harness attaches, if any.
    #[must_use]
    pub fn details(&self) -> Option<&adam_protocol::json::JsonObject> {
        match self {
            Self::Step(data) => data.details.as_ref(),
            Self::Turn(data) => data.details.as_ref(),
            Self::Session(data) => data.details.as_ref(),
        }
    }
}

/// Everything the TUI can fail with.
///
/// eve throws plain `Error`s and one sentinel class ([`TuiError::Interrupted`], eve's
/// `InterruptedError`). adam keeps the sentinel as a variant so the runner can match on it
/// instead of sniffing a class name.
#[derive(Debug, thiserror::Error)]
pub enum TuiError {
    /// eve's `InterruptedError`: the user interrupted the TUI (Ctrl+C, or Ctrl+D on an empty
    /// prompt). The runner treats it as a clean exit, never as a failure.
    #[error("Interrupted")]
    Interrupted,
    /// The terminal could not be put into (or taken out of) raw mode / the alternate screen.
    #[error("terminal: {0}")]
    Terminal(#[from] std::io::Error),
    /// The agent server rejected or dropped the connection.
    #[error("{0}")]
    Connection(String),
    /// A slash command was used incorrectly.
    #[error("{0}")]
    Command(String),
    /// The embedded setup wizard or `/deploy` failed.
    #[error("{0}")]
    Setup(String),
    /// Anything else, kept verbatim so the transcript prints eve's message.
    #[error("{0}")]
    Other(String),
}

impl TuiError {
    /// eve's `isAbortLikeError`: recognizes errors raised by aborting an in-flight fetch/stream
    /// (e.g. the subagent child-session pump being cancelled). These are expected shutdown
    /// noise, not failures to surface.
    #[must_use]
    pub fn is_abort_like(&self) -> bool {
        is_abort_like_message(&self.to_string())
    }

    /// eve's `isInterruptedError`.
    #[must_use]
    pub fn is_interrupted(&self) -> bool {
        matches!(self, Self::Interrupted)
    }
}

/// The crate's result alias.
pub type TuiResult<T> = Result<T, TuiError>;

impl From<anyhow::Error> for TuiError {
    fn from(value: anyhow::Error) -> Self {
        Self::Other(format!("{value:#}"))
    }
}

/// eve's `interruptedError()`.
#[must_use]
pub fn interrupted_error() -> TuiError {
    TuiError::Interrupted
}

/// eve's `isInterruptedError(error)`.
#[must_use]
pub fn is_interrupted_error(error: &TuiError) -> bool {
    error.is_interrupted()
}

/// eve's `isAbortLikeError`, applied to an already-stringified message.
///
/// eve tests `error.name === "AbortError" || /\babort(?:ed)?\b/iu.test(error.message)`; adam has
/// no error names, so the `AbortError` prefix is matched as part of the same word test.
#[must_use]
pub fn is_abort_like_message(message: &str) -> bool {
    if message.contains("AbortError") {
        return true;
    }
    word_boundary_match(message, &["abort", "aborted"])
}

/// `\babort(?:ed)?\b` without pulling a regex in: a case-insensitive whole-word search where a
/// "word" character is ASCII alphanumeric or `_`, matching JavaScript's `\b`.
fn word_boundary_match(haystack: &str, words: &[&str]) -> bool {
    let lowered = haystack.to_ascii_lowercase();
    let bytes = lowered.as_bytes();
    let is_word = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_';
    for word in words {
        let mut from = 0usize;
        while let Some(found) = lowered[from..].find(word) {
            let start = from + found;
            let end = start + word.len();
            let before_ok = start == 0 || !is_word(bytes[start - 1]);
            let after_ok = end == bytes.len() || !is_word(bytes[end]);
            if before_ok && after_ok {
                return true;
            }
            from = start + 1;
            if from >= lowered.len() {
                break;
            }
        }
    }
    false
}

/// eve's `failureKey`: stable identity for one failure cascade entry.
///
/// The harness emits the same `{ code, message }` payload on `step.failed`, `turn.failed`, and
/// (for terminal failures) `session.failed`; keying on both lets the stream translator render
/// the underlying failure exactly once.
#[must_use]
pub fn failure_key(event: &FailureStreamEvent) -> String {
    format!("{}:{}", event.code(), event.message())
}

/// eve's `formatFailureMessage`: one-line headline for a failure event.
///
/// `code: message`, except when the message already carries its own class-name prefix (e.g. a
/// `HookConflictError` whose message starts with `HookConflictError:`), in which case the
/// message stands alone instead of reading `Code: Code: …`.
#[must_use]
pub fn format_failure_message(event: &FailureStreamEvent) -> String {
    let code = event.code();
    let message = event.message();
    if code.is_empty() {
        return message.to_string();
    }
    if message == code
        || message.starts_with(&format!("{code}:"))
        || message.starts_with(&format!("{code} "))
    {
        return message.to_string();
    }
    format!("{code}: {message}")
}

/// eve's `FailureDetails`: the structured fields the harness attaches to failure-event details.
///
/// The semantic-error catalog's identity and remediation, plus the raw inspection dump for
/// unrecognized failures. One projection so every consumer narrows the untyped `details` payload
/// the same way.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FailureDetails {
    /// The semantic-error catalog id, when the harness recognized the failure.
    pub semantic_error_id: Option<String>,
    /// The catalog's remediation hint, trimmed; absent when blank.
    pub hint: Option<String>,
    /// The raw diagnostic dump attached to unrecognized failures.
    pub detail: Option<String>,
}

/// eve's `failureDetails`.
#[must_use]
pub fn failure_details(event: &FailureStreamEvent) -> FailureDetails {
    let Some(record) = event.details() else {
        return FailureDetails::default();
    };
    let string_field = |key: &str| record.get(key).and_then(|value| value.as_str());
    let mut out = FailureDetails::default();
    if let Some(id) = string_field("semanticErrorId") {
        out.semantic_error_id = Some(id.to_string());
    }
    if let Some(hint) = string_field("hint")
        && !hint.trim().is_empty()
    {
        out.hint = Some(hint.trim().to_string());
    }
    if let Some(detail) = string_field("detail") {
        out.detail = Some(detail.to_string());
    }
    out
}

/// eve's `formatFailureHint`: the structured remediation hint attached by the semantic-error
/// catalog, if any.
#[must_use]
pub fn format_failure_hint(event: &FailureStreamEvent) -> Option<String> {
    failure_details(event).hint
}

/// eve's `formatFailureDetail`: the diagnostic dump attached to a failure event, if any.
///
/// `details.detail` is the inspection rendering (stack trace and cause chain included) that
/// `formatError` attaches to *unrecognized* failures — i.e. code bugs escaping user code.
/// Recognized provider/config failures deliberately ship a curated summary without the dump, so
/// this returns `None` for them and the headline stands alone.
#[must_use]
pub fn format_failure_detail(event: &FailureStreamEvent) -> Option<String> {
    let detail = failure_details(event).detail?;
    let trimmed = detail.trim();
    if trimmed.is_empty() || trimmed == event.message().trim() {
        return None;
    }
    Some(trimmed.to_string())
}

/// eve's `LOCAL_HINT_OVERRIDES`: local-TUI hints keyed by the semantic-error catalog id the
/// harness writes into failure details.
///
/// When the failing setup can be fixed from inside the session, the catalog's hint — which names
/// CLI commands and dashboard URLs — is replaced with the in-session fix.
const LOCAL_HINT_OVERRIDES: &[(&str, &str)] = &[
    (
        "gateway-auth-invalid-api-key",
        "Run /model to refresh credentials, or update AI_GATEWAY_API_KEY in .env.local (a stale shell export can shadow it).",
    ),
    (
        "gateway-auth-invalid-oidc-token",
        "Run /model to refresh the OIDC token, or set AI_GATEWAY_API_KEY in .env.local.",
    ),
    (
        "gateway-auth-missing-credentials",
        "Run /model to connect this to a project and refresh AI Gateway credentials, or set AI_GATEWAY_API_KEY manually in .env.local.",
    ),
];

/// eve's `localFailureHint`: the surface-local hint for a failure, when the TUI can offer a
/// better fix than the catalog's (currently: gateway credential failures resolve in-session via
/// `/model`). Returns `None` to keep the harness hint.
#[must_use]
pub fn local_failure_hint(event: &FailureStreamEvent) -> Option<String> {
    let id = failure_details(event).semantic_error_id?;
    LOCAL_HINT_OVERRIDES
        .iter()
        .find(|(key, _)| *key == id)
        .map(|(_, hint)| (*hint).to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::json::JsonObject;

    fn turn_failure(code: &str, message: &str, details: Option<JsonObject>) -> FailureStreamEvent {
        FailureStreamEvent::Turn(TurnFailedData {
            failure: None,
            code: code.to_string(),
            details,
            message: message.to_string(),
            sequence: 0,
            turn_id: "turn_0".to_string(),
        })
    }

    #[test]
    fn interrupted_is_its_own_sentinel() {
        let error = interrupted_error();
        assert!(is_interrupted_error(&error));
        assert_eq!(error.to_string(), "Interrupted");
        assert!(!is_interrupted_error(&TuiError::Other("boom".into())));
    }

    #[test]
    fn abort_like_matches_whole_words_only() {
        assert!(is_abort_like_message("AbortError"));
        assert!(is_abort_like_message("The operation was aborted"));
        assert!(is_abort_like_message("Abort"));
        assert!(!is_abort_like_message("aborter"));
        assert!(!is_abort_like_message("unabortable"));
        assert!(!is_abort_like_message("boom"));
    }

    #[test]
    fn failure_key_joins_code_and_message() {
        assert_eq!(failure_key(&turn_failure("E", "boom", None)), "E:boom");
    }

    #[test]
    fn headline_avoids_double_prefixes() {
        assert_eq!(
            format_failure_message(&turn_failure("E", "boom", None)),
            "E: boom"
        );
        assert_eq!(
            format_failure_message(&turn_failure(
                "HookConflictError",
                "HookConflictError: two hooks",
                None
            )),
            "HookConflictError: two hooks"
        );
        assert_eq!(
            format_failure_message(&turn_failure("Same", "Same", None)),
            "Same"
        );
        assert_eq!(
            format_failure_message(&turn_failure("", "bare", None)),
            "bare"
        );
    }

    #[test]
    fn details_projection_trims_and_narrows() {
        let mut details = JsonObject::new();
        details.insert(
            "semanticErrorId".into(),
            "gateway-auth-invalid-api-key".into(),
        );
        details.insert("hint".into(), "  do the thing  ".into());
        details.insert("detail".into(), "stack\n  at x".into());
        details.insert("ignored".into(), 7.into());
        let event = turn_failure("E", "boom", Some(details));
        let projected = failure_details(&event);
        assert_eq!(
            projected.semantic_error_id.as_deref(),
            Some("gateway-auth-invalid-api-key")
        );
        assert_eq!(projected.hint.as_deref(), Some("do the thing"));
        assert_eq!(
            format_failure_detail(&event).as_deref(),
            Some("stack\n  at x")
        );
        assert!(local_failure_hint(&event).is_some_and(|hint| hint.contains("/model")));
    }

    #[test]
    fn blank_and_echoing_details_are_dropped() {
        let mut details = JsonObject::new();
        details.insert("hint".into(), "   ".into());
        details.insert("detail".into(), "boom".into());
        let event = turn_failure("E", "boom", Some(details));
        assert_eq!(format_failure_hint(&event), None);
        assert_eq!(format_failure_detail(&event), None);
        assert_eq!(local_failure_hint(&event), None);
    }

    /// eve's `errors.test.ts` > `failureDetails` > "projects the structured catalog fields and
    /// drops everything else".
    #[test]
    fn failure_details_projects_the_structured_catalog_fields_and_drops_everything_else() {
        let mut details = JsonObject::new();
        details.insert(
            "semanticErrorId".into(),
            "gateway-auth-invalid-api-key".into(),
        );
        details.insert("hint".into(), "  Run `eve link`.  ".into());
        details.insert("detail".into(), "TypeError: boom\n    at x".into());
        details.insert("gatewayName".into(), "GatewayAuthenticationError".into());
        let event = turn_failure("MODEL_CALL_FAILED", "model call failed", Some(details));
        let projected = failure_details(&event);
        assert_eq!(
            projected,
            FailureDetails {
                semantic_error_id: Some("gateway-auth-invalid-api-key".to_string()),
                hint: Some("Run `eve link`.".to_string()),
                detail: Some("TypeError: boom\n    at x".to_string()),
            }
        );
    }

    /// eve's `errors.test.ts` > `failureDetails` > "returns an empty projection for missing or
    /// malformed details".
    #[test]
    fn failure_details_returns_an_empty_projection_for_missing_or_malformed_details() {
        let no_details = turn_failure("MODEL_CALL_FAILED", "model call failed", None);
        assert_eq!(failure_details(&no_details), FailureDetails::default());

        let mut blank_hint = JsonObject::new();
        blank_hint.insert("hint".into(), "   ".into());
        let event = turn_failure("MODEL_CALL_FAILED", "model call failed", Some(blank_hint));
        assert_eq!(failure_details(&event), FailureDetails::default());
    }

    /// eve's `errors.test.ts` > `localFailureHint` > "swaps gateway-auth catalog ids for the
    /// in-session /model fix".
    #[test]
    fn local_failure_hint_swaps_gateway_auth_catalog_ids_for_the_in_session_model_fix() {
        for id in [
            "gateway-auth-invalid-api-key",
            "gateway-auth-invalid-oidc-token",
            "gateway-auth-missing-credentials",
        ] {
            let mut details = JsonObject::new();
            details.insert("semanticErrorId".into(), id.into());
            let event = turn_failure("MODEL_CALL_FAILED", "model call failed", Some(details));
            let hint = local_failure_hint(&event);
            assert!(hint.is_some_and(|hint| hint.contains("/model")), "id: {id}");
        }
    }

    /// eve's `errors.test.ts` > `localFailureHint` > "keeps the harness hint for every other
    /// failure".
    #[test]
    fn local_failure_hint_keeps_the_harness_hint_for_every_other_failure() {
        let mut details = JsonObject::new();
        details.insert("semanticErrorId".into(), "network-request-failed".into());
        let event = turn_failure("MODEL_CALL_FAILED", "model call failed", Some(details));
        assert_eq!(local_failure_hint(&event), None);

        let no_details = turn_failure("MODEL_CALL_FAILED", "model call failed", None);
        assert_eq!(local_failure_hint(&no_details), None);
    }
}
