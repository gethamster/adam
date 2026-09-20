//! Deterministic HITL continuation prompt for session usage limits
//! (`harness/session-limit-continuation.ts`).

use adam_protocol::{
    InputDisplay, InputOption, InputOptionStyle, InputRequest, InputRequestKind, InputResponse,
    JsonObject, ToolCallActionRequest,
};
use regex::Regex;
use serde_json::json;
use std::sync::LazyLock;

use crate::session_usage_limits::SessionUsageLimitViolation;

/// Synthetic action tool name carried by session-limit continuation requests.
pub const SESSION_LIMIT_CONTINUATION_TOOL_NAME: &str = "session_limit_continuation";
/// Option id that grants a fresh token budget window.
pub const SESSION_LIMIT_CONTINUE_OPTION_ID: &str = "continue";
/// Option id that declines continuation and ends the session.
pub const SESSION_LIMIT_STOP_OPTION_ID: &str = "stop";

static TOKEN_LIMIT_ID: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r":limit:(?:input|output):\d+$").unwrap());
static COST_LIMIT_ID: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i):limit:token-cost:\d+(?:\.\d+)?(?:e[+-]?\d+)?$").unwrap());

/// Builds the deterministic continuation prompt for one session usage-limit violation.
pub fn create_session_limit_continuation_request(
    session_id: &str,
    violation: &SessionUsageLimitViolation,
) -> InputRequest {
    let used = match violation {
        SessionUsageLimitViolation::TokenCost { used_cost_usd, .. } => js_number(*used_cost_usd),
        SessionUsageLimitViolation::Input { used_tokens, .. }
        | SessionUsageLimitViolation::Output { used_tokens, .. } => used_tokens.to_string(),
    };
    let request_id = format!("{session_id}:limit:{}:{used}", violation.kind());
    let action_input: JsonObject = match violation {
        SessionUsageLimitViolation::TokenCost {
            limit_usd,
            used_cost_usd,
        } => json!({ "kind": "token-cost", "limitUsd": limit_usd, "usedCostUsd": used_cost_usd }),
        SessionUsageLimitViolation::Input { limit, used_tokens } => {
            json!({ "kind": "input", "limit": limit, "usedTokens": used_tokens })
        }
        SessionUsageLimitViolation::Output { limit, used_tokens } => {
            json!({ "kind": "output", "limit": limit, "usedTokens": used_tokens })
        }
    }
    .as_object()
    .cloned()
    .unwrap_or_default();
    InputRequest {
        action: ToolCallActionRequest {
            call_id: request_id.clone(),
            input: action_input,
            kind: Default::default(),
            tool_name: SESSION_LIMIT_CONTINUATION_TOOL_NAME.into(),
        },
        allow_freeform: Some(false),
        display: Some(InputDisplay::Confirmation),
        kind: InputRequestKind::SessionLimit,
        options: Some(vec![
            InputOption {
                description: Some(
                    if matches!(violation, SessionUsageLimitViolation::TokenCost { .. }) {
                        "Grant a fresh model token-cost budget"
                    } else {
                        "Grant a fresh token budget"
                    }
                    .into(),
                ),
                id: SESSION_LIMIT_CONTINUE_OPTION_ID.into(),
                label: "Approve".into(),
                style: Some(InputOptionStyle::Primary),
            },
            InputOption {
                description: Some("Stop now".into()),
                id: SESSION_LIMIT_STOP_OPTION_ID.into(),
                label: "Stop".into(),
                style: Some(InputOptionStyle::Danger),
            },
        ]),
        prompt: format_session_limit_prompt(violation),
        request_id,
    }
}

/// `String(number)` for a JavaScript double.
fn js_number(value: f64) -> String {
    if value == 0.0 {
        return "0".to_string();
    }
    let magnitude = value.abs();
    if !(1e-6..1e21).contains(&magnitude) {
        // JavaScript switches to exponent notation outside this range and spells a positive
        // exponent with an explicit sign (`1.5e+21`).
        let text = format!("{value:e}");
        return match text.split_once('e') {
            Some((mantissa, exponent)) if !exponent.starts_with('-') => {
                format!("{mantissa}e+{exponent}")
            }
            _ => text,
        };
    }
    if value.fract() == 0.0 {
        format!("{}", value as i64)
    } else {
        format!("{value}")
    }
}

/// Formats a token count compactly: `2M`, `1.9M`, `200K`; exact below 1,000.
fn format_compact_token_count(count: u64) -> String {
    if count >= 1_000_000 {
        return format!("{}M", trim_trailing_zero(count as f64 / 1_000_000.0));
    }
    if count >= 1_000 {
        return format!("{}K", trim_trailing_zero(count as f64 / 1_000.0));
    }
    count.to_string()
}

fn trim_trailing_zero(value: f64) -> String {
    let rounded = format!("{value:.1}");
    rounded
        .strip_suffix(".0")
        .map(str::to_string)
        .unwrap_or(rounded)
}

fn format_session_limit_prompt(violation: &SessionUsageLimitViolation) -> String {
    let reached_limit = match violation {
        SessionUsageLimitViolation::TokenCost { limit_usd, .. } => {
            format!(
                "{} model token-cost limit per session",
                format_usd(*limit_usd)
            )
        }
        SessionUsageLimitViolation::Input { limit, .. } => {
            format!(
                "input-token limit ({}) per session",
                format_compact_token_count(*limit)
            )
        }
        SessionUsageLimitViolation::Output { limit, .. } => {
            format!(
                "output-token limit ({}) per session",
                format_compact_token_count(*limit)
            )
        }
    };
    format!(
        "This session has hit the {reached_limit}. This is a guardrail against defective long-running sessions. If session activity looks fine, just approve to keep going."
    )
}

fn format_usd(cost_usd: f64) -> String {
    let value = if cost_usd < 0.000001 {
        js_number(cost_usd)
    } else {
        format!("{cost_usd:.6}")
    };
    let trimmed = value.trim_end_matches('0').trim_end_matches('.');
    format!("${trimmed}")
}

/// True when a request is a harness-authored session-limit continuation prompt.
pub fn is_session_limit_continuation_request(request: &InputRequest) -> bool {
    request.kind == InputRequestKind::SessionLimit
}

/// Matches request ids minted by [`create_session_limit_continuation_request`].
pub fn is_session_limit_continuation_request_id(request_id: &str) -> bool {
    TOKEN_LIMIT_ID.is_match(request_id) || COST_LIMIT_ID.is_match(request_id)
}

/// Resolves the user's answer: `Some(true)` for "continue", `Some(false)` for "stop", `None`
/// when the batch carries no continuation request or the user has not answered it.
pub fn resolve_session_limit_continuation(
    requests: &[InputRequest],
    responses: &[InputResponse],
) -> Option<bool> {
    let request = requests
        .iter()
        .find(|r| is_session_limit_continuation_request(r))?;
    let response = responses
        .iter()
        .find(|r| r.request_id == request.request_id)?;
    match response.option_id.as_deref() {
        Some(SESSION_LIMIT_CONTINUE_OPTION_ID) => Some(true),
        Some(SESSION_LIMIT_STOP_OPTION_ID) => Some(false),
        _ => None,
    }
}
