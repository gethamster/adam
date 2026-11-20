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

static USAGE_LIMIT_ID: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r":limit:usage:\d+$").unwrap());

static TOKEN_LIMIT_ID: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r":limit:(?:input|output):\d+$").unwrap());
static COST_LIMIT_ID: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i):limit:token-cost:\d+(?:\.\d+)?(?:e[+-]?\d+)?$").unwrap());

/// Builds a deterministic prompt for one turn and session usage-limit violation.
/// Replays within that turn reuse the ID; a later turn at unchanged usage gets a fresh ID.
pub fn create_session_limit_continuation_request(
    session_id: &str,
    turn_sequence: u64,
    violation: &SessionUsageLimitViolation,
) -> InputRequest {
    let used = match violation {
        SessionUsageLimitViolation::Usage { window_index, .. } => window_index.to_string(),
        SessionUsageLimitViolation::TokenCost { used_cost_usd, .. } => js_number(*used_cost_usd),
        SessionUsageLimitViolation::Input { used_tokens, .. }
        | SessionUsageLimitViolation::Output { used_tokens, .. } => used_tokens.to_string(),
    };
    let request_id = format!(
        "{session_id}:{turn_sequence}:limit:{}:{used}",
        violation.kind()
    );
    let action_input: JsonObject = match violation {
        SessionUsageLimitViolation::Usage { total, window, .. } => {
            json!({ "kind": "usage", "total": total, "window": window })
        }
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
            parent_call_id: None,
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
        SessionUsageLimitViolation::Usage { .. } => "configured session usage limit".into(),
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
    USAGE_LIMIT_ID.is_match(request_id)
        || TOKEN_LIMIT_ID.is_match(request_id)
        || COST_LIMIT_ID.is_match(request_id)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usage_window_ids_are_deterministic_and_legacy_ids_remain_selectors() {
        let usage = adam_protocol::TokenUsage {
            input_tokens: 12,
            ..Default::default()
        };
        let violation = SessionUsageLimitViolation::Usage {
            total: usage.clone(),
            window: usage,
            window_index: 3,
        };
        let request = create_session_limit_continuation_request("session", 2, &violation);
        assert_eq!(request.request_id, "session:2:limit:usage:3");
        assert_eq!(
            create_session_limit_continuation_request("session", 2, &violation),
            request
        );
        assert!(is_session_limit_continuation_request_id(
            &request.request_id
        ));
        assert!(is_session_limit_continuation_request_id(
            "session:1:limit:input:12"
        ));
        assert!(is_session_limit_continuation_request_id(
            "session:1:limit:token-cost:1.5"
        ));
        assert_eq!(
            resolve_session_limit_continuation(
                &[request],
                &[response("session:1:limit:input:12", Some("continue"), None)]
            ),
            None
        );
    }

    const VIOLATION: SessionUsageLimitViolation = SessionUsageLimitViolation::Input {
        limit: 40_000_000,
        used_tokens: 40_120_500,
    };

    fn create_test_request() -> InputRequest {
        create_session_limit_continuation_request("sess-test", 0, &VIOLATION)
    }

    fn response(request_id: &str, option_id: Option<&str>, text: Option<&str>) -> InputResponse {
        InputResponse {
            option_id: option_id.map(str::to_string),
            request_id: request_id.into(),
            text: text.map(str::to_string),
        }
    }

    // --- createSessionLimitContinuationRequest ---

    #[test]
    fn derives_a_deterministic_request_from_the_violation() {
        let first = create_test_request();
        let second = create_test_request();

        assert_eq!(first, second);
        assert_eq!(
            serde_json::to_value(&first).expect("serializes"),
            json!({
                "action": {
                    "callId": "sess-test:0:limit:input:40120500",
                    "input": {"kind": "input", "limit": 40_000_000, "usedTokens": 40_120_500},
                    "kind": "tool-call",
                    "toolName": "session_limit_continuation",
                },
                "allowFreeform": false,
                "display": "confirmation",
                "kind": "session-limit",
                "options": [
                    {
                        "description": "Grant a fresh token budget",
                        "id": "continue",
                        "label": "Approve",
                        "style": "primary",
                    },
                    {
                        "description": "Stop now",
                        "id": "stop",
                        "label": "Stop",
                        "style": "danger",
                    },
                ],
                "prompt": "This session has hit the input-token limit (40M) per session. This is a guardrail against defective long-running sessions. If session activity looks fine, just approve to keep going.",
                "requestId": "sess-test:0:limit:input:40120500",
            })
        );
    }

    #[test]
    fn creates_a_token_cost_continuation_prompt() {
        let request = create_session_limit_continuation_request(
            "sess-test",
            0,
            &SessionUsageLimitViolation::TokenCost {
                limit_usd: 1.5,
                used_cost_usd: 1.5123,
            },
        );

        assert_eq!(
            request.action.call_id,
            "sess-test:0:limit:token-cost:1.5123"
        );
        assert_eq!(
            serde_json::to_value(&request.action.input).expect("serializes"),
            json!({"kind": "token-cost", "limitUsd": 1.5, "usedCostUsd": 1.5123})
        );
        assert_eq!(
            request.prompt,
            "This session has hit the $1.5 model token-cost limit per session. This is a guardrail against defective long-running sessions. If session activity looks fine, just approve to keep going."
        );
        assert_eq!(request.request_id, "sess-test:0:limit:token-cost:1.5123");
    }

    #[test]
    fn formats_the_limit_compactly_in_the_prompt_copy() {
        let prompt_for = |limit: u64| {
            create_session_limit_continuation_request(
                "sess-test",
                0,
                &SessionUsageLimitViolation::Input {
                    limit,
                    used_tokens: limit + 1,
                },
            )
            .prompt
        };

        assert!(prompt_for(2_000_000).contains("(2M)"));
        assert!(prompt_for(1_872_014).contains("(1.9M)"));
        assert!(prompt_for(200_000).contains("(200K)"));
        assert!(prompt_for(1_500).contains("(1.5K)"));
        assert!(prompt_for(999).contains("(999)"));

        let tiny_cost = create_session_limit_continuation_request(
            "sess-test",
            0,
            &SessionUsageLimitViolation::TokenCost {
                limit_usd: 5e-7,
                used_cost_usd: 6e-7,
            },
        );
        assert!(
            tiny_cost.prompt.contains("$5e-7 model token-cost limit"),
            "{}",
            tiny_cost.prompt
        );
        assert!(is_session_limit_continuation_request_id(
            &tiny_cost.request_id
        ));
    }

    #[test]
    fn gives_each_violation_instance_its_own_id_as_the_session_total_grows() {
        // A new usage violation within one turn still needs its own deterministic prompt.
        // Turn identity also distinguishes later prompts whose usage did not grow after Stop.
        let later = create_session_limit_continuation_request(
            "sess-test",
            0,
            &SessionUsageLimitViolation::Input {
                limit: 40_000_000,
                used_tokens: 80_500_000,
            },
        );

        assert_ne!(later.request_id, create_test_request().request_id);
    }

    #[test]
    fn is_recognized_by_is_session_limit_continuation_request() {
        assert!(is_session_limit_continuation_request(&create_test_request()));
    }

    #[test]
    fn mints_ids_recognized_by_is_session_limit_continuation_request_id() {
        assert!(is_session_limit_continuation_request_id(
            &create_test_request().request_id
        ));
        assert!(is_session_limit_continuation_request_id(
            "sess-test:0:limit:output:12"
        ));
        assert!(is_session_limit_continuation_request_id(
            "sess-test:0:limit:token-cost:1.5123"
        ));
        assert!(!is_session_limit_continuation_request_id("approval-1"));
        assert!(!is_session_limit_continuation_request_id(
            "sess-test:0:limit:input:"
        ));
    }

    // --- resolveSessionLimitContinuation ---

    #[test]
    fn grants_on_the_continue_option() {
        let request = create_test_request();
        assert_eq!(
            resolve_session_limit_continuation(
                std::slice::from_ref(&request),
                &[response(&request.request_id, Some("continue"), None)]
            ),
            Some(true)
        );
    }

    #[test]
    fn declines_on_the_stop_option() {
        let request = create_test_request();
        assert_eq!(
            resolve_session_limit_continuation(
                std::slice::from_ref(&request),
                &[response(&request.request_id, Some("stop"), None)]
            ),
            Some(false)
        );
    }

    #[test]
    fn treats_an_unanswered_or_unrecognized_response_as_ignored() {
        let request = create_test_request();
        assert_eq!(
            resolve_session_limit_continuation(std::slice::from_ref(&request), &[]),
            None
        );
        assert_eq!(
            resolve_session_limit_continuation(
                std::slice::from_ref(&request),
                &[response(&request.request_id, None, Some("hmm"))]
            ),
            None
        );
    }

    #[test]
    fn returns_none_when_the_batch_has_no_continuation_request() {
        assert_eq!(
            resolve_session_limit_continuation(&[], &[response("other", Some("continue"), None)]),
            None
        );
    }
    #[test]
    fn budget_prompt_ids_are_stable_only_for_the_same_session_turn_and_violation() {
        for violation in [
            VIOLATION,
            SessionUsageLimitViolation::Output {
                limit: 12,
                used_tokens: 12,
            },
            SessionUsageLimitViolation::TokenCost {
                limit_usd: 1.5,
                used_cost_usd: 1.51,
            },
        ] {
            let first = create_session_limit_continuation_request("session-a", 7, &violation);
            assert_eq!(
                first,
                create_session_limit_continuation_request("session-a", 7, &violation)
            );
            let next = create_session_limit_continuation_request("session-a", 8, &violation);
            let other = create_session_limit_continuation_request("session-b", 7, &violation);
            assert_ne!(first.request_id, next.request_id);
            assert_ne!(first.request_id, other.request_id);
            for request in [&first, &next, &other] {
                assert_eq!(request.action.call_id, request.request_id);
                assert!(is_session_limit_continuation_request_id(
                    &request.request_id
                ));
            }
            assert_eq!(first.prompt, next.prompt);
            assert_eq!(first.action.input, next.action.input);
            assert_eq!(
                resolve_session_limit_continuation(
                    std::slice::from_ref(&next),
                    &[response(&first.request_id, Some("continue"), None)]
                ),
                None
            );
            assert_eq!(
                resolve_session_limit_continuation(
                    std::slice::from_ref(&next),
                    &[response(&next.request_id, Some("continue"), None)]
                ),
                Some(true)
            );
        }
    }
}
