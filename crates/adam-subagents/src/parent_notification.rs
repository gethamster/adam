//! Sending delegated task results to their parent and conversation results to the caller of each
//! turn (`subagents/parent-notification.ts`).
//!
//! Every function here is a pure projection; the effects (resuming a hook, posting a callback)
//! belong to [`crate::runtime`], which owns the engine and the HTTP client.

use adam_context::key_names::{CHANNEL_CONTEXT_KEY_NAME, SESSION_CALLBACK_CONTEXT_KEY_NAME};
use adam_protocol::{
    ActivityObserverConfig, AgentTurnOutcome, AgentTurnResult, JsonObject, JsonValue,
    SessionCallback, SubagentChildResult, TokenUsage, TurnCaller, TurnReplyTo,
};
use adam_tasks::inbox_token::read_task_id_from_inbox_token;

use crate::adapter_state::{SUBAGENT_ADAPTER_KIND, read_subagent_adapter_state};
use crate::agent_handle_errors::SUBAGENT_EXECUTION_FAILED;

const ZERO_TOKEN_USAGE: TokenUsage = TokenUsage {
    cache_read_tokens: 0,
    cache_write_tokens: 0,
    cost_usd: None,
    input_tokens: 0,
    output_tokens: 0,
};

/// Settled turn payload forwarded from the owner to the caller.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SettledTurnNotification {
    pub output: JsonValue,
    pub is_error: bool,
    /// Usage this turn added; omitted (zero) on crash and expiry paths.
    pub usage: Option<TokenUsage>,
}

/// Where a settled turn is in the caller's lifecycle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnLifecycle {
    Parked,
    Terminal,
}

/// The channel adapter recorded on a serialized context, when it is the subagent adapter.
pub fn read_subagent_channel(serialized_context: &JsonObject) -> Option<JsonObject> {
    let channel = serialized_context
        .get(CHANNEL_CONTEXT_KEY_NAME)?
        .as_object()?;
    (channel.get("kind").and_then(JsonValue::as_str) == Some(SUBAGENT_ADAPTER_KIND))
        .then(|| channel.clone())
}

/// The parent hook a delegated local child resumes with its result.
pub fn read_parent_continuation_token(serialized_context: &JsonObject) -> Option<String> {
    let channel = read_subagent_channel(serialized_context)?;
    let state = channel.get("state")?.as_object()?;
    let token = state
        .get("parentContinuationToken")
        .and_then(JsonValue::as_str)?;
    (!token.is_empty()).then(|| token.to_string())
}

/// Folds a task child's session totals into its terminal result.
///
/// A task child reports its session totals exactly once, so those totals are the turn's usage
/// delta; the terminal envelope carries them so the parent folds spend from the outcome alone.
pub fn with_delegated_usage(
    result: &SubagentChildResult,
    usage: Option<&TokenUsage>,
) -> SubagentChildResult {
    let Some(usage) = usage else {
        return result.clone();
    };
    let outcome = match &result.outcome {
        AgentTurnOutcome::Parked { result, .. } => AgentTurnOutcome::Parked {
            result: result.clone(),
            usage_delta: usage.clone(),
        },
        AgentTurnOutcome::Terminal { result, .. } => AgentTurnOutcome::Terminal {
            result: result.clone(),
            usage_delta: usage.clone(),
        },
    };
    SubagentChildResult {
        outcome,
        usage: Some(usage.clone()),
        ..result.clone()
    }
}

/// Builds the result one settled conversation turn reports to its caller.
///
/// `lifecycle` is the child engine's explicit verdict — `Parked` when the child session survived
/// the turn and can accept another delivery, `Terminal` when it ended with this turn. It is
/// carried on the result as an [`AgentTurnOutcome`] so the caller never infers lifecycle from
/// success or error codes.
pub fn create_settled_turn_result(
    caller: &TurnCaller,
    lifecycle: TurnLifecycle,
    settled: &SettledTurnNotification,
) -> SubagentChildResult {
    let usage_delta = settled.usage.clone().unwrap_or(ZERO_TOKEN_USAGE);
    let wrap = |result: AgentTurnResult| match lifecycle {
        TurnLifecycle::Parked => AgentTurnOutcome::Parked {
            result,
            usage_delta,
        },
        TurnLifecycle::Terminal => AgentTurnOutcome::Terminal {
            result,
            usage_delta,
        },
    };

    if settled.is_error {
        let error = serde_json::json!({
            "code": SUBAGENT_EXECUTION_FAILED,
            "message": to_error_message(&settled.output),
        });
        return SubagentChildResult {
            background_task: None,
            call_id: caller.call_id.clone(),
            is_error: Some(true),
            kind: Default::default(),
            origin: Default::default(),
            outcome: wrap(AgentTurnResult::Failed {
                error: error.clone(),
            }),
            output: error,
            subagent_name: caller.subagent_name.clone(),
            usage: None,
        };
    }

    SubagentChildResult {
        background_task: None,
        call_id: caller.call_id.clone(),
        is_error: None,
        kind: Default::default(),
        origin: Default::default(),
        outcome: wrap(AgentTurnResult::Succeeded {
            output: settled.output.clone(),
        }),
        output: settled.output.clone(),
        subagent_name: caller.subagent_name.clone(),
        // Legacy per-result usage projection (usage spans); the parent folds
        // `outcome.usage_delta`, never this field, when an outcome is present.
        usage: settled.usage.clone(),
    }
}

/// Builds the result a cooperatively cancelled task child reports to its caller.
pub fn create_cancelled_task_caller_result(
    caller: &TurnCaller,
    usage: Option<TokenUsage>,
) -> SubagentChildResult {
    let usage_delta = usage.clone().unwrap_or(ZERO_TOKEN_USAGE);
    let error = serde_json::json!({
        "code": SUBAGENT_EXECUTION_FAILED,
        "message": "The agent invocation was cancelled.",
    });
    SubagentChildResult {
        background_task: None,
        call_id: caller.call_id.clone(),
        is_error: Some(true),
        kind: Default::default(),
        origin: Default::default(),
        outcome: AgentTurnOutcome::Parked {
            result: AgentTurnResult::Cancelled,
            usage_delta,
        },
        output: error,
        subagent_name: caller.subagent_name.clone(),
        usage,
    }
}

/// The body one settled turn posts to a `callback`-addressed caller.
pub fn settled_turn_callback_body(result: &SubagentChildResult, session_id: &str) -> JsonValue {
    let outcome = serde_json::to_value(&result.outcome).unwrap_or(JsonValue::Null);
    if result.is_error == Some(true) {
        return serde_json::json!({
            "callId": result.call_id,
            "error": result.output,
            "kind": "turn.failed",
            "outcome": outcome,
            "sessionId": session_id,
            "subagentName": result.subagent_name,
        });
    }
    serde_json::json!({
        "callId": result.call_id,
        "kind": "turn.completed",
        "outcome": outcome,
        "output": result.output,
        "sessionId": session_id,
        "subagentName": result.subagent_name,
    })
}

/// Resolves the caller that created a delegated conversation session
/// (`resolveInitialTurnCallerStep`).
pub fn resolve_initial_turn_caller(
    serialized_context: &JsonObject,
) -> Result<Option<TurnCaller>, String> {
    if let Some(value) = serialized_context.get(SESSION_CALLBACK_CONTEXT_KEY_NAME) {
        let callback: SessionCallback = serde_json::from_value(value.clone())
            .map_err(|_| "Serialized session callback is invalid.".to_string())?;
        return Ok(Some(TurnCaller {
            activity_observer: None,
            call_id: callback.call_id.clone(),
            subagent_name: callback.subagent_name.clone(),
            task_id: callback
                .task_id
                .clone()
                .or_else(|| read_task_id_from_inbox_token(&callback.token).map(str::to_string)),
            reply_to: TurnReplyTo::Callback {
                token: callback.token,
                url: callback.url,
            },
        }));
    }

    let Some(channel) = read_subagent_channel(serialized_context) else {
        return Ok(None);
    };
    let Some(state) =
        read_subagent_adapter_state(channel.get("state").and_then(JsonValue::as_object))
    else {
        return Ok(None);
    };
    Ok(Some(TurnCaller {
        activity_observer: None,
        call_id: state.call_id,
        subagent_name: state.subagent_name,
        task_id: state.task_id.clone().or_else(|| {
            read_task_id_from_inbox_token(&state.parent_continuation_token).map(str::to_string)
        }),
        reply_to: TurnReplyTo::Hook {
            token: state.parent_continuation_token,
        },
    }))
}

/// Rebinds child event forwarding to the caller that owns the next accepted turn
/// (`bindTurnCallerContextStep`).
pub fn bind_turn_caller_context(
    caller: &TurnCaller,
    serialized_context: JsonObject,
) -> Result<JsonObject, String> {
    let mut next = serialized_context;
    if let Some(observer) = &caller.activity_observer {
        next.insert(
            activity_observer_key_name().to_string(),
            serde_json::to_value::<&ActivityObserverConfig>(observer).unwrap_or(JsonValue::Null),
        );
    }

    match &caller.reply_to {
        TurnReplyTo::Callback { token, url } => {
            let mut callback = JsonObject::new();
            callback.insert("callId".into(), JsonValue::String(caller.call_id.clone()));
            callback.insert(
                "subagentName".into(),
                JsonValue::String(caller.subagent_name.clone()),
            );
            callback.insert("token".into(), JsonValue::String(token.clone()));
            callback.insert("url".into(), JsonValue::String(url.clone()));
            if let Some(task_id) = &caller.task_id {
                callback.insert("taskId".into(), JsonValue::String(task_id.clone()));
            }
            next.insert(
                SESSION_CALLBACK_CONTEXT_KEY_NAME.to_string(),
                JsonValue::Object(callback),
            );
            Ok(next)
        }
        TurnReplyTo::Hook { token } => {
            let Some(mut channel) = read_subagent_channel(&next) else {
                return Err("Delegated local turn is missing its subagent adapter binding.".into());
            };
            let Some(state) =
                read_subagent_adapter_state(channel.get("state").and_then(JsonValue::as_object))
            else {
                return Err("Delegated local turn is missing its subagent adapter binding.".into());
            };
            let mut next_state = state.extra.clone();
            next_state.insert(
                "parentSessionId".into(),
                JsonValue::String(state.parent_session_id),
            );
            next_state.insert("callId".into(), JsonValue::String(caller.call_id.clone()));
            next_state.insert(
                "parentContinuationToken".into(),
                JsonValue::String(token.clone()),
            );
            next_state.insert(
                "subagentName".into(),
                JsonValue::String(caller.subagent_name.clone()),
            );
            if let Some(task_id) = &caller.task_id {
                next_state.insert("taskId".into(), JsonValue::String(task_id.clone()));
            }
            channel.insert("state".into(), JsonValue::Object(next_state));
            next.insert(
                CHANNEL_CONTEXT_KEY_NAME.to_string(),
                JsonValue::Object(channel),
            );
            Ok(next)
        }
    }
}

fn activity_observer_key_name() -> &'static str {
    "eve.activityObserver"
}

/// eve's `toErrorMessage` over a settled turn's output.
pub fn to_error_message(value: &JsonValue) -> String {
    match value {
        JsonValue::String(text) => text.clone(),
        JsonValue::Object(object) => match object.get("message").and_then(JsonValue::as_str) {
            Some(message) => message.to_string(),
            None => serde_json::to_string(value).unwrap_or_default(),
        },
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}

#[cfg(test)]
mod tests {
    //! Port of `subagents/parent-notification.test.ts`.

    use super::*;
    use serde_json::json;

    fn caller(reply_to: TurnReplyTo) -> TurnCaller {
        TurnCaller {
            activity_observer: None,
            call_id: "call-1".into(),
            subagent_name: "writer".into(),
            task_id: None,
            reply_to,
        }
    }

    fn object(value: JsonValue) -> JsonObject {
        value.as_object().cloned().expect("object")
    }

    fn subagent_context() -> JsonObject {
        object(json!({
            CHANNEL_CONTEXT_KEY_NAME: {
                "kind": "subagent",
                "state": {
                    "callId": "call-1",
                    "parentContinuationToken": "parent-token",
                    "parentSessionId": "parent",
                    "subagentName": "writer",
                },
            }
        }))
    }

    #[test]
    fn a_root_session_resolves_no_initial_caller() {
        assert_eq!(
            resolve_initial_turn_caller(&JsonObject::new()).unwrap(),
            None
        );
        assert_eq!(
            resolve_initial_turn_caller(&object(
                json!({ CHANNEL_CONTEXT_KEY_NAME: {"kind": "http"} })
            ))
            .unwrap(),
            None
        );
    }

    #[test]
    fn a_local_child_resolves_its_hook_caller() {
        let resolved = resolve_initial_turn_caller(&subagent_context())
            .unwrap()
            .expect("caller");
        assert_eq!(resolved.call_id, "call-1");
        assert_eq!(resolved.subagent_name, "writer");
        assert_eq!(
            resolved.reply_to,
            TurnReplyTo::Hook {
                token: "parent-token".into()
            }
        );
    }

    #[test]
    fn a_callback_child_resolves_its_callback_caller_and_task_id() {
        let context = object(json!({
            SESSION_CALLBACK_CONTEXT_KEY_NAME: {
                "callId": "call-9",
                "subagentName": "remote",
                "taskId": "task_1",
                "token": "cb-token",
                "url": "https://parent.example/eve/v1/callback/cb-token",
            }
        }));
        let resolved = resolve_initial_turn_caller(&context)
            .unwrap()
            .expect("caller");
        assert_eq!(resolved.task_id.as_deref(), Some("task_1"));
        assert_eq!(
            resolved.reply_to,
            TurnReplyTo::Callback {
                token: "cb-token".into(),
                url: "https://parent.example/eve/v1/callback/cb-token".into(),
            }
        );
    }

    #[test]
    fn an_invalid_serialized_callback_is_rejected() {
        let context = object(json!({ SESSION_CALLBACK_CONTEXT_KEY_NAME: {"callId": 7} }));
        assert_eq!(
            resolve_initial_turn_caller(&context),
            Err("Serialized session callback is invalid.".into())
        );
    }

    #[test]
    fn binding_a_hook_caller_rewrites_the_adapter_state() {
        let bound = bind_turn_caller_context(
            &caller(TurnReplyTo::Hook {
                token: "next-parent".into(),
            }),
            subagent_context(),
        )
        .expect("bound");
        let state = bound[CHANNEL_CONTEXT_KEY_NAME]["state"].clone();
        assert_eq!(state["parentContinuationToken"], json!("next-parent"));
        assert_eq!(state["callId"], json!("call-1"));
        assert_eq!(state["parentSessionId"], json!("parent"));
        assert_eq!(state.get("taskId"), None);
    }

    #[test]
    fn binding_a_hook_caller_without_an_adapter_is_rejected() {
        assert_eq!(
            bind_turn_caller_context(
                &caller(TurnReplyTo::Hook {
                    token: "next".into()
                }),
                JsonObject::new(),
            ),
            Err("Delegated local turn is missing its subagent adapter binding.".into())
        );
    }

    #[test]
    fn binding_a_callback_caller_writes_the_session_callback() {
        let mut caller = caller(TurnReplyTo::Callback {
            token: "cb".into(),
            url: "https://parent.example/eve/v1/callback/cb".into(),
        });
        caller.task_id = Some("task_2".into());
        let bound = bind_turn_caller_context(&caller, JsonObject::new()).expect("bound");
        assert_eq!(
            bound[SESSION_CALLBACK_CONTEXT_KEY_NAME],
            json!({
                "callId": "call-1",
                "subagentName": "writer",
                "token": "cb",
                "url": "https://parent.example/eve/v1/callback/cb",
                "taskId": "task_2",
            })
        );
    }

    #[test]
    fn a_settled_success_carries_its_lifecycle() {
        let result = create_settled_turn_result(
            &caller(TurnReplyTo::Hook { token: "t".into() }),
            TurnLifecycle::Parked,
            &SettledTurnNotification {
                output: json!("done"),
                is_error: false,
                usage: None,
            },
        );
        assert!(matches!(result.outcome, AgentTurnOutcome::Parked { .. }));
        assert_eq!(result.output, json!("done"));
        assert_eq!(result.is_error, None);
    }

    #[test]
    fn a_settled_failure_is_projected_into_the_closed_error_shape() {
        let result = create_settled_turn_result(
            &caller(TurnReplyTo::Hook { token: "t".into() }),
            TurnLifecycle::Terminal,
            &SettledTurnNotification {
                output: json!("boom"),
                is_error: true,
                usage: None,
            },
        );
        assert_eq!(result.is_error, Some(true));
        assert_eq!(
            result.output,
            json!({"code": SUBAGENT_EXECUTION_FAILED, "message": "boom"})
        );
        assert!(matches!(
            result.outcome,
            AgentTurnOutcome::Terminal {
                result: AgentTurnResult::Failed { .. },
                ..
            }
        ));
    }

    #[test]
    fn a_cancelled_task_caller_gets_a_parked_cancelled_outcome() {
        let result = create_cancelled_task_caller_result(
            &caller(TurnReplyTo::Hook { token: "t".into() }),
            None,
        );
        assert!(matches!(
            result.outcome,
            AgentTurnOutcome::Parked {
                result: AgentTurnResult::Cancelled,
                ..
            }
        ));
        assert_eq!(result.is_error, Some(true));
    }

    #[test]
    fn a_turn_callback_body_discriminates_on_error() {
        let ok = create_settled_turn_result(
            &caller(TurnReplyTo::Hook { token: "t".into() }),
            TurnLifecycle::Parked,
            &SettledTurnNotification {
                output: json!("done"),
                is_error: false,
                usage: None,
            },
        );
        assert_eq!(
            settled_turn_callback_body(&ok, "child-1")["kind"],
            json!("turn.completed")
        );
        let failed = create_settled_turn_result(
            &caller(TurnReplyTo::Hook { token: "t".into() }),
            TurnLifecycle::Terminal,
            &SettledTurnNotification {
                output: json!("boom"),
                is_error: true,
                usage: None,
            },
        );
        assert_eq!(
            settled_turn_callback_body(&failed, "child-1")["kind"],
            json!("turn.failed")
        );
    }

    #[test]
    fn delegated_usage_replaces_the_outcome_delta() {
        let usage = TokenUsage {
            cache_read_tokens: 1,
            cache_write_tokens: 2,
            cost_usd: None,
            input_tokens: 3,
            output_tokens: 4,
        };
        let result = create_settled_turn_result(
            &caller(TurnReplyTo::Hook { token: "t".into() }),
            TurnLifecycle::Terminal,
            &SettledTurnNotification::default(),
        );
        let folded = with_delegated_usage(&result, Some(&usage));
        assert_eq!(folded.outcome.usage_delta(), &usage);
        assert_eq!(folded.usage, Some(usage.clone()));
        assert_eq!(with_delegated_usage(&result, None), result);
    }

    #[test]
    fn a_parent_continuation_token_is_read_only_from_a_subagent_adapter() {
        assert_eq!(
            read_parent_continuation_token(&subagent_context()).as_deref(),
            Some("parent-token")
        );
        assert_eq!(read_parent_continuation_token(&JsonObject::new()), None);
    }
}
