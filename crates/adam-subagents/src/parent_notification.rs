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
    /// Usage since the previous caller settlement, including any intervening yielded turns.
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

/// The bounded registration-race window for a settled remote reply.
pub const NOT_PENDING_RETRY_DELAYS_MS: [u64; 5] = [250, 500, 1_000, 2_000, 4_000];

/// Posts one settled turn; a documented no-longer-pending acknowledgement preserves the child
/// after the bounded registration window. Other failures retain the durable step's retry policy.
pub async fn post_turn_callback(
    http: &dyn crate::http::RemoteHttp,
    url: &str,
    result: &SubagentChildResult,
    session_id: &str,
) -> Result<(), String> {
    let body = settled_turn_callback_body(result, session_id);
    let mut delays = NOT_PENDING_RETRY_DELAYS_MS.into_iter();
    loop {
        let response = crate::callback_step::send_session_callback_request(http, url, &body, true)
            .await
            .map_err(|error| error.to_string())?;
        if response.ok() {
            return Ok(());
        }
        if !crate::callback_step::is_callback_not_pending(&response) {
            return Err(format!(
                "Turn callback failed with HTTP {}.",
                response.status
            ));
        }
        let Some(delay) = delays.next() else {
            tracing::warn!(
                call_id = %result.call_id,
                child_session_id = %session_id,
                kind = body.get("kind").and_then(JsonValue::as_str),
                "turn caller no longer waits for this result"
            );
            return Ok(());
        };
        // This runs inside the existing journaled notification step, never a workflow body.
        #[allow(clippy::disallowed_methods)]
        tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
    }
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
    adam_protocol::errors::json_error_message(value)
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

    // ---- eve cases, one per `it` (`subagents/parent-notification.test.ts`) ----
    //
    // eve drives the steps and spies on `resumeHook`/`fetch`; adam's steps are thin wrappers
    // (`SubagentChildRuntime::{notify_delegated_parent, notify_turn_caller, deliver_settled_result}`)
    // over these pure projections, so each case asserts the exact hook payload or callback body
    // the step sends.

    fn usage_json() -> JsonValue {
        json!({ "cacheReadTokens": 10, "cacheWriteTokens": 5, "inputTokens": 100, "outputTokens": 50 })
    }

    fn zero_usage_json() -> JsonValue {
        json!({ "cacheReadTokens": 0, "cacheWriteTokens": 0, "inputTokens": 0, "outputTokens": 0 })
    }

    fn usage_value() -> TokenUsage {
        serde_json::from_value(usage_json()).expect("usage")
    }

    /// The `runtime-action-result` hook payload a step resumes its caller with.
    fn hook_payload(result: SubagentChildResult) -> JsonValue {
        serde_json::to_value(adam_protocol::HookPayload::RuntimeActionResult(
            adam_protocol::RuntimeActionResultHookPayload {
                kind: Default::default(),
                results: vec![adam_protocol::RuntimeActionResult::SubagentResult(
                    adam_protocol::SubagentResult::Child(result),
                )],
            },
        ))
        .expect("serializes")
    }

    fn research_context(adapter_state: JsonValue) -> JsonObject {
        let mut state = json!({
            "callId": "call-1",
            "parentContinuationToken": "parent-tok",
            "parentSessionId": "parent-session",
            "subagentName": "research",
        });
        for (key, value) in adapter_state.as_object().cloned().unwrap_or_default() {
            state[key] = value;
        }
        object(json!({
            CHANNEL_CONTEXT_KEY_NAME: { "kind": "subagent", "state": state },
            "eve.sessionId": "child-session",
        }))
    }

    fn success_result() -> SubagentChildResult {
        serde_json::from_value(json!({
            "callId": "call-1",
            "kind": "subagent-result",
            "origin": "child",
            "outcome": {
                "kind": "terminal",
                "result": { "kind": "succeeded", "output": "done" },
                "usageDelta": zero_usage_json(),
            },
            "output": "done",
            "subagentName": "research",
        }))
        .expect("result")
    }

    fn hook_caller(call_id: &str, token: &str) -> TurnCaller {
        serde_json::from_value(json!({
            "callId": call_id,
            "replyTo": { "kind": "hook", "token": token },
            "subagentName": "research",
        }))
        .expect("caller")
    }

    /// `with_delegated_usage` folds usage into a success result's outcome delta. `parent_result.rs`
    /// has no dedicated eve test file (`subagents/parent-result.ts` is untested directly in eve);
    /// this is an adam-only unit test, not a citation of an eve `it()` title.
    #[test]
    fn attaches_usage_to_a_success_result_and_folds_it_into_the_outcome_delta() {
        let context = research_context(json!({}));
        assert_eq!(
            read_parent_continuation_token(&context).as_deref(),
            Some("parent-tok")
        );
        let result =
            crate::parent_result::create_delegated_subagent_success_result(&context, json!("done"))
                .expect("a delegated child");
        assert_eq!(
            hook_payload(with_delegated_usage(&result, Some(&usage_value()))),
            json!({
                "kind": "runtime-action-result",
                "results": [{
                    "callId": "call-1",
                    "kind": "subagent-result",
                    "origin": "child",
                    "outcome": {
                        "kind": "terminal",
                        "result": { "kind": "succeeded", "output": "done" },
                        "usageDelta": usage_json(),
                    },
                    "output": "done",
                    "subagentName": "research",
                    "usage": usage_json(),
                }],
            })
        );
    }

    /// `with_delegated_usage` is a no-op when no usage is provided. Adam-only, see the note above
    /// `attaches_usage_to_a_success_result_and_folds_it_into_the_outcome_delta`.
    #[test]
    fn omits_usage_when_none_is_provided() {
        let result = crate::parent_result::create_delegated_subagent_success_result(
            &research_context(json!({})),
            json!("done"),
        )
        .expect("a delegated child");
        assert_eq!(
            hook_payload(with_delegated_usage(&result, None)),
            hook_payload(success_result())
        );
    }

    /// `with_delegated_usage` folds usage into an error result's outcome delta. Adam-only, see the
    /// note above `attaches_usage_to_a_success_result_and_folds_it_into_the_outcome_delta`.
    #[test]
    fn attaches_usage_to_error_results() {
        let result = crate::parent_result::create_delegated_subagent_error_result(
            &research_context(json!({})),
            "boom",
        )
        .expect("a delegated child");
        let error = json!({ "code": "SUBAGENT_EXECUTION_FAILED", "message": "boom" });
        assert_eq!(
            hook_payload(with_delegated_usage(&result, Some(&usage_value()))),
            json!({
                "kind": "runtime-action-result",
                "results": [{
                    "callId": "call-1",
                    "isError": true,
                    "kind": "subagent-result",
                    "origin": "child",
                    "outcome": {
                        "kind": "terminal",
                        "result": { "error": error, "kind": "failed" },
                        "usageDelta": usage_json(),
                    },
                    "output": error,
                    "subagentName": "research",
                    "usage": usage_json(),
                }],
            })
        );
    }

    /// eve: "is a no-op when the conversation has no turn caller".
    #[test]
    fn is_a_no_op_when_the_conversation_has_no_turn_caller() {
        let context = object(json!({ "eve.sessionId": "root-session" }));
        assert_eq!(resolve_initial_turn_caller(&context), Ok(None));
    }

    /// eve: "restores task ownership from a local adapter with an opaque reply hook".
    #[test]
    fn restores_task_ownership_from_a_local_adapter_with_an_opaque_reply_hook() {
        let caller = resolve_initial_turn_caller(&research_context(json!({
            "parentContinuationToken": "invocation-reply-hook",
            "taskId": "task-1",
        })))
        .expect("resolves")
        .expect("a caller");
        assert_eq!(
            serde_json::to_value(caller).unwrap(),
            json!({
                "callId": "call-1",
                "replyTo": { "kind": "hook", "token": "invocation-reply-hook" },
                "subagentName": "research",
                "taskId": "task-1",
            })
        );
    }

    /// eve: "uses the adapter state for the child's first settled turn".
    #[test]
    fn uses_the_adapter_state_for_the_child_s_first_settled_turn() {
        let caller = resolve_initial_turn_caller(&research_context(json!({})))
            .expect("resolves")
            .expect("a caller");
        assert_eq!(
            serde_json::to_value(&caller.reply_to).unwrap(),
            json!({ "kind": "hook", "token": "parent-tok" })
        );
        let result = create_settled_turn_result(
            &caller,
            TurnLifecycle::Parked,
            &SettledTurnNotification {
                output: json!("first answer"),
                is_error: false,
                usage: Some(usage_value()),
            },
        );
        assert_eq!(
            hook_payload(result),
            json!({
                "kind": "runtime-action-result",
                "results": [{
                    "callId": "call-1",
                    "kind": "subagent-result",
                    "origin": "child",
                    "outcome": {
                        "kind": "parked",
                        "result": { "kind": "succeeded", "output": "first answer" },
                        "usageDelta": usage_json(),
                    },
                    "output": "first answer",
                    "subagentName": "research",
                    "usage": usage_json(),
                }],
            })
        );
    }

    /// eve: "notifies the caller of a continued turn with a zero usage delta".
    #[test]
    fn notifies_the_caller_of_a_continued_turn_with_a_zero_usage_delta() {
        let result = create_settled_turn_result(
            &hook_caller("call-2", "parent-turn-2"),
            TurnLifecycle::Parked,
            &SettledTurnNotification {
                output: json!("follow-up answer"),
                is_error: false,
                usage: None,
            },
        );
        assert_eq!(
            hook_payload(result),
            json!({
                "kind": "runtime-action-result",
                "results": [{
                    "callId": "call-2",
                    "kind": "subagent-result",
                    "origin": "child",
                    "outcome": {
                        "kind": "parked",
                        "result": { "kind": "succeeded", "output": "follow-up answer" },
                        "usageDelta": zero_usage_json(),
                    },
                    "output": "follow-up answer",
                    "subagentName": "research",
                }],
            })
        );
    }

    /// eve: "reports a parked failure as a parked outcome carrying the usage delta".
    #[test]
    fn reports_a_parked_failure_as_a_parked_outcome_carrying_the_usage_delta() {
        let message = "The agent could not produce a result matching the requested schema.";
        let result = create_settled_turn_result(
            &hook_caller("call-2", "parent-turn-2"),
            TurnLifecycle::Parked,
            &SettledTurnNotification {
                output: json!(message),
                is_error: true,
                usage: Some(usage_value()),
            },
        );
        let error = json!({ "code": "SUBAGENT_EXECUTION_FAILED", "message": message });
        assert_eq!(
            hook_payload(result),
            json!({
                "kind": "runtime-action-result",
                "results": [{
                    "callId": "call-2",
                    "isError": true,
                    "kind": "subagent-result",
                    "origin": "child",
                    "outcome": {
                        "kind": "parked",
                        "result": { "error": error, "kind": "failed" },
                        "usageDelta": usage_json(),
                    },
                    "output": error,
                    "subagentName": "research",
                }],
            })
        );
    }

    /// eve: "marks a crash-path notification terminal" (eve's `new Error(...)` output is the
    /// error's message on adam's JSON wire).
    #[test]
    fn marks_a_crash_path_notification_terminal() {
        let result = create_settled_turn_result(
            &hook_caller("call-3", "parent-turn-3"),
            TurnLifecycle::Terminal,
            &SettledTurnNotification {
                output: json!({ "message": "session owner crashed" }),
                is_error: true,
                usage: None,
            },
        );
        let error =
            json!({ "code": "SUBAGENT_EXECUTION_FAILED", "message": "session owner crashed" });
        assert_eq!(
            hook_payload(result),
            json!({
                "kind": "runtime-action-result",
                "results": [{
                    "callId": "call-3",
                    "isError": true,
                    "kind": "subagent-result",
                    "origin": "child",
                    "outcome": {
                        "kind": "terminal",
                        "result": { "error": error, "kind": "failed" },
                        "usageDelta": zero_usage_json(),
                    },
                    "output": error,
                    "subagentName": "research",
                }],
            })
        );
    }

    /// eve: "posts a settled turn with its outcome to the remote callback".
    #[test]
    fn posts_a_settled_turn_with_its_outcome_to_the_remote_callback() {
        let context = object(json!({
            "eve.sessionCallback": {
                "callId": "call-remote",
                "subagentName": "remote",
                "token": "parent-turn",
                "url": "https://caller.example/eve/v1/callback/parent-turn",
            },
            "eve.sessionId": "remote-session",
        }));
        let caller = resolve_initial_turn_caller(&context)
            .expect("resolves")
            .expect("a caller");
        assert_eq!(
            serde_json::to_value(&caller.reply_to).unwrap(),
            json!({
                "kind": "callback",
                "token": "parent-turn",
                "url": "https://caller.example/eve/v1/callback/parent-turn",
            })
        );
        let result = create_settled_turn_result(
            &caller,
            TurnLifecycle::Parked,
            &SettledTurnNotification {
                output: json!("remote answer"),
                is_error: false,
                usage: None,
            },
        );
        assert_eq!(
            settled_turn_callback_body(&result, "remote-session"),
            json!({
                "callId": "call-remote",
                "kind": "turn.completed",
                "outcome": {
                    "kind": "parked",
                    "result": { "kind": "succeeded", "output": "remote answer" },
                    "usageDelta": zero_usage_json(),
                },
                "output": "remote answer",
                "sessionId": "remote-session",
                "subagentName": "remote",
            })
        );
    }

    /// eve: "posts a failed turn with its outcome to a remote callback".
    #[test]
    fn posts_a_failed_turn_with_its_outcome_to_a_remote_callback() {
        let caller: TurnCaller = serde_json::from_value(json!({
            "callId": "call-remote",
            "replyTo": {
                "kind": "callback",
                "token": "parent-turn",
                "url": "https://caller.example/eve/v1/callback/parent-turn",
            },
            "subagentName": "remote",
        }))
        .expect("caller");
        let result = create_settled_turn_result(
            &caller,
            TurnLifecycle::Terminal,
            &SettledTurnNotification {
                output: json!({ "message": "remote failed" }),
                is_error: true,
                usage: Some(usage_value()),
            },
        );
        let error = json!({ "code": "SUBAGENT_EXECUTION_FAILED", "message": "remote failed" });
        assert_eq!(
            settled_turn_callback_body(&result, "remote-session"),
            json!({
                "callId": "call-remote",
                "error": error,
                "kind": "turn.failed",
                "outcome": {
                    "kind": "terminal",
                    "result": { "error": error, "kind": "failed" },
                    "usageDelta": usage_json(),
                },
                "sessionId": "remote-session",
                "subagentName": "remote",
            })
        );
    }

    /// eve: "rebinds local adapter forwarding to a non-task continuation caller".
    #[test]
    fn rebinds_local_adapter_forwarding_to_a_non_task_continuation_caller() {
        let context = object(json!({
            CHANNEL_CONTEXT_KEY_NAME: {
                "kind": "subagent",
                "state": {
                    "callId": "call-old",
                    "parentContinuationToken": "turn-old",
                    "parentSessionId": "parent",
                    "subagentName": "research",
                    "taskId": "task-old",
                },
            },
        }));
        let bound =
            bind_turn_caller_context(&hook_caller("call-new", "turn-new"), context).expect("binds");
        assert_eq!(
            JsonValue::Object(bound),
            json!({
                CHANNEL_CONTEXT_KEY_NAME: {
                    "kind": "subagent",
                    "state": {
                        "callId": "call-new",
                        "parentContinuationToken": "turn-new",
                        "parentSessionId": "parent",
                        "subagentName": "research",
                    },
                },
            })
        );
    }

    fn callback_caller(token: &str, task_id: Option<&str>) -> TurnCaller {
        let mut caller = json!({
            "callId": "call-new",
            "replyTo": {
                "kind": "callback",
                "token": token,
                "url": format!("https://parent.example/eve/v1/callback/{token}"),
            },
            "subagentName": "research",
        });
        if let Some(task_id) = task_id {
            caller["taskId"] = json!(task_id);
        }
        serde_json::from_value(caller).expect("caller")
    }

    /// eve: "rebinds remote callback forwarding to a non-task continuation caller".
    #[test]
    fn rebinds_remote_callback_forwarding_to_a_non_task_continuation_caller() {
        let bound = bind_turn_caller_context(&callback_caller("turn-new", None), JsonObject::new())
            .expect("binds");
        assert_eq!(
            JsonValue::Object(bound),
            json!({
                "eve.sessionCallback": {
                    "callId": "call-new",
                    "subagentName": "research",
                    "token": "turn-new",
                    "url": "https://parent.example/eve/v1/callback/turn-new",
                },
            })
        );
    }

    /// eve: "rebinds local adapter forwarding to the current task".
    #[test]
    fn rebinds_local_adapter_forwarding_to_the_current_task() {
        let context = object(json!({
            CHANNEL_CONTEXT_KEY_NAME: {
                "kind": "subagent",
                "state": {
                    "callId": "call-old",
                    "parentContinuationToken": "task-old",
                    "parentSessionId": "parent",
                    "subagentName": "research",
                },
            },
        }));
        let mut caller = hook_caller("call-new", "task-new");
        caller.task_id = Some("task-new".into());
        let bound = bind_turn_caller_context(&caller, context).expect("binds");
        let state = &bound[CHANNEL_CONTEXT_KEY_NAME]["state"];
        assert_eq!(state["callId"], "call-new");
        assert_eq!(state["parentContinuationToken"], "task-new");
        assert_eq!(state["taskId"], "task-new");
    }

    /// eve: "rebinds remote callback forwarding to the current task".
    #[test]
    fn rebinds_remote_callback_forwarding_to_the_current_task() {
        let bound = bind_turn_caller_context(
            &callback_caller("task-new", Some("task-new")),
            JsonObject::new(),
        )
        .expect("binds");
        assert_eq!(
            JsonValue::Object(bound),
            json!({
                "eve.sessionCallback": {
                    "callId": "call-new",
                    "subagentName": "research",
                    "taskId": "task-new",
                    "token": "task-new",
                    "url": "https://parent.example/eve/v1/callback/task-new",
                },
            })
        );
    }
}

#[cfg(test)]
#[path = "settled_callback_tests.rs"]
mod settled_callback_tests;
