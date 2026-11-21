//! The child→parent callback route, `POST /eve/v1/callback/:token` (`subagents/callback-route.ts`).
//!
//! The callback token addresses its persisted invocation-reply hook. Terminal results bind by
//! `callId`; their optional `sessionId` remains informational. Current interaction callbacks
//! retain exact child/call/source coordinates for the owning runtime to verify before projection.

use std::sync::Arc;

use adam_channel::http::{ChannelRequest, ChannelResponse, json_error};
use adam_channel::routes::{RouteHandler, RouteHandlerArgs, route_handler};
use adam_protocol::{
    AgentTurnOutcome, AgentTurnResult, HookPayload, JsonValue, RuntimeActionResult,
    RuntimeActionResultHookPayload, SubagentAuthorizationEvent,
    SubagentAuthorizationEventHookPayload, SubagentChildResult, SubagentInputRequestEvent,
    SubagentInputRequestHookPayload, SubagentResult, TokenUsage, is_input_request,
};
use adam_tasks::inbox_token::read_task_id_from_inbox_token;
use adam_workflow::{Engine, HookPurpose, WorldError};
use http::StatusCode;

use crate::agent_handle_errors::REMOTE_AGENT_FAILED;

const ZERO_TOKEN_USAGE: TokenUsage = TokenUsage {
    cache_read_tokens: 0,
    cache_write_tokens: 0,
    cost_usd: None,
    input_tokens: 0,
    output_tokens: 0,
};

/// What one accepted callback body asks the parent to do.
#[derive(Clone, Debug, PartialEq)]
pub enum SessionCallbackEffect {
    /// Resume the callback token's hook with this payload.
    ResumeHook(HookPayload),
}

/// Rejection of one callback body, already projected onto its HTTP response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionCallbackRejection {
    pub status: u16,
    pub message: &'static str,
}

impl SessionCallbackRejection {
    fn new(status: u16, message: &'static str) -> Self {
        SessionCallbackRejection { status, message }
    }
    pub fn into_response(self) -> ChannelResponse {
        json_error(
            StatusCode::from_u16(self.status).unwrap_or(StatusCode::BAD_REQUEST),
            self.message,
        )
    }
}

/// Projects one callback body onto the effect its token's owner must apply.
pub fn project_session_callback(
    token: &str,
    body: &JsonValue,
) -> Result<SessionCallbackEffect, SessionCallbackRejection> {
    if token.is_empty() {
        return Err(SessionCallbackRejection::new(
            400,
            "Missing callback token.",
        ));
    }
    if !body.is_object() {
        return Err(SessionCallbackRejection::new(
            400,
            "Expected a JSON object.",
        ));
    }
    let kind = body.get("kind").and_then(JsonValue::as_str).unwrap_or("");

    if kind == "subagent-interaction" {
        return project_interaction_callback(body).map(SessionCallbackEffect::ResumeHook);
    }
    if kind == "task.input-requested" || kind == "task.authorization" {
        return project_task_event(token, kind, body).map(SessionCallbackEffect::ResumeHook);
    }
    if kind == "turn.started" {
        return Err(reject_direct_task_turn_started(token, body));
    }

    project_session_callback_result(body).map(|result| {
        SessionCallbackEffect::ResumeHook(HookPayload::RuntimeActionResult(
            RuntimeActionResultHookPayload {
                kind: Default::default(),
                results: vec![RuntimeActionResult::SubagentResult(SubagentResult::Child(
                    result,
                ))],
            },
        ))
    })
}

fn project_interaction_callback(body: &JsonValue) -> Result<HookPayload, SessionCallbackRejection> {
    let invalid = SessionCallbackRejection::new(400, "Invalid session interaction callback.");
    let payload: adam_protocol::SubagentInteractionHookPayload =
        serde_json::from_value(body.clone()).map_err(|_| invalid.clone())?;
    if !payload.is_valid() {
        return Err(invalid);
    }
    Ok(HookPayload::SubagentInteraction(payload))
}

fn project_task_event(
    token: &str,
    kind: &str,
    body: &JsonValue,
) -> Result<HookPayload, SessionCallbackRejection> {
    let invalid = SessionCallbackRejection::new(400, "Invalid task event callback.");
    let object = body.as_object().ok_or(invalid.clone())?;
    let string = |key: &str| {
        object
            .get(key)
            .and_then(JsonValue::as_str)
            .map(str::to_string)
    };
    let (Some(call_id), Some(child_session_id), Some(subagent_name), Some(task_id)) = (
        string("callId"),
        string("childSessionId"),
        string("subagentName"),
        string("taskId"),
    ) else {
        return Err(invalid);
    };
    let child_continuation_token = string("childContinuationToken").ok_or(invalid.clone())?;
    let event = object.get("event").ok_or(invalid.clone())?;

    if read_task_id_from_inbox_token(token).is_some() {
        if read_task_id_from_inbox_token(token) != Some(task_id.as_str()) {
            return Err(SessionCallbackRejection::new(
                403,
                "Task callback token mismatch.",
            ));
        }
        return Err(SessionCallbackRejection::new(
            410,
            "Direct subagent task events are no longer accepted.",
        ));
    }

    if kind == "task.input-requested" {
        let requests = event
            .get("requests")
            .and_then(JsonValue::as_array)
            .filter(|requests| !requests.is_empty() && requests.iter().all(is_input_request))
            .ok_or(invalid.clone())?;
        let parsed_event = SubagentInputRequestEvent {
            requests: serde_json::from_value(JsonValue::Array(requests.clone()))
                .map_err(|_| invalid.clone())?,
            sequence: event
                .get("sequence")
                .and_then(JsonValue::as_u64)
                .ok_or(invalid.clone())?,
            step_index: event
                .get("stepIndex")
                .and_then(JsonValue::as_u64)
                .ok_or(invalid.clone())?,
            turn_id: event
                .get("turnId")
                .and_then(JsonValue::as_str)
                .ok_or(invalid.clone())?
                .to_string(),
        };
        return Ok(HookPayload::SubagentInputRequest(
            SubagentInputRequestHookPayload {
                input_source: None,
                call_id,
                child_continuation_token,
                child_session_id,
                child_session_inbox: None,
                event: parsed_event,
                kind: Default::default(),
                subagent_name,
            },
        ));
    }

    let event: SubagentAuthorizationEvent =
        serde_json::from_value(event.clone()).map_err(|_| invalid.clone())?;
    Ok(HookPayload::SubagentAuthorizationEvent(
        SubagentAuthorizationEventHookPayload {
            input_source: None,
            call_id,
            child_session_id,
            event,
            kind: Default::default(),
            subagent_name,
        },
    ))
}

fn reject_direct_task_turn_started(token: &str, body: &JsonValue) -> SessionCallbackRejection {
    let non_empty = |key: &str| {
        body.get(key)
            .and_then(JsonValue::as_str)
            .filter(|value| !value.is_empty())
    };
    let (Some(_), Some(task_id), Some(_)) = (
        non_empty("sessionId"),
        non_empty("taskId"),
        non_empty("turnId"),
    ) else {
        return SessionCallbackRejection::new(400, "Invalid task turn-start callback.");
    };
    if read_task_id_from_inbox_token(token) != Some(task_id) {
        return SessionCallbackRejection::new(403, "Task callback token mismatch.");
    }
    SessionCallbackRejection::new(
        410,
        "Direct subagent task turn callbacks are no longer accepted.",
    )
}

/// Projects one terminal callback body onto the subagent result it settles.
pub fn project_session_callback_result(
    body: &JsonValue,
) -> Result<SubagentChildResult, SessionCallbackRejection> {
    let unsupported = SessionCallbackRejection::new(400, "Unsupported callback kind.");
    let invalid = SessionCallbackRejection::new(400, "Invalid session result callback.");
    let object = body.as_object().ok_or(unsupported.clone())?;
    let kind = object.get("kind").and_then(JsonValue::as_str).unwrap_or("");
    if !matches!(
        kind,
        "session.completed" | "session.failed" | "turn.completed" | "turn.failed"
    ) {
        return Err(unsupported);
    }
    let non_empty = |key: &str| {
        object
            .get(key)
            .and_then(JsonValue::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    };
    let (Some(call_id), Some(subagent_name)) = (non_empty("callId"), non_empty("subagentName"))
    else {
        return Err(invalid);
    };

    // Task-session terminal callbacks carry no outcome envelope on the wire; this boundary
    // synthesizes the terminal verdict (a task session always ends with its result) so the parent
    // settles from an explicit outcome.
    match kind {
        "session.completed" => {
            let output = object
                .get("output")
                .cloned()
                .unwrap_or(JsonValue::String(String::new()));
            let usage = parse_callback_usage(object.get("usage"));
            Ok(SubagentChildResult {
                background_task: None,
                call_id,
                is_error: None,
                kind: Default::default(),
                origin: Default::default(),
                outcome: AgentTurnOutcome::Terminal {
                    result: AgentTurnResult::Succeeded {
                        output: output.clone(),
                    },
                    usage_delta: usage.clone().unwrap_or(ZERO_TOKEN_USAGE),
                },
                output,
                subagent_name,
                usage,
            })
        }
        "session.failed" => {
            let error = object.get("error").cloned().unwrap_or_else(|| {
                serde_json::json!({
                    "code": REMOTE_AGENT_FAILED,
                    "message": "Remote agent failed.",
                })
            });
            let usage = parse_callback_usage(object.get("usage"));
            Ok(SubagentChildResult {
                background_task: None,
                call_id,
                is_error: Some(true),
                kind: Default::default(),
                origin: Default::default(),
                outcome: AgentTurnOutcome::Terminal {
                    result: AgentTurnResult::Failed {
                        error: error.clone(),
                    },
                    usage_delta: usage.clone().unwrap_or(ZERO_TOKEN_USAGE),
                },
                output: error,
                subagent_name,
                usage,
            })
        }
        "turn.completed" => {
            // A turn callback that cannot state its lifecycle is rejected rather than guessed at.
            let outcome: AgentTurnOutcome =
                serde_json::from_value(object.get("outcome").cloned().unwrap_or(JsonValue::Null))
                    .map_err(|_| invalid.clone())?;
            let usage = outcome.usage_delta().clone();
            Ok(SubagentChildResult {
                background_task: None,
                call_id,
                is_error: None,
                kind: Default::default(),
                origin: Default::default(),
                outcome,
                output: object
                    .get("output")
                    .cloned()
                    .unwrap_or(JsonValue::String(String::new())),
                subagent_name,
                // Per-result usage projection (usage spans); the parent folds
                // `outcome.usageDelta`, never this field, when an outcome is present.
                usage: Some(usage),
            })
        }
        _ => {
            let outcome: AgentTurnOutcome =
                serde_json::from_value(object.get("outcome").cloned().unwrap_or(JsonValue::Null))
                    .map_err(|_| invalid.clone())?;
            let error = object.get("error").cloned().ok_or(invalid)?;
            Ok(SubagentChildResult {
                background_task: None,
                call_id,
                is_error: Some(true),
                kind: Default::default(),
                origin: Default::default(),
                outcome,
                output: error,
                subagent_name,
                usage: None,
            })
        }
    }
}

/// `TokenUsage` arrives from a remote callee that may run a different eve version, so it is
/// validated independently and dropped — never rejected — when malformed. The rest of the
/// callback still resumes the parent.
fn parse_callback_usage(value: Option<&JsonValue>) -> Option<TokenUsage> {
    serde_json::from_value(value?.clone()).ok()
}

/// The live `POST /eve/v1/callback/:token` handler the host mounts.
pub fn session_callback_route_handler(engine: Arc<Engine>) -> RouteHandler {
    route_handler(move |request: ChannelRequest, args: RouteHandlerArgs| {
        let engine = engine.clone();
        async move { Ok(handle_session_callback_request(&engine, &request, &args).await) }
    })
}

/// Handles one callback request end to end.
pub async fn handle_session_callback_request(
    engine: &Engine,
    request: &ChannelRequest,
    args: &RouteHandlerArgs,
) -> ChannelResponse {
    let token = args.params.get("token").cloned().unwrap_or_default();
    if token.is_empty() {
        return json_error(StatusCode::BAD_REQUEST, "Missing callback token.");
    }
    let Ok(body) = serde_json::from_slice::<JsonValue>(&request.body) else {
        return json_error(StatusCode::BAD_REQUEST, "Invalid JSON body.");
    };
    match project_session_callback(&token, &body) {
        Err(rejection) => rejection.into_response(),
        Ok(SessionCallbackEffect::ResumeHook(payload)) => {
            let payload = serde_json::to_value(&payload).unwrap_or(JsonValue::Null);
            match resume_callback_hook(engine, &token, payload).await {
                Ok(_) => {
                    ChannelResponse::json(StatusCode::ACCEPTED, &serde_json::json!({ "ok": true }))
                }
                Err(error) if error.is_inactive_target() => ChannelResponse::json(
                    StatusCode::NOT_FOUND,
                    &serde_json::json!({
                        "error": crate::callback_step::REMOTE_CALLBACK_NOT_PENDING_MESSAGE,
                        "code": crate::callback_step::REMOTE_CALLBACK_NOT_PENDING,
                        "ok": false,
                    }),
                ),
                Err(_) => json_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Session callback delivery could not be confirmed.",
                ),
            }
        }
    }
}

// A callback token grants only its persisted invocation-reply purpose. Authored, sign-in,
// session and webhook hooks have different payload and authority contracts.
async fn resume_callback_hook(
    engine: &Engine,
    token: &str,
    payload: JsonValue,
) -> Result<(), WorldError> {
    engine
        .resume_hook_for_purpose(token, payload, &[HookPurpose::RemoteReply])
        .await?;
    Ok(())
}

#[cfg(test)]
#[path = "callback_route_disposition_tests.rs"]
mod disposition_tests;

#[cfg(test)]
#[path = "callback_route_purpose_tests.rs"]
mod purpose_tests;

#[cfg(test)]
mod tests {
    //! Port of `subagents/callback-route.test.ts`.

    use super::*;
    use serde_json::json;

    pub(super) async fn pending_hook(
        is_system: bool,
        is_webhook: bool,
        purpose: Option<HookPurpose>,
        count: usize,
    ) -> (Arc<Engine>, String, String) {
        use adam_workflow::{
            EngineConfig, HookOptions, MemoryStore, StartOptions, WorkflowRegistry, workflow_id,
        };
        let registry = WorkflowRegistry::new();
        let id = workflow_id("adam", "callbackSecurityTest");
        let token = if is_system {
            adam_protocol::inbox::session_inbox_hook_token(
                &adam_protocol::inbox::session_command_hook_token("victim"),
            )
        } else {
            "opaque-invocation-capability".to_string()
        };
        let registered_token = token.clone();
        registry.register_fn(id.clone(), move |ctx, _| {
            let token = registered_token.clone();
            Box::pin(async move {
                let hook = ctx.create_hook(HookOptions {
                    token: Some(token),
                    is_system,
                    is_webhook,
                    purpose,
                    ..Default::default()
                });
                hook.get_conflict().await?;
                let mut messages = Vec::new();
                for _ in 0..count {
                    messages.push(hook.next().await?);
                }
                Ok(if count == 1 {
                    messages.remove(0)
                } else {
                    JsonValue::Array(messages)
                })
            })
        });
        let engine = Engine::new(
            Arc::new(MemoryStore::new()),
            registry,
            EngineConfig {
                park_after: std::time::Duration::ZERO,
                ..EngineConfig::for_deployment("test")
            },
        );
        let run = engine
            .start(&id, JsonValue::Null, StartOptions::default())
            .await
            .unwrap();
        let run_id = run.run_id().to_string();
        engine.execute_once(&run_id).await.unwrap();
        (engine, run_id, token)
    }

    #[tokio::test]
    async fn callback_cannot_resume_a_predictable_system_inbox_or_a_webhook() {
        for (system, webhook) in [(true, false), (false, true)] {
            let (engine, run_id, token) =
                pending_hook(system, webhook, Some(HookPurpose::RemoteReply), 1).await;
            let before = engine.store().list_events(&run_id, 0, 100).await.unwrap();
            assert!(matches!(
                resume_callback_hook(&engine, &token, json!({"forged": true})).await,
                Err(WorldError::HookNotFound(_))
            ));
            let after = engine.store().list_events(&run_id, 0, 100).await.unwrap();
            assert_eq!(
                before, after,
                "a rejected callback must not enqueue a result"
            );
        }
    }

    #[tokio::test]
    async fn callback_capability_still_delivers_to_its_invocation_hook() {
        let (engine, run_id, token) =
            pending_hook(false, false, Some(HookPurpose::RemoteReply), 1).await;
        let payload = json!({"result": "legitimate"});
        resume_callback_hook(&engine, &token, payload.clone())
            .await
            .unwrap();
        engine.execute_once(&run_id).await.unwrap();
        assert_eq!(
            engine.get_run(&run_id).return_value().await.unwrap(),
            payload
        );
    }

    #[test]
    fn current_interactions_parse_without_legacy_coordinates_and_drop_child_sign_in_grants() {
        let body = json!({
            "kind":"subagent-interaction", "callId":"call", "childSessionId":"child", "subagentName":"remote",
            "events":[{"type":"interaction.opened", "data":{
                "interactionId":"sign-in", "subject":{"taskId":"child-task"},
                "request":{"kind":"sign-in", "prompt":"Connect", "signIn":{
                    "name":"connection", "grant":"parent-grant", "waitsOn":"parent-attempt"
                }}
            }}]
        });
        let SessionCallbackEffect::ResumeHook(HookPayload::SubagentInteraction(payload)) =
            project_session_callback("opaque-remote-reply", &body).unwrap()
        else {
            panic!("wrong callback effect")
        };
        assert_eq!(payload.events.len(), 1);
        let saved = serde_json::to_value(payload).unwrap();
        assert!(
            saved["events"][0]["data"]["request"]["signIn"]
                .get("grant")
                .is_none()
        );
        assert!(
            saved["events"][0]["data"]["request"]["signIn"]
                .get("waitsOn")
                .is_none()
        );
        let mut wrong = body;
        wrong["callId"] = json!("");
        assert_eq!(
            project_session_callback("opaque-remote-reply", &wrong)
                .unwrap_err()
                .status,
            400
        );
    }

    fn usage() -> JsonValue {
        json!({"cacheReadTokens": 1, "cacheWriteTokens": 2, "inputTokens": 3, "outputTokens": 4})
    }

    fn outcome(kind: &str) -> JsonValue {
        json!({
            "kind": kind,
            "result": {"kind": "succeeded", "output": "done"},
            "usageDelta": usage(),
        })
    }

    fn expect_result(token: &str, body: &JsonValue) -> SubagentChildResult {
        match project_session_callback(token, body).expect("accepted") {
            SessionCallbackEffect::ResumeHook(HookPayload::RuntimeActionResult(payload)) => {
                match payload.results.into_iter().next().expect("one result") {
                    RuntimeActionResult::SubagentResult(SubagentResult::Child(child)) => child,
                    other => panic!("unexpected result {other:?}"),
                }
            }
            other => panic!("unexpected effect {other:?}"),
        }
    }

    #[test]
    fn rejects_a_missing_token_and_a_non_object_body() {
        assert_eq!(
            project_session_callback("", &json!({})),
            Err(SessionCallbackRejection::new(
                400,
                "Missing callback token."
            ))
        );
        assert_eq!(
            project_session_callback("t", &json!("nope")),
            Err(SessionCallbackRejection::new(
                400,
                "Expected a JSON object."
            ))
        );
    }

    #[test]
    fn rejects_an_unsupported_kind() {
        assert_eq!(
            project_session_callback("t", &json!({"kind": "nope"})),
            Err(SessionCallbackRejection::new(
                400,
                "Unsupported callback kind."
            ))
        );
    }

    #[test]
    fn projects_a_completed_session_into_a_terminal_success() {
        let result = expect_result(
            "t",
            &json!({
                "callId": "call-1", "kind": "session.completed",
                "output": {"answer": 42}, "subagentName": "writer", "usage": usage(),
            }),
        );
        assert_eq!(result.call_id, "call-1");
        assert_eq!(result.output, json!({"answer": 42}));
        assert!(matches!(
            result.outcome,
            AgentTurnOutcome::Terminal {
                result: AgentTurnResult::Succeeded { .. },
                ..
            }
        ));
        assert_eq!(result.outcome.usage_delta().input_tokens, 3);
    }

    #[test]
    fn a_completed_session_without_output_settles_with_an_empty_string() {
        let result = expect_result(
            "t",
            &json!({"callId": "c", "kind": "session.completed", "subagentName": "w"}),
        );
        assert_eq!(result.output, json!(""));
        assert_eq!(result.usage, None);
        assert_eq!(result.outcome.usage_delta(), &ZERO_TOKEN_USAGE);
    }

    #[test]
    fn a_failed_session_without_error_detail_gets_the_fallback_code() {
        let result = expect_result(
            "t",
            &json!({"callId": "c", "kind": "session.failed", "subagentName": "w"}),
        );
        assert_eq!(result.is_error, Some(true));
        assert_eq!(
            result.output,
            json!({"code": REMOTE_AGENT_FAILED, "message": "Remote agent failed."})
        );
    }

    #[test]
    fn a_turn_callback_must_carry_its_outcome_envelope() {
        assert_eq!(
            project_session_callback(
                "t",
                &json!({"callId": "c", "kind": "turn.completed", "subagentName": "w"})
            ),
            Err(SessionCallbackRejection::new(
                400,
                "Invalid session result callback."
            ))
        );
        let result = expect_result(
            "t",
            &json!({
                "callId": "c", "kind": "turn.completed", "outcome": outcome("parked"),
                "output": "done", "subagentName": "w",
            }),
        );
        assert!(matches!(result.outcome, AgentTurnOutcome::Parked { .. }));
        assert_eq!(result.usage.expect("usage").output_tokens, 4);
    }

    #[test]
    fn a_failed_turn_carries_its_error_and_outcome() {
        let result = expect_result(
            "t",
            &json!({
                "callId": "c", "error": {"code": "X", "message": "boom"},
                "kind": "turn.failed",
                "outcome": {"kind": "terminal", "result": {"kind": "failed", "error": "boom"},
                            "usageDelta": usage()},
                "subagentName": "w",
            }),
        );
        assert_eq!(result.is_error, Some(true));
        assert_eq!(result.output, json!({"code": "X", "message": "boom"}));
    }

    #[test]
    fn malformed_usage_is_dropped_not_rejected() {
        let result = expect_result(
            "t",
            &json!({
                "callId": "c", "kind": "session.completed", "output": "ok",
                "subagentName": "w", "usage": "nope",
            }),
        );
        assert_eq!(result.usage, None);
        assert_eq!(result.output, json!("ok"));
    }

    #[test]
    fn a_task_input_event_projects_onto_a_proxy_payload() {
        let body = json!({
            "callId": "call-1",
            "childContinuationToken": "child-token",
            "childSessionId": "child",
            "event": {
                "requests": [{
                    "action": {"callId": "a", "input": {}, "kind": "tool-call", "toolName": "bash"},
                    "kind": "tool-approval",
                    "prompt": "Allow?",
                    "requestId": "req-1",
                }],
                "sequence": 1, "stepIndex": 2, "turnId": "turn-1",
            },
            "kind": "task.input-requested",
            "subagentName": "writer",
            "taskId": "task_1",
        });
        match project_session_callback("plain-token", &body).expect("accepted") {
            SessionCallbackEffect::ResumeHook(HookPayload::SubagentInputRequest(payload)) => {
                assert_eq!(payload.call_id, "call-1");
                assert_eq!(payload.child_continuation_token, "child-token");
                assert_eq!(payload.event.requests.len(), 1);
                assert_eq!(payload.event.turn_id, "turn-1");
            }
            other => panic!("unexpected effect {other:?}"),
        }
    }

    #[test]
    fn a_turn_started_callback_is_gone() {
        assert_eq!(
            project_session_callback(
                "plain",
                &json!({"kind": "turn.started", "sessionId": "s", "taskId": "task_1", "turnId": "t"})
            ),
            Err(SessionCallbackRejection::new(
                403,
                "Task callback token mismatch."
            ))
        );
        assert_eq!(
            project_session_callback("plain", &json!({"kind": "turn.started"})),
            Err(SessionCallbackRejection::new(
                400,
                "Invalid task turn-start callback."
            ))
        );
    }

    // ---- eve cases, one per `it` (`describe("session callback route")`) ----

    const TASK_ID: &str = "task_1";
    const TASK_TOKEN: &str = "task:task_1:0123456789abcdef0123456789abcdef";

    /// The hook payload an accepted body resumes its token with, as it crosses the wire.
    fn resumed(token: &str, body: JsonValue) -> JsonValue {
        match project_session_callback(token, &body) {
            Ok(SessionCallbackEffect::ResumeHook(payload)) => {
                serde_json::to_value(payload).expect("serializes")
            }
            Err(rejection) => panic!("rejected: {rejection:?}"),
        }
    }

    fn rejected(token: &str, body: JsonValue) -> SessionCallbackRejection {
        project_session_callback(token, &body).expect_err("rejected")
    }

    fn zero_usage() -> JsonValue {
        json!({ "cacheReadTokens": 0, "cacheWriteTokens": 0, "inputTokens": 0, "outputTokens": 0 })
    }

    fn one_result(result: JsonValue) -> JsonValue {
        json!({ "kind": "runtime-action-result", "results": [result] })
    }

    /// eve: "rejects removed direct task turn-start callbacks".
    #[test]
    fn rejects_removed_direct_task_turn_start_callbacks() {
        let rejection = rejected(
            TASK_TOKEN,
            json!({
                "callId": "call-task",
                "kind": "turn.started",
                "sessionId": "child-session",
                "subagentName": "research",
                "taskId": TASK_ID,
                "turnId": "turn_child_7",
            }),
        );
        assert_eq!(rejection.status, 410);
    }

    fn task_input_event() -> JsonValue {
        json!({
            "requests": [{
                "action": { "callId": "call-1", "input": {}, "kind": "tool-call", "toolName": "ask" },
                "kind": "question",
                "prompt": "Continue?",
                "requestId": "request-1",
            }],
            "sequence": 3,
            "stepIndex": 2,
            "turnId": "turn-child",
        })
    }

    /// eve: "rejects removed direct task input callbacks".
    #[test]
    fn rejects_removed_direct_task_input_callbacks() {
        let rejection = rejected(
            TASK_TOKEN,
            json!({
                "callId": "call-task",
                "childContinuationToken": "remote-child-token",
                "childSessionId": "child-session",
                "event": task_input_event(),
                "kind": "task.input-requested",
                "subagentName": "research",
                "taskId": TASK_ID,
            }),
        );
        assert_eq!(rejection.status, 410);
    }

    /// eve: "routes remote task input through an invocation reply hook".
    #[test]
    fn routes_remote_task_input_through_an_invocation_reply_hook() {
        assert_eq!(
            resumed(
                "invocation-reply",
                json!({
                    "callId": "call-task",
                    "childContinuationToken": "remote-child-token",
                    "childSessionId": "child-session",
                    "event": task_input_event(),
                    "kind": "task.input-requested",
                    "subagentName": "research",
                    "taskId": TASK_ID,
                }),
            ),
            json!({
                "callId": "call-task",
                "childContinuationToken": "remote-child-token",
                "childSessionId": "child-session",
                "event": task_input_event(),
                "kind": "subagent-input-request",
                "subagentName": "research",
            })
        );
    }

    /// eve: "routes remote task authorization through an invocation reply hook". eve's fixture
    /// also carries a `data.url` that is not part of `authorization.required`'s schema; eve
    /// forwards the event untyped while adam's typed event drops unknown keys, so it is omitted.
    #[test]
    fn routes_remote_task_authorization_through_an_invocation_reply_hook() {
        let event = json!({
            "data": {
                "description": "Authorize Linear",
                "name": "linear",
                "sequence": 3,
                "stepIndex": 2,
                "turnId": "turn-child",
            },
            "type": "authorization.required",
        });
        assert_eq!(
            resumed(
                "invocation-reply",
                json!({
                    "callId": "call-task",
                    "childContinuationToken": "remote-child-token",
                    "childSessionId": "child-session",
                    "event": event,
                    "kind": "task.authorization",
                    "subagentName": "research",
                    "taskId": TASK_ID,
                }),
            ),
            json!({
                "callId": "call-task",
                "childSessionId": "child-session",
                "event": event,
                "kind": "subagent-authorization-event",
                "subagentName": "research",
            })
        );
    }

    /// eve: "rejects obsolete child task.update callbacks on %s" (both tokens).
    #[test]
    fn rejects_obsolete_child_task_update_callbacks_on_each_token() {
        for token in [TASK_TOKEN, "invocation-reply"] {
            assert_eq!(
                rejected(
                    token,
                    json!({
                        "callId": "update-call",
                        "updateIndex": 2,
                        "updateEpoch": "turn-child",
                        "kind": "task.update",
                        "message": "Found three matching records.",
                        "taskId": TASK_ID,
                    }),
                ),
                SessionCallbackRejection::new(400, "Unsupported callback kind."),
                "{token}"
            );
        }
    }

    /// eve: "rejects task events carried by a %s" (parent turn token, different task token).
    #[test]
    fn rejects_task_events_carried_by_a_foreign_token() {
        for (token, task_id) in [("turn-inbox", TASK_ID), (TASK_TOKEN, "task_other")] {
            let rejection = rejected(
                token,
                json!({
                    "kind": "turn.started",
                    "sessionId": "child-session",
                    "taskId": task_id,
                    "turnId": "turn-child",
                }),
            );
            assert_eq!(rejection.status, 403, "{token} / {task_id}");
        }
    }

    /// eve: "synthesizes a terminal outcome envelope for session.completed".
    #[test]
    fn synthesizes_a_terminal_outcome_envelope_for_session_completed() {
        assert_eq!(
            resumed(
                "tok123",
                json!({
                    "callId": "call-1",
                    "kind": "session.completed",
                    "output": "done",
                    "sessionId": "remote-session",
                    "subagentName": "research",
                }),
            ),
            one_result(json!({
                "callId": "call-1",
                "kind": "subagent-result",
                "origin": "child",
                "outcome": {
                    "kind": "terminal",
                    "result": { "kind": "succeeded", "output": "done" },
                    "usageDelta": zero_usage(),
                },
                "output": "done",
                "subagentName": "research",
            }))
        );
    }

    /// eve: "accepts a sessionId-less callback from an older eve deployment".
    #[test]
    fn accepts_a_sessionid_less_callback_from_an_older_eve_deployment() {
        assert_eq!(
            resumed(
                "tok123",
                json!({
                    "callId": "call-1",
                    "kind": "session.completed",
                    "output": "done",
                    "subagentName": "research",
                }),
            ),
            one_result(json!({
                "callId": "call-1",
                "kind": "subagent-result",
                "origin": "child",
                "outcome": {
                    "kind": "terminal",
                    "result": { "kind": "succeeded", "output": "done" },
                    "usageDelta": zero_usage(),
                },
                "output": "done",
                "subagentName": "research",
            }))
        );
    }

    /// eve: "synthesizes a terminal failed outcome for session.failed".
    #[test]
    fn synthesizes_a_terminal_failed_outcome_for_session_failed() {
        let error = json!({ "code": "REMOTE_AGENT_FAILED", "message": "remote crashed" });
        assert_eq!(
            resumed(
                "tok123",
                json!({
                    "callId": "call-1",
                    "error": error,
                    "kind": "session.failed",
                    "sessionId": "remote-session",
                    "subagentName": "research",
                }),
            ),
            one_result(json!({
                "callId": "call-1",
                "isError": true,
                "kind": "subagent-result",
                "origin": "child",
                "outcome": {
                    "kind": "terminal",
                    "result": { "error": error, "kind": "failed" },
                    "usageDelta": zero_usage(),
                },
                "output": error,
                "subagentName": "research",
            }))
        );
    }

    /// eve: "projects reported usage onto the resumed result and its outcome delta".
    #[test]
    fn projects_reported_usage_onto_the_resumed_result_and_its_outcome_delta() {
        let usage = json!({
            "cacheReadTokens": 10, "cacheWriteTokens": 5, "inputTokens": 100, "outputTokens": 50,
        });
        assert_eq!(
            resumed(
                "tok123",
                json!({
                    "callId": "call-1",
                    "kind": "session.completed",
                    "output": "done",
                    "sessionId": "remote-session",
                    "subagentName": "research",
                    "usage": usage,
                }),
            ),
            one_result(json!({
                "callId": "call-1",
                "kind": "subagent-result",
                "origin": "child",
                "outcome": {
                    "kind": "terminal",
                    "result": { "kind": "succeeded", "output": "done" },
                    "usageDelta": usage,
                },
                "output": "done",
                "subagentName": "research",
                "usage": usage,
            }))
        );
    }

    /// eve: "strips unknown usage keys from a newer callee".
    #[test]
    fn strips_unknown_usage_keys_from_a_newer_callee() {
        let payload = resumed(
            "tok123",
            json!({
                "callId": "call-1",
                "kind": "session.completed",
                "output": "done",
                "sessionId": "remote-session",
                "subagentName": "research",
                "usage": {
                    "cacheReadTokens": 10,
                    "cacheWriteTokens": 5,
                    "inputTokens": 100,
                    "outputTokens": 50,
                    "reasoningOutputTokens": 7,
                },
            }),
        );
        assert_eq!(
            payload["results"][0]["usage"],
            json!({ "cacheReadTokens": 10, "cacheWriteTokens": 5, "inputTokens": 100, "outputTokens": 50 })
        );
    }

    /// eve: "drops malformed usage but still resumes the result".
    #[test]
    fn drops_malformed_usage_but_still_resumes_the_result() {
        assert_eq!(
            resumed(
                "tok123",
                json!({
                    "callId": "call-1",
                    "kind": "session.completed",
                    "output": "done",
                    "sessionId": "remote-session",
                    "subagentName": "research",
                    "usage": {
                        "cacheReadTokens": 10,
                        "cacheWriteTokens": 5,
                        "inputTokens": "lots",
                        "outputTokens": 50,
                    },
                }),
            ),
            one_result(json!({
                "callId": "call-1",
                "kind": "subagent-result",
                "origin": "child",
                "outcome": {
                    "kind": "terminal",
                    "result": { "kind": "succeeded", "output": "done" },
                    "usageDelta": zero_usage(),
                },
                "output": "done",
                "subagentName": "research",
            }))
        );
    }

    /// eve: "resumes a completed conversation turn with its outcome envelope".
    #[test]
    fn resumes_a_completed_conversation_turn_with_its_outcome_envelope() {
        let outcome = json!({
            "kind": "parked",
            "result": { "kind": "succeeded", "output": "next result" },
            "usageDelta": { "cacheReadTokens": 0, "cacheWriteTokens": 0, "inputTokens": 25, "outputTokens": 10 },
        });
        assert_eq!(
            resumed(
                "tok123",
                json!({
                    "callId": "call-2",
                    "kind": "turn.completed",
                    "outcome": outcome,
                    "output": "next result",
                    "sessionId": "remote-session",
                    "subagentName": "research",
                }),
            ),
            one_result(json!({
                "callId": "call-2",
                "kind": "subagent-result",
                "origin": "child",
                "outcome": outcome,
                "output": "next result",
                "subagentName": "research",
                "usage": outcome["usageDelta"],
            }))
        );
    }

    /// eve: "rejects a turn callback without an outcome envelope".
    #[test]
    fn rejects_a_turn_callback_without_an_outcome_envelope() {
        let rejection = rejected(
            "tok123",
            json!({
                "callId": "call-2",
                "kind": "turn.completed",
                "output": "next result",
                "sessionId": "remote-session",
                "subagentName": "research",
            }),
        );
        assert_eq!(rejection.status, 400);
    }

    /// eve: "resumes a failed conversation turn as an error result carrying its outcome".
    #[test]
    fn resumes_a_failed_conversation_turn_as_an_error_result_carrying_its_outcome() {
        let error = json!({ "code": "SUBAGENT_EXECUTION_FAILED", "message": "remote failed" });
        let outcome = json!({
            "kind": "terminal",
            "result": { "error": error, "kind": "failed" },
            "usageDelta": zero_usage(),
        });
        assert_eq!(
            resumed(
                "tok123",
                json!({
                    "callId": "call-2",
                    "error": error,
                    "kind": "turn.failed",
                    "outcome": outcome,
                    "sessionId": "remote-session",
                    "subagentName": "research",
                }),
            ),
            one_result(json!({
                "callId": "call-2",
                "isError": true,
                "kind": "subagent-result",
                "origin": "child",
                "outcome": outcome,
                "output": error,
                "subagentName": "research",
            }))
        );
    }
}
