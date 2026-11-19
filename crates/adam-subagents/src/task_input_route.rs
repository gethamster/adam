//! The task-input capability and its route, `POST /eve/v1/task-input/:token`
//! (`execution/task-input-capability.ts`, `execution/task-input-response-route.ts`).
//!
//! A child parked on HITL is answered through this route without opening a parent turn: the
//! capability token narrows a create-once session address to input delivery only; it does not
//! authenticate the answerer or authorize an identity assertion.

use std::sync::Arc;

use adam_channel::http::{ChannelRequest, ChannelResponse, json_error};
use adam_channel::routes::{RouteHandler, RouteHandlerArgs, route_handler};
use adam_protocol::{InputResponse, JsonValue};
use adam_session::session_inbox::resume::{SessionAddress, resume_session_inbox};
use adam_workflow::Engine;
use http::StatusCode;

pub use adam_session::task_input_capability::{
    create_task_input_capability_token, read_task_input_target_token,
};

#[cfg(test)]
const OPERATION_TOKEN_PREFIX: &str = "eve:eve:op:";
#[cfg(test)]
const TASK_INPUT_TOKEN_PREFIX: &str = "eve:task-input:";

/// Parses the `inputResponses` array of a task-input body, rejecting any malformed entry.
pub fn read_input_responses(body: &JsonValue) -> Option<Vec<InputResponse>> {
    let responses = body.as_object()?.get("inputResponses")?.as_array()?;
    let mut parsed = Vec::with_capacity(responses.len());
    for response in responses {
        let object = response.as_object()?;
        let request_id = object.get("requestId")?.as_str()?.to_string();
        let option_id = match object.get("optionId") {
            None => None,
            Some(JsonValue::String(value)) => Some(value.clone()),
            Some(_) => return None,
        };
        let text = match object.get("text") {
            None => None,
            Some(JsonValue::String(value)) => Some(value.clone()),
            Some(_) => return None,
        };
        parsed.push(InputResponse {
            option_id,
            request_id,
            text,
        });
    }
    Some(parsed)
}

/// The live `POST /eve/v1/task-input/:token` handler the host mounts.
pub fn task_input_route_handler(engine: Arc<Engine>) -> RouteHandler {
    route_handler(move |request: ChannelRequest, args: RouteHandlerArgs| {
        let engine = engine.clone();
        async move { Ok(handle_task_input_response_request(&engine, &request, &args).await) }
    })
}

/// Handles one task-input request end to end.
pub async fn handle_task_input_response_request(
    engine: &Engine,
    request: &ChannelRequest,
    args: &RouteHandlerArgs,
) -> ChannelResponse {
    let token = args.params.get("token").cloned().unwrap_or_default();
    if token.is_empty() {
        return json_error(StatusCode::BAD_REQUEST, "Missing task input token.");
    }
    let Some(target_token) = read_task_input_target_token(&token) else {
        return json_error(StatusCode::FORBIDDEN, "Invalid task input token.");
    };
    let Ok(body) = serde_json::from_slice::<JsonValue>(&request.body) else {
        return json_error(StatusCode::BAD_REQUEST, "Invalid JSON body.");
    };
    let Some(input_responses) = read_input_responses(&body).filter(|r| !r.is_empty()) else {
        return json_error(
            StatusCode::BAD_REQUEST,
            "Expected a non-empty inputResponses array.",
        );
    };
    let responder = request
        .extensions
        .get::<adam_channel::route_context::AcceptedWorkflowResponder>()
        .and_then(|accepted| accepted.0.clone());
    if let Some(claim) = body.get("responder") {
        let Ok(claim) = adam_protocol::parse_responder_identity(claim) else {
            return json_error(
                StatusCode::BAD_REQUEST,
                "Invalid workflow responder identity.",
            );
        };
        if responder.as_ref() != Some(&claim) {
            return json_error(
                StatusCode::FORBIDDEN,
                "Workflow responder assertion requires authenticated forwarding authority.",
            );
        }
    }
    // Child inboxes outlive deployments; cross the hook in the durable delivery envelope like
    // every other session-inbox producer.
    let mut payload = serde_json::json!({
        "kind": "send", "payload": { "inputResponses": input_responses },
    });
    if let Some(responder) = responder {
        payload["workflowResponder"] =
            serde_json::to_value(responder).expect("public responder identity");
    }
    match resume_session_inbox(engine, &SessionAddress::Token(target_token), payload).await {
        Ok(accepted) => {
            let mut body = serde_json::json!({ "ok": true });
            if let Some(receipt) = accepted
                .receipt
                .filter(|receipt| receipt.belongs_to(&accepted.session_id))
            {
                body["sessionId"] = serde_json::Value::String(accepted.session_id);
                body["receipt"] = serde_json::to_value(receipt).expect("receipt string fields");
            }
            ChannelResponse::json(StatusCode::ACCEPTED, &body)
        }
        Err(_) => json_error(StatusCode::NOT_FOUND, "Task input target is not pending."),
    }
}

#[cfg(test)]
mod tests {
    //! Port of `execution/task-input-capability.test.ts` and the pure half of
    //! `execution/task-input-response-route.test.ts`.

    use super::*;
    use serde_json::json;

    const DIGEST: &str = "0123456789abcdef0123456789abcdef";

    #[test]
    fn narrows_an_operation_token_to_a_task_input_capability() {
        let capability =
            create_task_input_capability_token(&format!("{OPERATION_TOKEN_PREFIX}{DIGEST}"))
                .expect("capability");
        assert_eq!(capability, format!("{TASK_INPUT_TOKEN_PREFIX}{DIGEST}"));
        assert_eq!(
            read_task_input_target_token(&capability).as_deref(),
            Some(format!("{OPERATION_TOKEN_PREFIX}{DIGEST}").as_str())
        );
    }

    #[test]
    fn refuses_a_token_that_is_not_a_create_once_capability() {
        for token in [
            "subagent:parent:call",
            "eve:eve:op:short",
            &format!("eve:eve:op:{}", DIGEST.to_uppercase()),
        ] {
            assert!(create_task_input_capability_token(token).is_err());
        }
        assert_eq!(read_task_input_target_token("eve:task-input:nope"), None);
        assert_eq!(
            read_task_input_target_token(&format!("{OPERATION_TOKEN_PREFIX}{DIGEST}")),
            None
        );
    }

    #[test]
    fn parses_a_well_formed_responses_array() {
        assert_eq!(
            read_input_responses(&json!({
                "inputResponses": [
                    {"requestId": "req-1"},
                    {"requestId": "req-2", "optionId": "yes", "text": "sure"},
                ]
            })),
            Some(vec![
                InputResponse {
                    option_id: None,
                    request_id: "req-1".into(),
                    text: None
                },
                InputResponse {
                    option_id: Some("yes".into()),
                    request_id: "req-2".into(),
                    text: Some("sure".into())
                },
            ])
        );
    }

    #[test]
    fn rejects_malformed_response_arrays() {
        for body in [
            json!("nope"),
            json!([]),
            json!({}),
            json!({"inputResponses": "nope"}),
            json!({"inputResponses": [{"requestId": 7}]}),
            json!({"inputResponses": [{"requestId": "r", "optionId": 7}]}),
            json!({"inputResponses": [{"requestId": "r", "text": 7}]}),
        ] {
            assert_eq!(
                read_input_responses(&body),
                None,
                "expected {body} rejected"
            );
        }
        assert_eq!(
            read_input_responses(&json!({"inputResponses": []})),
            Some(Vec::new())
        );
    }
}
