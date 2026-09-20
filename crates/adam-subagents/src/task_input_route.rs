//! The task-input capability and its route, `POST /eve/v1/task-input/:token`
//! (`execution/task-input-capability.ts`, `execution/task-input-response-route.ts`).
//!
//! A child parked on HITL is answered through this route without opening a parent turn: the
//! capability token narrows one private create-once session token to input delivery only.

use std::sync::Arc;

use adam_channel::http::{ChannelRequest, ChannelResponse, json_error};
use adam_channel::routes::{RouteHandler, RouteHandlerArgs, route_handler};
use adam_protocol::{InputResponse, JsonValue};
use adam_session::session_inbox::resume::{SessionAddress, resume_session_inbox};
use adam_workflow::Engine;
use http::StatusCode;

const OPERATION_TOKEN_PREFIX: &str = "eve:eve:op:";
const TASK_INPUT_TOKEN_PREFIX: &str = "eve:task-input:";

fn is_token_digest(value: &str) -> bool {
    value.len() == 32
        && value
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn read_token_digest<'a>(token: &'a str, prefix: &str) -> Option<&'a str> {
    let digest = token.strip_prefix(prefix)?;
    is_token_digest(digest).then_some(digest)
}

/// Narrows one private create-once session token to task-input delivery only.
pub fn create_task_input_capability_token(operation_token: &str) -> Result<String, String> {
    let Some(digest) = read_token_digest(operation_token, OPERATION_TOKEN_PREFIX) else {
        return Err("Remote task input requires an eve create-once session capability.".into());
    };
    Ok(format!("{TASK_INPUT_TOKEN_PREFIX}{digest}"))
}

/// Resolves a task-input capability to the create-once session hook it may address.
pub fn read_task_input_target_token(capability_token: &str) -> Option<String> {
    read_token_digest(capability_token, TASK_INPUT_TOKEN_PREFIX)
        .map(|digest| format!("{OPERATION_TOKEN_PREFIX}{digest}"))
}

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
    // Child inboxes outlive deployments; cross the hook in the durable delivery envelope like
    // every other session-inbox producer.
    let payload = serde_json::json!({
        "kind": "send",
        "payload": { "inputResponses": input_responses },
    });
    match resume_session_inbox(engine, &SessionAddress::Token(target_token), payload).await {
        Ok(_) => ChannelResponse::json(StatusCode::ACCEPTED, &serde_json::json!({ "ok": true })),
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
