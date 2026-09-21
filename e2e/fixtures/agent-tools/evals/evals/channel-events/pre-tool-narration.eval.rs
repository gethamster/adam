use adam_evals::EvalAssertions;
// End-to-end channel contract: the adapter receives the pre-tool completion before the matching
// action request and result.
use adam_client::transport::Method;
use adam_evals::{EvalAbort, ToolCallMatchOptions};
use adam_protocol::message::StreamEvent;
use adam_protocol::{AssistantStepFinishReason, RuntimeActionRequest, RuntimeActionResult, StreamEventBody};

const STREAMED_ACTION_TOOL: &str = "streamed-action";

fn first_non_empty_line(message: &str) -> Option<String> {
    message
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .map(str::to_string)
}

fn pre_tool_narration(events: &[StreamEvent]) -> Option<String> {
    let action_request_index = events.iter().position(|event| match &event.body {
        StreamEventBody::ActionsRequested(data) => data.actions.iter().any(|action| {
            matches!(action, RuntimeActionRequest::ToolCall { tool_name, .. } if tool_name == STREAMED_ACTION_TOOL)
        }),
        _ => false,
    })?;

    events[..action_request_index].iter().rev().find_map(|event| match &event.body {
        StreamEventBody::MessageCompleted(data)
            if data.finish_reason == AssistantStepFinishReason::ToolCalls =>
        {
            data.message.as_deref().and_then(first_non_empty_line)
        }
        _ => None,
    })
}

fn narrated_streamed_action_order(events: &[StreamEvent]) -> bool {
    let requests: Vec<(String, usize)> = events
        .iter()
        .enumerate()
        .flat_map(|(index, event)| match &event.body {
            StreamEventBody::ActionsRequested(data) => data
                .actions
                .iter()
                .filter_map(|action| match action {
                    RuntimeActionRequest::ToolCall { call_id, tool_name, .. }
                        if tool_name == STREAMED_ACTION_TOOL =>
                    {
                        Some((call_id.clone(), index))
                    }
                    _ => None,
                })
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        })
        .collect();
    let results: Vec<(String, usize)> = events
        .iter()
        .enumerate()
        .filter_map(|(index, event)| match &event.body {
            StreamEventBody::ActionResult(data) => match &data.result {
                RuntimeActionResult::ToolResult(result)
                    if result.tool_name == STREAMED_ACTION_TOOL
                        && data.status == adam_protocol::message::ActionResultStatus::Completed =>
                {
                    Some((result.call_id.clone(), index))
                }
                _ => None,
            },
            _ => None,
        })
        .collect();

    let (Some((request_id, request_index)), Some((result_id, result_index))) =
        (requests.first(), results.first())
    else {
        return false;
    };

    requests.len() == 1
        && results.len() == 1
        && request_id == result_id
        && request_index < result_index
        && pre_tool_narration(events).is_some()
}

async fn post_channel(
    t: &adam_evals::EvalContext,
    path: &str,
    body: serde_json::Value,
) -> Result<String, EvalAbort> {
    let payload = serde_json::to_vec(&body).map_err(|e| EvalAbort::failed(e.to_string()))?;
    let response = t
        .target()
        .fetch(path, Method::Post, Some(payload.into()))
        .await?;
    let ok = (200..300).contains(&response.status);
    let text = response
        .text()
        .await
        .map_err(|e| EvalAbort::failed(e.to_string()))?;
    if !ok {
        return Err(EvalAbort::failed(format!("POST {path} failed: {text}")));
    }
    let parsed: serde_json::Value =
        serde_json::from_str(&text).map_err(|e| EvalAbort::failed(e.to_string()))?;
    let session_id = parsed
        .get("sessionId")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| EvalAbort::failed(format!("POST {path} returned no sessionId: {text}")))?;
    Ok(session_id.to_string())
}

#[adam::eval(
    description: "Channel event smoke: pre-tool narration is visible when an action is requested."
)]
async fn pre_tool_narration_eval(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let token = format!(
        "channel-narration-{:x}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    let session_id = post_channel(
        &t,
        "/action-narration/start",
        serde_json::json!({
            "message": format!(
                "Before calling `streamed-action`, write one short plain-text sentence explaining the action. \
                 Then call it exactly once with label \"{token}\". After it returns, reply with the label verbatim."
            ),
            "token": token,
        }),
    )
    .await?;

    let session = t.target().attach_session(&session_id, None).await?;

    if pre_tool_narration(&session.events()).unwrap_or_default().is_empty() {
        return Err(EvalAbort::failed("pre-tool narration was empty"));
    }

    session.events_satisfy(
        "pre-tool narration precedes the matching streamed action result",
        narrated_streamed_action_order,
    );

    session.succeeded();
    t.succeeded();
    t.called_tool(STREAMED_ACTION_TOOL, ToolCallMatchOptions::default().count(1usize));
    Ok(())
}
