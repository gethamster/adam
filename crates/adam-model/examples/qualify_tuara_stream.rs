//! Opt-in, two-request connection test. This bypasses no System admission gate:
//! callers must separately authorize this direct wire test before running it.
//! Reads only the supplied owner-managed key JSON; never prints provider content.
// This opt-in I/O executable is never a durable workflow body.
#![allow(clippy::disallowed_methods)]
use adam_definitions::context::CancelToken;
use adam_model::providers::OpenAiChatModel;
use adam_model::{FinishReason, GeneratedPart, LanguageModel, ModelRequest, ToolChoice, ToolSpec};
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, ModelMessage, ToolContentPart, ToolResultOutput,
};
use serde_json::{Value, json};
use std::io::{Read, Seek, SeekFrom, Write};
use std::process::ExitCode;
use std::time::Duration;

#[derive(Default, serde::Serialize)]
struct Report {
    first_http_accepted: bool,
    first_tool_valid: bool,
    opaque_signature_received: bool,
    durable_serialization_preserved: bool,
    replay_wire_preserved: bool,
    second_http_accepted: bool,
    second_completed: bool,
    requests_attempted: u8,
    failed_stage: Option<&'static str>,
    http_failure_status: Option<u16>,
}

async fn turn(
    model: &OpenAiChatModel,
    request: ModelRequest,
    report: &mut Report,
    first: bool,
) -> Option<adam_model::GenerateResult> {
    let abort = request.abort.clone().unwrap();
    report.requests_attempted += 1;
    let result = tokio::time::timeout(Duration::from_secs(60), async {
        let stream = model.stream(request).await?;
        if first {
            report.first_http_accepted = true;
        } else {
            report.second_http_accepted = true;
        }
        adam_model::collect_stream(stream).await
    })
    .await;
    match result {
        Ok(Ok(result)) => Some(result),
        Ok(Err(error)) => {
            report.http_failure_status = error.status_code();
            report.failed_stage = Some(if first {
                "first_provider_turn"
            } else {
                "second_provider_turn"
            });
            None
        }
        Err(_) => {
            abort.cancel();
            report.failed_stage = Some(if first {
                "first_timeout"
            } else {
                "second_timeout"
            });
            None
        }
    }
}

fn request(messages: Vec<ModelMessage>, first: bool) -> ModelRequest {
    let mut request = ModelRequest::new(messages);
    request.tools = vec![ToolSpec::function(
        "ping",
        None,
        json!({
            "type":"object","properties":{"value":{"type":"string","enum":["ok"]}},
            "required":["value"],"additionalProperties":false
        })
        .as_object()
        .unwrap()
        .clone(),
    )];
    request.tool_choice = Some(if first {
        ToolChoice::Tool {
            tool_name: "ping".into(),
        }
    } else {
        ToolChoice::None
    });
    // This test's approved connection ceiling is max_tokens:128 per request.
    // It is not a claim of strict all-output accounting or a System budget grant.
    request.provider_options = json!({"tuara":{"max_tokens":128}}).as_object().cloned();
    request.abort = Some(CancelToken::new());
    request
}

async fn qualify(path: &str, report: &mut Report) -> Result<(), &'static str> {
    let data = std::fs::read(path).map_err(|_| "credential_read")?;
    let credential: Value = serde_json::from_slice(&data).map_err(|_| "credential_json")?;
    if credential["kind"] != "api_key" {
        return Err("credential_kind");
    }
    let key = credential["secret"]
        .as_str()
        .filter(|key| !key.is_empty())
        .ok_or("credential_selector")?;
    let model = OpenAiChatModel::new("google/gemini-4-argon", key)
        .with_provider("tuara", "tuara")
        .with_base_url("https://tuara.com/router/v1");
    let mut messages = vec![ModelMessage::user_text(
        "Call ping exactly once with value ok. After its result, reply ok.",
    )];
    let first = turn(&model, request(messages.clone(), true), report, true)
        .await
        .ok_or("first_turn")?;
    let calls: Vec<_> = first.tool_calls().collect();
    let [
        GeneratedPart::ToolCall {
            tool_call_id,
            tool_name,
            input,
            provider_metadata,
            invalid,
            ..
        },
    ] = calls.as_slice()
    else {
        return Err("first_tool_count");
    };
    report.first_tool_valid =
        tool_name == "ping" && *input == json!({"value":"ok"}) && invalid.is_none();
    if !report.first_tool_valid {
        return Err("first_tool_shape");
    }
    let metadata = provider_metadata.clone().ok_or("signature_metadata")?;
    let extra = metadata
        .get("openaiChat")
        .and_then(|v| v.get("extraContent"))
        .ok_or("opaque_extension")?;
    report.opaque_signature_received = extra["google"]["thought_signature"]
        .as_str()
        .is_some_and(|s| !s.is_empty());
    if !report.opaque_signature_received {
        return Err("signature_missing");
    }
    messages.push(ModelMessage::Assistant {
        content: AssistantMessageContent::Parts(vec![AssistantContentPart::ToolCall {
            tool_call_id: tool_call_id.clone(),
            tool_name: tool_name.clone(),
            input: input.clone(),
            provider_executed: None,
            provider_options: Some(metadata.clone()),
        }]),
        provider_options: None,
    });
    messages.push(ModelMessage::Tool {
        content: vec![ToolContentPart::ToolResult {
            tool_call_id: tool_call_id.clone(),
            tool_name: tool_name.clone(),
            output: ToolResultOutput::Text { value: "ok".into() },
            provider_options: None,
        }],
        provider_options: None,
    });
    // tempfile creates the history file with owner-only access and removes it on drop.
    let mut stored = tempfile::tempfile().map_err(|_| "history_create")?;
    let encoded = serde_json::to_vec(&messages).map_err(|_| "history_encode")?;
    stored.write_all(&encoded).map_err(|_| "history_write")?;
    stored.sync_all().map_err(|_| "history_sync")?;
    stored
        .seek(SeekFrom::Start(0))
        .map_err(|_| "history_seek")?;
    let mut restored = Vec::new();
    stored
        .read_to_end(&mut restored)
        .map_err(|_| "history_read")?;
    let restored: Vec<ModelMessage> =
        serde_json::from_slice(&restored).map_err(|_| "history_decode")?;
    report.durable_serialization_preserved = restored == messages;
    if !report.durable_serialization_preserved {
        return Err("history_changed");
    }
    let next = request(restored, false);
    let body = model.build_body(&next).map_err(|_| "replay_build")?;
    report.replay_wire_preserved = body["messages"][1]["tool_calls"][0]["extra_content"] == *extra
        && body["messages"][2]["content"] == "ok"
        && body["stream"] == true
        && body["max_tokens"] == 128;
    if !report.replay_wire_preserved {
        return Err("replay_changed");
    }
    let second = turn(&model, next, report, false)
        .await
        .ok_or("second_turn")?;
    report.second_completed = second.finish_reason == Some(FinishReason::Stop)
        && second.tool_calls().next().is_none()
        && !second.text().is_empty();
    if !report.second_completed {
        return Err("second_not_complete");
    }
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    let mut report = Report::default();
    let Some(path) = std::env::args().nth(1) else {
        eprintln!("Supply the private owner-managed credential JSON path.");
        return ExitCode::FAILURE;
    };
    let success = match qualify(&path, &mut report).await {
        Ok(()) => true,
        Err(stage) => {
            if report.failed_stage.is_none() {
                report.failed_stage = Some(stage);
            }
            false
        }
    };
    println!("{}", serde_json::to_string(&report).unwrap());
    if success {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
