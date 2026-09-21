use std::time::Duration;

use adam::prelude::*;
use futures::Stream;
use futures::stream;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub label: String,
}

#[derive(Debug, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Output {
    pub execution_started_at: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_completed_at: Option<u64>,
    pub label: String,
    pub phase: String,
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

enum StreamState {
    Start,
    Waiting(u64),
    Done,
}

/// Test-only tool: records when local execution begins and ends, waiting before it returns.
/// Only call when the user explicitly asks to use `streamed-action`.
#[adam::tool(streaming)]
pub async fn streamed_action(
    input: Input,
    _ctx: &dyn ToolContext,
) -> impl Stream<Item = Result<Output, anyhow::Error>> + use<> {
    stream::unfold(StreamState::Start, move |state| {
        let label = input.label.clone();
        async move {
            match state {
                StreamState::Start => {
                    let started = now_ms();
                    let output = Output {
                        execution_started_at: started,
                        execution_completed_at: None,
                        label,
                        phase: "waiting".to_string(),
                    };
                    Some((Ok(output), StreamState::Waiting(started)))
                }
                StreamState::Waiting(started) => {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    let output = Output {
                        execution_started_at: started,
                        execution_completed_at: Some(now_ms()),
                        label,
                        phase: "complete".to_string(),
                    };
                    Some((Ok(output), StreamState::Done))
                }
                StreamState::Done => None,
            }
        }
    })
}
