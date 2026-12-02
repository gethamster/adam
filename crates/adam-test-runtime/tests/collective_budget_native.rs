//! A parent session's spending policy sees every concurrent child's spend, on real native
//! sessions: a blocking workflow tool starts three `ctx.agent()` children at once, each child
//! spends on its own model calls, and the parent's usage policy and settled usage include all
//! three before the parent's next model call.
//!
//! This replaces adam-subagents' `collective_budget` journeys, which drove a hand-built owner
//! loop that fails at its first child now that native child observation requires the owner's
//! session delivery record. Resumed and replayed children folding only their unreported delta
//! once are covered by adam's `nested_delegation_parent`.

use std::sync::{Arc, Mutex};

use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage};
use adam_context::ContextReaderExt as _;
use adam_definitions::agent::{AgentDefinition, Limits, SessionUsageLimit};
use adam_definitions::tool::{AgentInput, ToolOutcome, WorkflowToolExecuteFn};
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall, MockModelUsage};
use adam_protocol::{RunMode, UserContent};
use adam_test_runtime::{TestApp, TestRuntime, events_of, workflow_tool};
use serde_json::{Value, json};

const CHILD_MARKER: &str = "CHILD_WORK:";
const CHILD_INPUT_TOKENS: u64 = 60;
const ROOT_INPUT_TOKENS: u64 = 1;

/// Every input-token total the parent's usage policy saw, in order.
static PARENT_POLICY_TOTALS: Mutex<Vec<u64>> = Mutex::new(Vec::new());

fn usage(input_tokens: u64) -> Option<MockModelUsage> {
    Some(MockModelUsage {
        input_tokens: Some(input_tokens),
        output_tokens: Some(0),
    })
}

fn model() -> MockModel {
    MockModel::respond(|request| {
        let prompt = request.user_messages.join("\n");
        if prompt.contains(CHILD_MARKER) {
            return MockModelResponse {
                text: Some("child done".into()),
                tool_calls: Vec::new(),
                usage: usage(CHILD_INPUT_TOKENS),
            };
        }
        if request.tool_results.is_empty() {
            return MockModelResponse {
                text: None,
                tool_calls: vec![MockModelToolCall::new("fan_out", json!({}))],
                usage: usage(ROOT_INPUT_TOKENS),
            };
        }
        MockModelResponse {
            text: Some("parent done".into()),
            tool_calls: Vec::new(),
            usage: usage(ROOT_INPUT_TOKENS),
        }
    })
}

/// Starts three children concurrently and waits for all of them.
fn fan_out() -> WorkflowToolExecuteFn {
    Arc::new(|_input, ctx| {
        Box::pin(async move {
            let calls = (0..3).map(|index| {
                ctx.agent(
                    "agent",
                    AgentInput {
                        agent_id: None,
                        message: UserContent::text(format!("{CHILD_MARKER}{index}")),
                        output_schema: None,
                    },
                )
            });
            let results: Result<Vec<Value>, _> =
                futures::future::join_all(calls).await.into_iter().collect();
            Ok(ToolOutcome::Value(Value::Array(results?)))
        })
    })
}

fn app() -> TestApp {
    let app = TestApp::named("collective-budget-native");
    let model_id = app.model.clone();
    app.with_agent(AgentDefinition {
        limits: Some(Limits {
            session_timeout_ms: None,
            session_usage: Some(SessionUsageLimit::new(|usage| {
                let parent = adam_context::current_context()
                    .and_then(|ctx| {
                        ctx.lock()
                            .get(&adam_context::keys::SESSION_KEY)
                            .map(|session| session.parent.is_none())
                    })
                    .unwrap_or(false);
                if parent {
                    PARENT_POLICY_TOTALS
                        .lock()
                        .unwrap()
                        .push(usage.total.input_tokens);
                }
                Ok(false)
            })),
        }),
        ..AgentDefinition::new(model_id)
    })
    .with_tool(
        "fan_out",
        workflow_tool(
            "collective-budget-native/fan_out",
            "Starts three child agents at once.",
            json!({ "type": "object" }),
            false,
            fan_out(),
        ),
    )
    .with_model(Arc::new(model()))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parent_usage_policy_counts_every_concurrent_child() {
    let runtime = TestRuntime::start(app()).await;
    let mut session = runtime
        .create_session(RunInput {
            continuation_token: Some("http:collective-budget-native".into()),
            ..RunInput::new(
                ChannelAdapter::bare("http"),
                None,
                RunInputMessage {
                    message: Some(UserContent::text("Fan out the work.")),
                    ..Default::default()
                },
                RunMode::Conversation,
            )
        })
        .await;
    let mut events = Vec::new();
    for _ in 0..4 {
        events.extend(session.next_turn().await);
        if events_of(&events, "message.completed")
            .iter()
            .any(|event| event["data"]["message"] == "parent done")
        {
            break;
        }
    }
    let called = events_of(&events, "subagent.called");
    assert_eq!(called.len(), 3, "{events:#?}");

    // The parent's policy, checked before its final model call, already counts all three
    // children's spend on top of the parent's own first call.
    let totals = PARENT_POLICY_TOTALS.lock().unwrap().clone();
    let all_children = 3 * CHILD_INPUT_TOKENS;
    assert_eq!(
        totals,
        vec![ROOT_INPUT_TOKENS + all_children],
        "parent policy totals"
    );

    session.cancel().await;
}
