//! adam-specific prompt-cache layout on the Anthropic-direct path: the static base prompt is its
//! own cached system block, per-request system text follows it, the request never carries more
//! than four breakpoints, and an authored cache TTL reaches every breakpoint.

use super::recovery::{unsupported_tool_error, web_search_tool};
use super::*;
use adam_definitions::agent::PromptCacheTtl;

const ANTHROPIC: &str = "anthropic.messages";

fn anthropic_model() -> StdArc<ScriptedModel> {
    ScriptedModel::with_provider(ANTHROPIC, |_, _| Ok(reply("ok", FinishReason::Stop)))
}

fn base_session() -> HarnessSession {
    let mut session = test_session();
    session.agent.system = "You are a cache-friendly assistant.".into();
    session
}

fn harness(model: &StdArc<ScriptedModel>, tools: Vec<HarnessToolDefinition>) -> ToolLoopHarness {
    ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(tools),
        model,
        &EventCollector::new(),
    ))
}

/// The exact bytes of a request's first system block, provider options included.
fn first_system_block(request: &ModelRequest) -> String {
    serde_json::to_string(&request.system[0]).unwrap()
}

/// Every `anthropic.cacheControl` value a request carries, across tools, system and messages.
fn cache_controls(request: &ModelRequest) -> Vec<JsonValue> {
    let mut options: Vec<JsonValue> = request
        .tools
        .iter()
        .filter_map(|tool| tool.provider_options().cloned())
        .map(JsonValue::Object)
        .collect();
    options.extend(
        request
            .system
            .iter()
            .filter_map(|message| message.provider_options.clone())
            .map(JsonValue::Object),
    );
    options.extend(
        request
            .messages
            .iter()
            .map(|message| serde_json::to_value(message).unwrap()["providerOptions"].clone()),
    );
    options
        .into_iter()
        .filter_map(|value| value["anthropic"].get("cacheControl").cloned())
        .collect()
}

#[tokio::test]
async fn consecutive_requests_with_no_change_send_an_identical_cached_base_block() {
    let model = anthropic_model();
    let first = harness(&model, vec![inline_tool("add", json!("42"))])
        .run_step(base_session(), Some(user_input("Hi")))
        .await
        .unwrap();
    harness(&model, vec![inline_tool("add", json!("42"))])
        .run_step(first.session, Some(user_input("Again")))
        .await
        .unwrap();

    let requests = model.requests.lock().clone();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        first_system_block(&requests[0]),
        first_system_block(&requests[1])
    );
    assert_eq!(requests[1].system.len(), 1);
    assert_eq!(
        requests[1].system[0].content,
        "You are a cache-friendly assistant."
    );
    // Last tool, base system block, last message, previous assistant message.
    assert_eq!(cache_controls(&requests[1]).len(), 4);
}

#[tokio::test]
async fn a_retry_note_follows_the_cached_base_block_without_changing_it() {
    let model = ScriptedModel::with_provider(ANTHROPIC, |_, index| match index {
        0 => Err(unsupported_tool_error()),
        _ => Ok(reply("ok", FinishReason::Stop)),
    });
    harness(
        &model,
        vec![inline_tool("add", json!("42")), web_search_tool()],
    )
    .run_step(base_session(), Some(user_input("Hi")))
    .await
    .unwrap();

    let requests = model.requests.lock().clone();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].system.len(), 1);
    assert_eq!(
        first_system_block(&requests[0]),
        first_system_block(&requests[1])
    );
    let retry = &requests[1];
    assert_eq!(retry.system.len(), 2);
    assert!(retry.system[1].content.contains("web_search"));
    assert!(retry.system[1].provider_options.is_none());
    assert!(cache_controls(retry).len() <= 4);
}

#[tokio::test]
async fn an_authored_one_hour_ttl_reaches_every_breakpoint() {
    let model = anthropic_model();
    let mut session = base_session();
    session
        .agent
        .model_reference
        .as_mut()
        .unwrap()
        .model
        .prompt_cache_ttl = Some(PromptCacheTtl::OneHour);
    let first = harness(&model, vec![inline_tool("add", json!("42"))])
        .run_step(session, Some(user_input("Hi")))
        .await
        .unwrap();
    harness(&model, vec![inline_tool("add", json!("42"))])
        .run_step(first.session, Some(user_input("Again")))
        .await
        .unwrap();

    let controls = cache_controls(&last_request(&model));
    assert_eq!(controls.len(), 4);
    for control in controls {
        assert_eq!(control, json!({ "type": "ephemeral", "ttl": "1h" }));
    }
}

#[tokio::test]
async fn without_a_ttl_the_marker_carries_no_ttl() {
    let model = anthropic_model();
    harness(&model, vec![inline_tool("add", json!("42"))])
        .run_step(base_session(), Some(user_input("Hi")))
        .await
        .unwrap();
    for control in cache_controls(&last_request(&model)) {
        assert_eq!(control, json!({ "type": "ephemeral" }));
    }
}
