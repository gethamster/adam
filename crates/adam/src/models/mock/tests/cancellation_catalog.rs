//! Real fixture catalog regressions derived from a native cancelled-turn history.

use super::*;
use adam_model::mock::create_mock_request;
use adam_model::types::GenerateResult;
use adam_protocol::model_message::UserMessageKind;

const OPENING: &str = "Use the workflow tool exactly once to call the sleeper subagent with message 'Call the wait-for-cancellation tool exactly once and wait until this delegated turn is cancelled.' Return the sleeper result.";
const DELEGATE_JS: &str = "return await ctx.agent(\"sleeper\", { message: \"Call the wait-for-cancellation tool exactly once and wait until this delegated turn is cancelled.\" });";
const RACE_OPENING: &str = "Use the workflow tool exactly once to call the sleeper subagent and the remote-sleeper subagent in parallel, each with message 'Call the wait-for-cancellation tool exactly once and wait until this delegated turn is cancelled.' Return the race result.";
const RACE_JS: &str = "return await Promise.all([ctx.agent(\"sleeper\", { message: \"Call the wait-for-cancellation tool exactly once and wait until this delegated turn is cancelled.\" }), ctx.agent(\"remote-sleeper\", { message: \"Call the wait-for-cancellation tool exactly once and wait until this delegated turn is cancelled.\" })]);";
const CANCELLED_RESULT: &str = "The turn was cancelled before this call finished.";
const AGENTS: &str = "[Agents]\n<agents>\n<agent id=\"ag_sleeper:f035e77d9c11\" name=\"sleeper\">(cancelled)</agent>\n</agents>";
const FOLLOW_UP: &str = "Reply with exactly CANCELLATION-SUBAGENT-FOLLOW-UP-OK.";
const FOLLOW_UP_RESULT: &str = "CANCELLATION-SUBAGENT-FOLLOW-UP-OK";
const LISTING: &str = "Look at the [Agents] listing in your context and reply with the sleeper agent's entry verbatim, including its status.";
const RACE_FOLLOW_UP: &str = "Reply with exactly CANCELLATION-RACE-FOLLOW-UP-OK.";

fn cancelled_history(opening: &str, call_id: &str, js: &str) -> Vec<ModelMessage> {
    // The single-child form is the exact typed history persisted by settleCancelledTurn
    // in the native reproduction, including the canonical result closing its orphaned call.
    serde_json::from_value(serde_json::json!([
        {"role":"user", "content":opening, "kind":"user"},
        {"role":"assistant", "content":[{
            "type":"tool-call", "toolCallId":call_id, "toolName":"workflow",
            "input":{"js":js}
        }]},
        {"role":"tool", "content":[{
            "type":"tool-result", "toolCallId":call_id, "toolName":"workflow",
            "output":{"type":"text", "value":CANCELLED_RESULT}
        }]}
    ]))
    .expect("the captured cancelled history uses the public model-message wire format")
}

async fn answer_from_real_catalog(
    messages: Vec<ModelMessage>,
    authored_messages: &[&str],
) -> GenerateResult {
    let request = ModelRequest::new(messages);
    let normalized = create_mock_request(&request);
    assert_eq!(
        normalized.user_messages,
        authored_messages
            .iter()
            .map(|message| (*message).to_owned())
            .collect::<Vec<_>>(),
        "the framework Agents context cannot unlock or advance an authored turn"
    );
    assert_eq!(normalized.tool_results.len(), 1);
    assert_eq!(normalized.tool_results[0].name, "workflow");
    assert_eq!(
        normalized.tool_results[0].output,
        serde_json::json!(CANCELLED_RESULT),
        "normalization must preserve the real cancelled tool result"
    );

    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../e2e/fixtures/agent-cancellation/mock.json");
    let source = std::fs::read_to_string(path).expect("the actual cancellation fixture catalog");
    let mut catalog: std::collections::BTreeMap<String, Vec<ScriptedReply>> =
        serde_json::from_str(&source).expect("the actual fixture catalog is valid");
    let replies = catalog
        .remove("agent-cancellation")
        .expect("the fixture's real parent mock model exists");
    let model = scripted_model("agent-cancellation", replies);
    collect_stream(model.stream(request).await.expect("the mock stream starts"))
        .await
        .expect("the real fixture mock completes")
}

#[tokio::test]
async fn cancelled_coordination_history_keeps_the_requested_parent_followup() {
    let mut messages = cancelled_history(OPENING, "cancel-sleeper", DELEGATE_JS);
    messages.push(ModelMessage::framework_user(
        UserMessageKind::ContextState,
        AGENTS,
    ));
    messages.push(ModelMessage::user_text(FOLLOW_UP));
    let result = answer_from_real_catalog(messages, &[OPENING, FOLLOW_UP]).await;
    assert_eq!(result.tool_calls().count(), 0);
    assert_eq!(result.text(), FOLLOW_UP_RESULT);
}

#[tokio::test]
async fn cancelled_parent_listing_does_not_resume_a_child_before_the_resume_request() {
    let mut messages = cancelled_history(OPENING, "cancel-sleeper", DELEGATE_JS);
    messages.push(ModelMessage::framework_user(
        UserMessageKind::ContextState,
        AGENTS,
    ));
    messages.push(ModelMessage::user_text(FOLLOW_UP));
    // This is the intended successful first follow-up, not the incorrect listing observed
    // there in the reproduction. The next authored request must quote the existing handle.
    messages.push(ModelMessage::assistant_text(FOLLOW_UP_RESULT));
    messages.push(ModelMessage::user_text(LISTING));
    let result = answer_from_real_catalog(messages, &[OPENING, FOLLOW_UP, LISTING]).await;
    assert_eq!(
        result.tool_calls().count(),
        0,
        "a listing request cannot resume a child with an uncaptured, empty agent ID"
    );
    assert_eq!(result.text(), AGENTS);
}

#[tokio::test]
async fn constructed_remote_race_cancelled_history_selects_followup_instead_of_waiting_again() {
    // Source-constructed counterpart: the remote-race native journey is still unqualified.
    let mut messages = cancelled_history(RACE_OPENING, "race-sleepers", RACE_JS);
    messages.push(ModelMessage::framework_user(
        UserMessageKind::ContextState,
        AGENTS,
    ));
    messages.push(ModelMessage::user_text(RACE_FOLLOW_UP));
    let result = answer_from_real_catalog(messages, &[RACE_OPENING, RACE_FOLLOW_UP]).await;
    assert_eq!(
        result.tool_calls().count(),
        0,
        "the generic delegated-wait catalog marker cannot replace the requested follow-up"
    );
    assert_eq!(result.text(), "CANCELLATION-RACE-FOLLOW-UP-OK");
}
