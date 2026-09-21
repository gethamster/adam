use adam_evals::EvalAssertions;
use adam_evals::expect::equals;
use adam_evals::r#match::{EventMatch, InputRequestMatchOptions, SubagentCallMatchOptions};
use adam_evals::types::SubagentStatus;

const GOOG_PRICE: &str = "178.92";

/// Parent/child HITL proxying: the stock-price subagent's tool approval (`approval: once()`)
/// surfaces on the parent stream, the approval routes back down, and the child's result splices
/// into the parent reply. Parking is server-side.
#[adam::eval(
    description: "Subagent tool approval proxied through the parent session.",
    timeout_ms: 90_000
)]
async fn hitl(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let started = t
        .send_text(
            "Call the stock-price subagent exactly once with message 'Call the get_stock_price \
             tool exactly once with ticker \"GOOG\". After it returns, do not call any tool \
             again; return the result.'. After that single subagent call finishes, do not call \
             any subagent or tool again; include the exact stock price in your final reply.",
        )
        .await?;
    started.event(
        EventMatch::new("action.result")
            .count(1)
            .data(adam::serde_json::json!({
                "result": {
                    "kind": "tool-result",
                    "toolName": "stock-price",
                    "output": { "status": "working" }
                }
            })),
    );

    // Background delegation returns its receipt first. The child's approval then wakes the
    // parent in a separate server-initiated turn.
    let session = started.session.clone();
    let has_stock_price_request = |session: &adam_evals::EvalSession| {
        session
            .pending_input_requests()
            .iter()
            .any(|request| request.action.tool_name == "get_stock_price")
    };
    let mut found = has_stock_price_request(&session);
    for _ in 0..5 {
        if found {
            break;
        }
        let index = session.client_state().stream_index;
        let turn = session.watch_turn(Some(index))?.result().await?;
        turn.no_failed_actions();
        found = has_stock_price_request(&session);
    }
    if !found {
        return Err(adam_evals::EvalAbort::failed(
            "Subagent did not surface input for tool \"get_stock_price\" after five turns.",
        ));
    }
    session.require_input_request(InputRequestMatchOptions {
        tool_name: Some("get_stock_price".to_string()),
        ..Default::default()
    })?;
    let resumed = session.respond_all("approve").await?;
    t.check(
        adam::serde_json::json!(resumed.input_requests.len()),
        equals(adam::serde_json::json!(0)),
    );
    resumed.no_failed_actions();

    let completed = if resumed
        .message
        .as_deref()
        .is_some_and(|message| message.contains(GOOG_PRICE))
    {
        resumed
    } else {
        let mut found_turn = None;
        let mut cursor = resumed.session.clone();
        for _ in 0..5 {
            let index = cursor.client_state().stream_index;
            let turn = cursor.watch_turn(Some(index))?.result().await?;
            turn.no_failed_actions();
            let matched = turn
                .message
                .as_deref()
                .is_some_and(|message| message.contains(GOOG_PRICE));
            cursor = turn.session.clone();
            if matched {
                found_turn = Some(turn);
                break;
            }
        }
        found_turn.ok_or_else(|| {
            adam_evals::EvalAbort::failed(
                "Subagent result did not reach the parent after five turns.",
            )
        })?
    };
    completed.message_includes(GOOG_PRICE);

    t.succeeded();
    t.called_subagent(
        "stock-price",
        SubagentCallMatchOptions {
            count: Some(1.into()),
            status: Some(SubagentStatus::Completed),
        ..Default::default()
        },
    );
    t.no_failed_actions();
    crate::golden::assert_conforms("agent-subagents-hitl", "hitl", &completed.events);
    Ok(())
}
