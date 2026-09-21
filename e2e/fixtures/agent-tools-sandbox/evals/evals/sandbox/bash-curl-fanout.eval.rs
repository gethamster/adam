use adam_evals::EvalAssertions;
use adam_protocol::action_types::RuntimeActionResult;
use adam_protocol::message::StreamEvent;
use adam_protocol::message::StreamEventBody;

/// Mirrors `agent/sandbox/sandbox.rs`: the fanout barrier server's URL and the barrier size it
/// releases at.
const FANOUT_BARRIER_SERVER_URL: &str = "http://127.0.0.1:43100/barrier";
const BASH_TOOL: &str = "bash";
const MINIMUM_CURL_CALLS: usize = 10;

const REQUESTS: [(&str, &str); 10] = [
    ("curl-01", "Vercel AI Gateway documentation"),
    ("curl-02", "Anthropic Claude API documentation"),
    ("curl-03", "OpenAI API documentation"),
    ("curl-04", "Node.js fetch documentation"),
    ("curl-05", "React useEffect documentation"),
    ("curl-06", "TypeScript handbook generics"),
    ("curl-07", "MDN Fetch API documentation"),
    ("curl-08", "GitHub Actions documentation"),
    ("curl-09", "AWS Lambda documentation"),
    ("curl-10", "Google Search Central documentation"),
];

fn command_for(label: &str, query: &str) -> String {
    // Queries here are fixed constants containing only letters and spaces, so a bare
    // space-to-`%20` substitution is a faithful (if minimal) stand-in for `URLSearchParams`.
    let encoded_query = query.replace(' ', "%20");
    format!(
        "curl -fsS --max-time 30 '{FANOUT_BARRIER_SERVER_URL}?label={label}&q={encoded_query}'"
    )
}

/// Drives ten parallel `bash` tool calls, each a `curl` against the sandbox's fanout-barrier
/// server, and asserts all ten reached the barrier concurrently (matching eve's
/// `evals/sandbox/bash-curl-fanout.eval.ts`).
#[adam::eval(description: "Sandbox Bash: at least ten curls reach a concurrency barrier.")]
async fn bash_curl_fanout(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let mut lines = vec![
        format!("Call the `{BASH_TOOL}` tool at least {MINIMUM_CURL_CALLS} separate times in one tool-use step."),
        "Run every command below at least once. If you make extra calls, repeat a command below.".to_string(),
        "Do not combine commands, use a loop, or background a process.".to_string(),
    ];
    for (label, query) in REQUESTS {
        lines.push(format!("{label}: `{}`", command_for(label, query)));
    }
    lines.push("After all commands return, reply with exactly: curl fanout complete".to_string());

    let turn = t.send_text(&lines.join("\n")).await?;
    turn.expect_ok()?;
    t.succeeded();
    turn.called_tool(BASH_TOOL, Default::default());
    turn.no_failed_actions();
    turn.events_satisfy(
        "at least ten Bash curls reach the concurrency barrier",
        |events| curl_calls_reach_barrier(events),
    );
    Ok(())
}

struct CurlBarrierResult {
    label: String,
    query: String,
    concurrent_calls_at_release: u64,
}

fn curl_calls_reach_barrier(events: &[StreamEvent]) -> bool {
    let results = curl_barrier_results(events);
    let expected: std::collections::HashMap<&str, &str> = REQUESTS.iter().copied().collect();

    results.len() >= MINIMUM_CURL_CALLS
        && expected.len() == REQUESTS.len()
        && REQUESTS.iter().all(|(label, query)| {
            results
                .iter()
                .any(|result| result.label == *label && result.query == *query)
        })
        && results.iter().all(|result| {
            expected.get(result.label.as_str()) == Some(&result.query.as_str())
                && result.concurrent_calls_at_release == MINIMUM_CURL_CALLS as u64
        })
}

fn curl_barrier_results(events: &[StreamEvent]) -> Vec<CurlBarrierResult> {
    events
        .iter()
        .filter_map(|event| {
            let StreamEventBody::ActionResult(data) = &event.body else {
                return None;
            };
            let RuntimeActionResult::ToolResult(result) = &data.result else {
                return None;
            };
            if result.tool_name != BASH_TOOL {
                return None;
            }
            parse_curl_barrier_result(&result.output)
        })
        .collect()
}

fn parse_curl_barrier_result(output: &adam_protocol::JsonValue) -> Option<CurlBarrierResult> {
    let stdout = output.get("stdout")?.as_str()?;
    for line in stdout.lines() {
        let Ok(parsed) = serde_json::from_str::<adam_protocol::JsonValue>(line) else {
            continue;
        };
        let label = parsed.get("label").and_then(|v| v.as_str());
        let query = parsed.get("query").and_then(|v| v.as_str());
        let concurrent_calls_at_release =
            parsed.get("concurrentCallsAtRelease").and_then(|v| v.as_u64());
        if let (Some(label), Some(query), Some(concurrent_calls_at_release)) =
            (label, query, concurrent_calls_at_release)
        {
            return Some(CurlBarrierResult {
                label: label.to_string(),
                query: query.to_string(),
                concurrent_calls_at_release,
            });
        }
    }
    None
}
