//! Port of eve's `harness/prompt-cache-accounting.test.ts`: a deterministic replay of two
//! production benchmark traces through an Anthropic prefix-cache accounting simulator.
//!
//! The simulator implements Anthropic's prefix-cache rules: `cache_read` is the previously cached
//! prefix (when it still prefixes the request and ends at or before the last breakpoint),
//! `cache_write` the tokens between the read prefix and the last breakpoint, and `input` the
//! tokens after the last breakpoint. The legacy placement (last assistant + last user, tool
//! messages skipped) reproduces the traces' recorded `turn_usage` token-for-token; the fixed
//! placement ([`apply_conversation_cache_control`]) eliminates all uncached input.
//!
//! Convention: 1 character = 1 token. eve's per-scenario `describe` blocks become one test per
//! (scenario, case) pair, suffixed with the trace id.

use adam_model::prompt_cache::{anthropic_cache_marker, apply_conversation_cache_control};
use adam_protocol::{JsonObject, ModelMessage};
use serde_json::{Value as JsonValue, json};

fn message(value: JsonValue) -> ModelMessage {
    serde_json::from_value(value).expect("model message")
}

fn user_message(tokens: usize) -> ModelMessage {
    message(json!({ "role": "user", "content": "x".repeat(tokens) }))
}

fn assistant_message(tokens: usize) -> ModelMessage {
    message(json!({ "role": "assistant", "content": "x".repeat(tokens) }))
}

fn tool_results_message(outputs: &[String], tool_name: &str) -> ModelMessage {
    let content: Vec<JsonValue> = outputs
        .iter()
        .enumerate()
        .map(|(index, text)| {
            json!({
                "type": "tool-result",
                "toolCallId": if outputs.len() == 1 && tool_name == "fetch" { "call".to_string() } else { format!("call-{index}") },
                "toolName": tool_name,
                "output": { "type": "text", "value": text },
            })
        })
        .collect();
    message(json!({ "role": "tool", "content": content }))
}

fn tool_result_message(tokens: usize) -> ModelMessage {
    tool_results_message(&["x".repeat(tokens)], "fetch")
}

fn tokens_of(message: &ModelMessage) -> usize {
    let value = serde_json::to_value(message).expect("serializes");
    match &value["content"] {
        JsonValue::String(text) => text.len(),
        JsonValue::Array(parts) => parts
            .iter()
            .map(|part| match part["type"].as_str() {
                Some("text") => part["text"].as_str().map_or(0, str::len),
                Some("tool-result") if part["output"]["type"] == "text" => {
                    part["output"]["value"].as_str().map_or(0, str::len)
                }
                _ => 0,
            })
            .sum(),
        _ => 0,
    }
}

fn is_marked(message: &ModelMessage) -> bool {
    let value = serde_json::to_value(message).expect("serializes");
    !value["providerOptions"]["anthropic"]["cacheControl"].is_null()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TurnUsage {
    input: usize,
    cache_read: usize,
    cache_write: usize,
}

const fn turn(input: usize, cache_read: usize, cache_write: usize) -> TurnUsage {
    TurnUsage {
        input,
        cache_read,
        cache_write,
    }
}

struct PrefixCacheAccounting {
    cached_prefix_tokens: usize,
}

impl PrefixCacheAccounting {
    /// Accounts one request; `base_tokens` models the system prompt and tool definitions, which
    /// the harness always covers with their own breakpoints.
    fn request(&mut self, base_tokens: usize, messages: &[ModelMessage]) -> TurnUsage {
        let mut total = base_tokens;
        let mut last_breakpoint = base_tokens;
        for message in messages {
            total += tokens_of(message);
            if is_marked(message) {
                last_breakpoint = total;
            }
        }
        let cache_read = self.cached_prefix_tokens.min(last_breakpoint);
        let usage = turn(
            total - last_breakpoint,
            cache_read,
            last_breakpoint - cache_read,
        );
        self.cached_prefix_tokens = self.cached_prefix_tokens.max(last_breakpoint);
        usage
    }
}

type Strategy = fn(&[ModelMessage], &JsonObject) -> Vec<ModelMessage>;

fn with_marker(message: &ModelMessage, marker: &JsonObject) -> ModelMessage {
    let mut value = serde_json::to_value(message).expect("serializes");
    let options = value
        .as_object_mut()
        .expect("object")
        .entry("providerOptions")
        .or_insert_with(|| json!({}));
    for (key, entry) in marker {
        options[key] = entry.clone();
    }
    serde_json::from_value(value).expect("model message")
}

/// The pre-fix placement, preserved to prove the regression.
fn legacy(messages: &[ModelMessage], marker: &JsonObject) -> Vec<ModelMessage> {
    let mut out = messages.to_vec();
    let (mut found_assistant, mut found_user) = (false, false);
    for index in (0..out.len()).rev() {
        if found_assistant && found_user {
            break;
        }
        match &out[index] {
            ModelMessage::Assistant { .. } if !found_assistant => {
                out[index] = with_marker(&out[index], marker);
                found_assistant = true;
            }
            ModelMessage::User { .. } if !found_user => {
                out[index] = with_marker(&out[index], marker);
                found_user = true;
            }
            _ => {}
        }
    }
    out
}

fn fixed(messages: &[ModelMessage], marker: &JsonObject) -> Vec<ModelMessage> {
    let mut out = messages.to_vec();
    apply_conversation_cache_control(&mut out, marker);
    out
}

struct TraceScenario {
    system_and_tools: usize,
    user_task: usize,
    warm_prefix: usize,
    assistant_turns: &'static [usize],
    tool_results: &'static [usize],
    observed: &'static [TurnUsage],
    legacy_served_from_cache: f64,
    fixed_served_from_cache: f64,
}

/// `3c803a51 (claude-fable-5)`.
const TRACE_3C803A51: TraceScenario = TraceScenario {
    system_and_tools: 4565,
    user_task: 782,
    warm_prefix: 4565,
    assistant_turns: &[168, 180, 127, 151],
    tool_results: &[4466, 568, 7702, 19286],
    observed: &[
        turn(2, 4565, 782),
        turn(4466, 5347, 168),
        turn(568, 5515, 4646),
        turn(7702, 10161, 695),
        turn(19286, 10856, 7853),
    ],
    legacy_served_from_cache: 0.441157,
    fixed_served_from_cache: 0.595327,
};

/// `e7757164 (claude-haiku-4-5)`.
const TRACE_E7757164: TraceScenario = TraceScenario {
    system_and_tools: 4179,
    user_task: 0,
    warm_prefix: 0,
    assistant_turns: &[222, 205, 217, 165, 160, 167],
    tool_results: &[8149, 3547, 8144, 16433, 9911, 23482],
    observed: &[
        turn(3, 0, 4179),
        turn(8149, 4179, 222),
        turn(3547, 4401, 8354),
        turn(8144, 12755, 3764),
        turn(16433, 16519, 8309),
        turn(9911, 24828, 16593),
        turn(23482, 41421, 10078),
    ],
    legacy_served_from_cache: 0.46213,
    fixed_served_from_cache: 0.667148,
};

fn replay_tool_loop(scenario: &TraceScenario, strategy: Strategy) -> Vec<TurnUsage> {
    let marker = anthropic_cache_marker();
    let mut accounting = PrefixCacheAccounting {
        cached_prefix_tokens: scenario.warm_prefix,
    };
    let mut history = vec![user_message(scenario.user_task)];
    let mut usage = Vec::new();
    for index in 0..scenario.observed.len() {
        usage.push(accounting.request(scenario.system_and_tools, &strategy(&history, &marker)));
        if index < scenario.observed.len() - 1 {
            history.push(assistant_message(scenario.assistant_turns[index]));
            history.push(tool_result_message(scenario.tool_results[index]));
        }
    }
    usage
}

fn served_from_cache(usage: &[TurnUsage]) -> f64 {
    let read: usize = usage.iter().map(|turn| turn.cache_read).sum();
    let uncached: usize = usage.iter().map(|turn| turn.input + turn.cache_write).sum();
    read as f64 / (read + uncached) as f64
}

fn input_cache_rate(usage: &[TurnUsage]) -> f64 {
    let read: usize = usage.iter().map(|turn| turn.cache_read).sum();
    let input: usize = usage.iter().map(|turn| turn.input).sum();
    read as f64 / (read + input) as f64
}

/// `toBeCloseTo(expected, 5)`.
fn assert_close(actual: f64, expected: f64) {
    assert!(
        (actual - expected).abs() < 0.5e-5,
        "{actual} is not close to {expected}"
    );
}

fn legacy_placement_reproduces_the_recorded_turn_usage_token_for_token(scenario: &TraceScenario) {
    let usage = replay_tool_loop(scenario, legacy);
    assert_eq!(usage[0].cache_read, scenario.observed[0].cache_read);
    assert_eq!(usage[0].cache_write, scenario.observed[0].cache_write);
    assert_eq!(&usage[1..], &scenario.observed[1..]);
}

fn legacy_placement_yields_the_exact_reported_served_from_cache_percentage(
    scenario: &TraceScenario,
) {
    let simulated = served_from_cache(&replay_tool_loop(scenario, legacy));
    let observed = served_from_cache(scenario.observed);
    assert!((simulated - observed).abs() < 0.001);
    assert_close(simulated, scenario.legacy_served_from_cache);
}

fn fixed_placement_yields_the_exact_predicted_served_from_cache_percentage(
    scenario: &TraceScenario,
) {
    assert_close(
        served_from_cache(&replay_tool_loop(scenario, fixed)),
        scenario.fixed_served_from_cache,
    );
}

fn fixed_placement_eliminates_uncached_input_entirely_on_the_same_workload(
    scenario: &TraceScenario,
) {
    for turn in replay_tool_loop(scenario, fixed) {
        assert_eq!(turn.input, 0);
    }
}

fn fixed_placement_writes_every_token_exactly_once_accounting_optimum(scenario: &TraceScenario) {
    let usage = replay_tool_loop(scenario, fixed);
    let final_request_tokens = scenario.system_and_tools
        + scenario.user_task
        + scenario.assistant_turns.iter().sum::<usize>()
        + scenario.tool_results.iter().sum::<usize>();
    let total_writes =
        scenario.warm_prefix + usage.iter().map(|turn| turn.cache_write).sum::<usize>();
    assert_eq!(total_writes, final_request_tokens);
}

fn fixed_placement_beats_legacy_served_from_cache_on_the_same_workload(scenario: &TraceScenario) {
    let legacy = served_from_cache(&replay_tool_loop(scenario, legacy));
    let fixed = served_from_cache(&replay_tool_loop(scenario, fixed));
    assert!(fixed > legacy, "{fixed} <= {legacy}");
}

macro_rules! scenario_cases {
    ($($case:ident),* $(,)?) => {
        mod trace_3c803a51 {
            $(
                #[test]
                fn $case() {
                    super::$case(&super::TRACE_3C803A51);
                }
            )*
        }
        mod trace_e7757164 {
            $(
                #[test]
                fn $case() {
                    super::$case(&super::TRACE_E7757164);
                }
            )*
        }
    };
}

scenario_cases!(
    legacy_placement_reproduces_the_recorded_turn_usage_token_for_token,
    legacy_placement_yields_the_exact_reported_served_from_cache_percentage,
    fixed_placement_yields_the_exact_predicted_served_from_cache_percentage,
    fixed_placement_eliminates_uncached_input_entirely_on_the_same_workload,
    fixed_placement_writes_every_token_exactly_once_accounting_optimum,
    fixed_placement_beats_legacy_served_from_cache_on_the_same_workload,
);

// --- grep-heavy coding session ----------------------------------------------------------------

fn grep_output(query: &str, matches: usize) -> String {
    (0..matches)
        .map(|i| {
            format!(
                "src/module-{}/file-{}.ts:{}:  const {query}Result{i} = resolve{}({query}, ctx.session);",
                i % 23,
                i % 7,
                100 + i,
                i % 5
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

struct GrepStep {
    commentary: usize,
    results: Vec<String>,
}

fn grep_session() -> Vec<GrepStep> {
    vec![
        GrepStep {
            commentary: 140,
            results: vec![grep_output("applyConversationCacheControl", 80)],
        },
        GrepStep {
            commentary: 130,
            results: vec![grep_output("cacheControl", 340)],
        },
        GrepStep {
            commentary: 160,
            results: vec![
                grep_output("providerOptions", 200),
                grep_output("ephemeral", 190),
                grep_output("breakpoint", 210),
            ],
        },
        GrepStep {
            commentary: 120,
            results: vec![grep_output("prepareStep", 130)],
        },
        GrepStep {
            commentary: 150,
            results: vec![grep_output("toolResult", 760)],
        },
    ]
}

const GREP_BASE_TOKENS: usize = 3200;
const GREP_TASK_TOKENS: usize = 900;

fn replay_grep_session(strategy: Strategy) -> Vec<TurnUsage> {
    let marker = anthropic_cache_marker();
    let mut accounting = PrefixCacheAccounting {
        cached_prefix_tokens: 0,
    };
    let mut history = vec![user_message(GREP_TASK_TOKENS)];
    let mut usage = Vec::new();
    for step in grep_session() {
        usage.push(accounting.request(GREP_BASE_TOKENS, &strategy(&history, &marker)));
        history.push(assistant_message(step.commentary));
        history.push(tool_results_message(&step.results, "grep"));
    }
    usage.push(accounting.request(GREP_BASE_TOKENS, &strategy(&history, &marker)));
    usage
}

fn total_grep_tokens() -> usize {
    grep_session()
        .iter()
        .flat_map(|step| step.results.iter())
        .map(String::len)
        .sum()
}

#[test]
fn legacy_placement_bills_every_grep_result_at_the_uncached_rate_exactly_once() {
    let usage = replay_grep_session(legacy);
    let uncached: usize = usage.iter().map(|turn| turn.input).sum();
    assert_eq!(uncached, total_grep_tokens());
}

#[test]
fn legacy_placement_caps_the_input_cache_rate_near_50() {
    let rate = input_cache_rate(&replay_grep_session(legacy));
    assert!(rate > 0.4 && rate < 0.6, "{rate}");
}

#[test]
fn fixed_placement_never_bills_a_grep_result_uncached() {
    let usage = replay_grep_session(fixed);
    for turn in &usage {
        assert_eq!(turn.input, 0);
    }
    assert!(input_cache_rate(&usage) > 0.99);
}

#[test]
fn fixed_placement_covers_parallel_tool_results_with_one_trailing_breakpoint() {
    let usage = replay_grep_session(fixed);
    for index in 1..usage.len() {
        assert_eq!(
            usage[index].cache_read,
            usage[index - 1].cache_read + usage[index - 1].cache_write
        );
    }
    let final_request_tokens = GREP_BASE_TOKENS
        + GREP_TASK_TOKENS
        + grep_session()
            .iter()
            .map(|step| step.commentary)
            .sum::<usize>()
        + total_grep_tokens();
    let total_writes: usize = usage.iter().map(|turn| turn.cache_write).sum();
    assert_eq!(total_writes, final_request_tokens);
}
