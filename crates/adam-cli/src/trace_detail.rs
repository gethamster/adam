//! Span-level detail rendering and trace-level usage aggregation for `adam traces`
//! (`cli/commands/trace-detail.ts`).
//!
//! Kept separate from the command module: the tree renderer stays compact while these helpers
//! answer "what does this span carry" — inline metric chips for tree rows, the `--verbose`
//! per-span block, and the usage/cost totals summarized in the trace header.
//!
//! adam's local trace spool records OpenTelemetry status and kind by name (`"error"`,
//! `"Server"`) where eve records their numeric codes (`2`, `2`); the mapping is the same.

use adam_tracing::local_trace_reader::LocalTraceSpan;
use adam_tui::stream_format::format_compact_token_count;
use adam_tui::traces::trace_content::format_attribute_content;
use serde_json::Value;

use crate::traces::{duration_ms, format_elapsed, started_at};
use crate::ui::sanitize_for_terminal;

/// Usage and cost totals aggregated over a trace's `agent.step` spans (`LocalTraceSummary`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LocalTraceSummary {
    pub cache_read_tokens: f64,
    pub cache_write_tokens: f64,
    /// Total gateway cost in USD; `None` when no span reported cost.
    pub cost_usd: Option<f64>,
    pub error_count: usize,
    pub input_tokens: f64,
    /// Distinct model ids seen on any span, first-seen order.
    pub models: Vec<String>,
    pub output_tokens: f64,
}

/// Whether the span ended in an error (eve: `statusCode === 2`).
pub fn is_error_span(span: &LocalTraceSpan) -> bool {
    span.status_code.eq_ignore_ascii_case("error") || span.status_code == "2"
}

/// Compact metrics for one tree row (`spanMetricChips`): token chips (`↑1.4K`/`↓213`) and cost
/// (`$0.0031`), only for attributes the span actually carries. Raw values: callers sanitize for
/// their output surface.
pub fn span_metric_chips(span: &LocalTraceSpan) -> Vec<String> {
    let mut chips = Vec::new();
    if let Some(input) = number_attribute(span, "agent.usage.input_tokens") {
        chips.push(format!("↑{}", compact(input)));
    }
    if let Some(output) = number_attribute(span, "agent.usage.output_tokens") {
        chips.push(format!("↓{}", compact(output)));
    }
    if let Some(cost) = span_cost_usd(span) {
        chips.push(format_cost_usd(cost));
    }
    chips
}

/// Aggregates usage, cost, models, and errors across one trace (`summarizeLocalTrace`). Only
/// `agent.step` spans contribute usage: model spans carry the same counters and a subagent's
/// totals already appear as its own step spans, so summing anything else would double-count.
pub fn summarize_local_trace(spans: &[LocalTraceSpan]) -> LocalTraceSummary {
    let mut summary = LocalTraceSummary::default();
    for span in spans {
        let model = string_attribute(span, "agent.model.id")
            .or_else(|| string_attribute(span, "gen_ai.request.model"));
        if let Some(model) = model
            && !summary.models.iter().any(|seen| seen == model)
        {
            summary.models.push(model.to_string());
        }
        if is_error_span(span) {
            summary.error_count += 1;
        }
        if span.name != "agent.step" {
            continue;
        }
        summary.input_tokens += number_attribute(span, "agent.usage.input_tokens").unwrap_or(0.0);
        summary.output_tokens += number_attribute(span, "agent.usage.output_tokens").unwrap_or(0.0);
        summary.cache_read_tokens += number_attribute(span, "agent.usage.cache_read_tokens")
            .or_else(|| number_attribute(span, "gen_ai.usage.cache_read.input_tokens"))
            .unwrap_or(0.0);
        summary.cache_write_tokens += number_attribute(span, "agent.usage.cache_write_tokens")
            .or_else(|| number_attribute(span, "gen_ai.usage.cache_write.input_tokens"))
            .or_else(|| number_attribute(span, "gen_ai.usage.cache_creation.input_tokens"))
            .unwrap_or(0.0);
        if let Some(cost) = span_cost_usd(span) {
            summary.cost_usd = Some(summary.cost_usd.unwrap_or(0.0) + cost);
        }
    }
    summary
}

/// One-line `Tokens` header value (`formatTokenSummary`): `↑1.2K in · ↓340 out · 1.1K cached`.
pub fn format_token_summary(summary: &LocalTraceSummary) -> String {
    let mut parts = vec![
        format!("↑{} in", compact(summary.input_tokens)),
        format!("↓{} out", compact(summary.output_tokens)),
    ];
    if summary.cache_read_tokens > 0.0 {
        parts.push(format!("{} cached", compact(summary.cache_read_tokens)));
    }
    if summary.cache_write_tokens > 0.0 {
        parts.push(format!(
            "{} cache write",
            compact(summary.cache_write_tokens)
        ));
    }
    parts.join(" · ")
}

/// Formats a USD cost (`formatCostUsd`): `$1.50` at scale, `$0.0031` for typical spans.
pub fn format_cost_usd(cost_usd: f64) -> String {
    if cost_usd >= 1.0 {
        format!("${cost_usd:.2}")
    } else {
        format!("${cost_usd:.4}")
    }
}

/// Options for [`render_span_detail_tree`].
pub struct SpanDetailOptions<'a> {
    /// Whether child span rows follow the detail entries (keeps the last entry open).
    pub children_follow: bool,
    /// The tree margin the span's own row sits under.
    pub margin: &'a str,
    /// Dims tree chrome and detail lines.
    pub mute: &'a dyn Fn(&str) -> String,
    /// The terminal width.
    pub width: usize,
}

/// The `--verbose` block for one span (`renderSpanDetailTree`): facts (status, timing, ids),
/// every attribute sorted with payloads rendered as transcripts/pretty JSON, then every event
/// with its offset from span start, as `tree(1)`-style entries beneath the span's row.
pub fn render_span_detail_tree(
    span: &LocalTraceSpan,
    options: &SpanDetailOptions<'_>,
) -> Vec<String> {
    let entries = span_detail_entries(
        span,
        options
            .width
            .saturating_sub(options.margin.chars().count())
            .saturating_sub(3),
    );
    let mut lines = Vec::new();
    let count = entries.len();
    for (index, entry) in entries.iter().enumerate() {
        let last = index + 1 == count && !options.children_follow;
        emit(
            entry,
            options.margin,
            if last { "└─ " } else { "├─ " },
            options.mute,
            &mut lines,
        );
    }
    lines
}

fn emit(
    entry: &SpanDetailEntry,
    margin: &str,
    connector: &str,
    mute: &dyn Fn(&str) -> String,
    lines: &mut Vec<String>,
) {
    lines.push(mute(&format!("{margin}{connector}{}", entry.head)));
    let child_margin = format!(
        "{margin}{}",
        if connector == "└─ " {
            "   "
        } else {
            "│  "
        }
    );
    for line in &entry.lines {
        lines.push(mute(&format!("{child_margin}  {line}")));
    }
    let count = entry.entries.len();
    for (index, nested) in entry.entries.iter().enumerate() {
        let connector = if index + 1 == count {
            "└─ "
        } else {
            "├─ "
        };
        emit(nested, &child_margin, connector, mute, lines);
    }
}

/// One entry in a span's detail block: a head line plus nested content.
struct SpanDetailEntry {
    head: String,
    /// Payload content, rendered on a plain margin under the head.
    lines: Vec<String>,
    /// Structural sub-entries (span events), rendered with connectors.
    entries: Vec<SpanDetailEntry>,
}

fn entry(head: String, lines: Vec<String>) -> SpanDetailEntry {
    SpanDetailEntry {
        head,
        lines,
        entries: Vec::new(),
    }
}

fn attribute_block(key: &str, value: &Value, width: usize) -> Vec<String> {
    let text = match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    };
    // Detail lines are dimmed wholesale at emit time, so payloads get the identity style.
    format_attribute_content(key, &text, |text| text.into(), width)
        .iter()
        .map(ToString::to_string)
        .collect()
}

fn span_detail_entries(span: &LocalTraceSpan, width: usize) -> Vec<SpanDetailEntry> {
    let attr_width = width.max(40);
    let mut entries = Vec::new();
    let error = is_error_span(span);
    let status = match (&span.status_message, error) {
        (Some(message), true) => format!("ERROR — {}", sanitize_for_terminal(message)),
        (None, true) => "ERROR".to_string(),
        _ => "ok".to_string(),
    };
    entries.push(entry(format!("status: {status}"), Vec::new()));
    entries.push(entry(
        format!(
            "duration: {}",
            format_elapsed(duration_ms(span.start_time_ns, span.end_time_ns))
        ),
        Vec::new(),
    ));
    entries.push(entry(
        format!("started: {}", started_at(span.start_time_ns)),
        Vec::new(),
    ));
    entries.push(entry(format!("span: {}", span.span_id), Vec::new()));
    if let Some(parent) = &span.parent_span_id {
        entries.push(entry(format!("parent: {parent}"), Vec::new()));
    }
    if let Some(scope) = &span.scope {
        entries.push(entry(
            format!("scope: {}", sanitize_for_terminal(scope)),
            Vec::new(),
        ));
    }
    if let Some(kind) = span.kind.as_deref().and_then(span_kind) {
        entries.push(entry(format!("kind: {kind}"), Vec::new()));
    }

    let mut keys: Vec<&String> = span.attributes.keys().collect();
    keys.sort();
    for key in keys {
        let block = attribute_block(key, &span.attributes[key], attr_width.saturating_sub(2));
        let clean_key = sanitize_for_terminal(key);
        if block.len() == 1 {
            entries.push(entry(format!("{clean_key}: {}", block[0]), Vec::new()));
        } else {
            entries.push(entry(format!("{clean_key}:"), block));
        }
    }

    if !span.events.is_empty() {
        let nested = span
            .events
            .iter()
            .map(|event| {
                let offset = duration_ms(span.start_time_ns, event.time_ns).max(0.0);
                let mut lines = Vec::new();
                let mut keys: Vec<&String> = event.attributes.keys().collect();
                keys.sort();
                for key in keys {
                    let block =
                        attribute_block(key, &event.attributes[key], attr_width.saturating_sub(6));
                    let clean_key = sanitize_for_terminal(key);
                    if block.len() == 1 {
                        lines.push(format!("{clean_key}: {}", block[0]));
                    } else {
                        lines.push(format!("{clean_key}:"));
                        lines.extend(block.iter().map(|line| format!("  {line}")));
                    }
                }
                entry(
                    format!(
                        "{}  +{}",
                        sanitize_for_terminal(&event.name),
                        format_elapsed(offset)
                    ),
                    lines,
                )
            })
            .collect();
        entries.push(SpanDetailEntry {
            head: "events:".to_string(),
            lines: Vec::new(),
            entries: nested,
        });
    }
    entries
}

fn span_cost_usd(span: &LocalTraceSpan) -> Option<f64> {
    number_attribute(span, "gen_ai.usage.gateway_cost")
        .or_else(|| number_attribute(span, "gen_ai.usage.cost"))
}

/// eve's `spanKind`; `None` for `internal` (and unset), which the block omits.
fn span_kind(kind: &str) -> Option<String> {
    match kind.to_ascii_lowercase().as_str() {
        "internal" | "1" | "" => None,
        "server" | "2" => Some("server".into()),
        "client" | "3" => Some("client".into()),
        "producer" | "4" => Some("producer".into()),
        "consumer" | "5" => Some("consumer".into()),
        _ => Some(format!("unknown ({kind})")),
    }
}

fn number_attribute(span: &LocalTraceSpan, key: &str) -> Option<f64> {
    match span.attributes.get(key)? {
        Value::Number(number) => number.as_f64(),
        Value::String(text) if !text.is_empty() => text
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|value| value.is_finite()),
        _ => None,
    }
}

fn string_attribute<'a>(span: &'a LocalTraceSpan, key: &str) -> Option<&'a str> {
    match span.attributes.get(key)? {
        Value::String(text) if !text.is_empty() => Some(text.as_str()),
        _ => None,
    }
}

fn compact(count: f64) -> String {
    format_compact_token_count(count.max(0.0).round() as u64)
}

#[cfg(test)]
mod tests {
    use adam_tracing::local_trace_reader::LocalTraceSpanEvent;
    use serde_json::json;

    use super::*;

    fn span() -> LocalTraceSpan {
        LocalTraceSpan {
            attributes: serde_json::Map::new(),
            end_time_ns: 20_000_000,
            events: Vec::new(),
            kind: None,
            name: "agent.step".into(),
            parent_span_id: None,
            scope: None,
            span_id: "a".repeat(16),
            start_time_ns: 10_000_000,
            status_code: "unset".into(),
            status_message: None,
            trace_id: "1".repeat(32),
        }
    }

    fn with(attributes: serde_json::Value) -> LocalTraceSpan {
        LocalTraceSpan {
            attributes: attributes.as_object().expect("object").clone(),
            ..span()
        }
    }

    fn mute(text: &str) -> String {
        text.to_string()
    }

    fn options(children_follow: bool, margin: &str) -> SpanDetailOptions<'_> {
        SpanDetailOptions {
            children_follow,
            margin,
            mute: &mute,
            width: 80,
        }
    }

    /// "emits token and cost chips only when present"
    #[test]
    fn emits_token_and_cost_chips_only_when_present() {
        assert_eq!(
            span_metric_chips(&with(json!({
                "agent.usage.input_tokens": 1400,
                "agent.usage.output_tokens": 213,
                "gen_ai.usage.gateway_cost": 0.0031,
            }))),
            vec!["↑1.4K", "↓213", "$0.0031"]
        );
        assert!(span_metric_chips(&span()).is_empty());
        assert!(
            span_metric_chips(&LocalTraceSpan {
                name: "ai.toolCall".into(),
                ..span()
            })
            .is_empty()
        );
    }

    /// "prefers gateway cost over provider cost and parses string ints"
    #[test]
    fn prefers_gateway_cost_over_provider_cost_and_parses_string_ints() {
        assert_eq!(
            span_metric_chips(&with(
                json!({"gen_ai.usage.cost": 0.5, "agent.usage.input_tokens": "900"})
            )),
            vec!["↑900", "$0.5000"]
        );
    }

    /// "sums usage over agent.step spans only, avoiding double counts"
    #[test]
    fn sums_usage_over_agent_step_spans_only_avoiding_double_counts() {
        let summary = summarize_local_trace(&[
            with(json!({
                "agent.model.id": "gpt-5",
                "agent.usage.input_tokens": 1000,
                "agent.usage.output_tokens": 100,
                "agent.usage.cache_read_tokens": 800,
                "gen_ai.usage.cost": 0.01,
            })),
            // Same usage repeated on the model span must not double-count.
            LocalTraceSpan {
                name: "ai.streamText.doStream".into(),
                ..with(json!({
                    "agent.usage.input_tokens": 1000,
                    "agent.usage.output_tokens": 100,
                    "gen_ai.request.model": "gpt-5",
                }))
            },
            with(json!({
                "agent.model.id": "claude-sonnet-4",
                "agent.usage.input_tokens": 500,
                "agent.usage.output_tokens": 50,
            })),
        ]);
        assert_eq!(summary.input_tokens, 1500.0);
        assert_eq!(summary.output_tokens, 150.0);
        assert_eq!(summary.cache_read_tokens, 800.0);
        assert!((summary.cost_usd.expect("cost") - 0.01).abs() < 1e-9);
        assert_eq!(summary.models, vec!["gpt-5", "claude-sonnet-4"]);
        assert_eq!(summary.error_count, 0);
    }

    /// "reads legacy GenAI cache details from persisted step spans"
    #[test]
    fn reads_legacy_gen_ai_cache_details_from_persisted_step_spans() {
        let summary = summarize_local_trace(&[with(json!({
            "gen_ai.usage.cache_creation.input_tokens": 20,
            "gen_ai.usage.cache_read.input_tokens": 40,
        }))]);
        assert_eq!(summary.cache_read_tokens, 40.0);
        assert_eq!(summary.cache_write_tokens, 20.0);
    }

    /// "reports errors and leaves cost undefined when unreported"
    #[test]
    fn reports_errors_and_leaves_cost_undefined_when_unreported() {
        let summary = summarize_local_trace(&[
            LocalTraceSpan {
                status_code: "error".into(),
                ..span()
            },
            span(),
        ]);
        assert_eq!(summary.error_count, 1);
        assert_eq!(summary.cost_usd, None);
    }

    /// "formats the header tokens row with cache parts when present"
    #[test]
    fn formats_the_header_tokens_row_with_cache_parts_when_present() {
        assert_eq!(
            format_token_summary(&LocalTraceSummary {
                cache_read_tokens: 1100.0,
                cache_write_tokens: 0.0,
                cost_usd: None,
                error_count: 0,
                input_tokens: 1200.0,
                models: Vec::new(),
                output_tokens: 340.0,
            }),
            "↑1.2K in · ↓340 out · 1.1K cached"
        );
    }

    /// "scales cost precision"
    #[test]
    fn scales_cost_precision() {
        assert_eq!(format_cost_usd(0.0031), "$0.0031");
        assert_eq!(format_cost_usd(1.5), "$1.50");
    }

    /// "renders facts, sorted attributes, and events as tree entries"
    #[test]
    fn renders_facts_sorted_attributes_and_events_as_tree_entries() {
        let mut step_completed = serde_json::Map::new();
        step_completed.insert("step.index".into(), json!(0));
        let span = LocalTraceSpan {
            events: vec![
                LocalTraceSpanEvent {
                    attributes: serde_json::Map::new(),
                    name: "step.started".into(),
                    time_ns: 10_000_000,
                },
                LocalTraceSpanEvent {
                    attributes: step_completed,
                    name: "step.completed".into(),
                    time_ns: 19_500_000,
                },
            ],
            parent_span_id: Some("b".repeat(16)),
            scope: Some("eve.agent".into()),
            ..with(json!({
                "agent.model.id": "gpt-5",
                "gen_ai.tool.call.arguments": "{\"city\":\"SF\"}",
            }))
        };
        assert_eq!(
            render_span_detail_tree(&span, &options(false, "│  ")),
            vec![
                "│  ├─ status: ok".to_string(),
                "│  ├─ duration: 10ms".to_string(),
                "│  ├─ started: 1970-01-01T00:00:00.010Z".to_string(),
                format!("│  ├─ span: {}", "a".repeat(16)),
                format!("│  ├─ parent: {}", "b".repeat(16)),
                "│  ├─ scope: eve.agent".to_string(),
                "│  ├─ agent.model.id: gpt-5".to_string(),
                "│  ├─ gen_ai.tool.call.arguments:".to_string(),
                "│  │    {".to_string(),
                "│  │      \"city\": \"SF\"".to_string(),
                "│  │    }".to_string(),
                "│  └─ events:".to_string(),
                "│     ├─ step.started  +0ms".to_string(),
                "│     └─ step.completed  +10ms".to_string(),
                "│          step.index: 0".to_string(),
            ]
        );
    }

    /// "keeps the last entry open when child spans follow"
    #[test]
    fn keeps_the_last_entry_open_when_child_spans_follow() {
        let lines = render_span_detail_tree(&span(), &options(true, ""));
        assert_eq!(lines[0], "├─ status: ok");
        assert!(lines.last().expect("lines").starts_with("├─ "));
    }

    /// "shows the status message on error spans and kind when non-internal"
    #[test]
    fn shows_the_status_message_on_error_spans_and_kind_when_non_internal() {
        let lines = render_span_detail_tree(
            &LocalTraceSpan {
                kind: Some("Server".into()),
                status_code: "error".into(),
                status_message: Some("model call failed".into()),
                ..span()
            },
            &options(false, ""),
        );
        assert_eq!(lines[0], "├─ status: ERROR — model call failed");
        assert!(lines.contains(&"└─ kind: server".to_string()));
    }

    /// "sanitizes attribute keys, values, and event names"
    #[test]
    fn sanitizes_attribute_keys_values_and_event_names() {
        let lines = render_span_detail_tree(
            &LocalTraceSpan {
                events: vec![LocalTraceSpanEvent {
                    attributes: serde_json::Map::new(),
                    name: "bad\u{1b}]0;owned\u{7}event".into(),
                    time_ns: 10_000_000,
                }],
                ..with(json!({"evil\u{1b}[2Jkey": "va\u{1b}[31mlue"}))
            },
            &options(false, ""),
        );
        let joined = lines.join("\n");
        assert!(!joined.contains('\u{1b}'));
        assert!(!joined.contains('\u{7}'));
        assert!(joined.contains("evil"));
        assert!(joined.contains("badevent"));
    }
}
