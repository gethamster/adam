//! `adam traces [trace]|ls` (`cli/commands/trace.ts`, `cli/commands/trace.integration.test.ts`):
//! views the local `.adam/traces/v1` spool [`adam_tracing::local_trace_reader`] writes.
//!
//! Ported: reference resolution (`resolveLocalTraces`: exact trace id, exact conversation id — every
//! trace of that conversation, oldest first — or an unambiguous prefix of either), the `ls` table
//! and JSON summaries, the show header rows, the parent/child span tree with subtree-extent
//! durations and `describeLocalTraceSpan`'s bracketed span details, and the JSON dump shape, plus
//! [`crate::trace_detail`]'s per-span metric chips, the header's model/token/cost/error aggregates,
//! and `--verbose`'s detail tree. eve's integration test writes raw OTLP/JSON segment fixtures;
//! this crate's spool schema is its own (see
//! [`adam_tracing::local_trace_span_processor::LocalSpanSegment`]), so the ported tests below write
//! fixtures in that schema instead and assert the same rendered output.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use adam_tracing::local_trace_reader::{
    LocalTrace, LocalTraceSpan, compare_local_trace_spans, describe_local_trace_span,
    list_local_traces,
};
use anyhow::anyhow;
use serde_json::json;

use crate::project::resolve_project;
use crate::trace_detail::{
    SpanDetailOptions, format_cost_usd, format_token_summary, is_error_span,
    render_span_detail_tree, span_metric_chips, summarize_local_trace,
};
use crate::ui::{Row, Theme, render_section, sanitize_for_terminal};

const TRACE_DISPLAY_DIRECTORY: &str = ".adam/traces/v1";

pub(crate) fn duration_ms(start: u128, end: u128) -> f64 {
    end.saturating_sub(start) as f64 / 1_000_000.0
}

pub(crate) fn started_at(nanoseconds: u128) -> String {
    let millis = i64::try_from(nanoseconds / 1_000_000).unwrap_or(i64::MAX);
    chrono::DateTime::from_timestamp_millis(millis)
        .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        .unwrap_or_default()
}

/// `formatElapsed` (`cli/format-elapsed.ts`). Panics on a negative or non-finite input, mirroring
/// eve's `RangeError`.
pub fn format_elapsed(milliseconds: f64) -> String {
    assert!(
        milliseconds.is_finite() && milliseconds >= 0.0,
        "elapsed time must be a finite, non-negative number, got {milliseconds}"
    );
    let rounded = milliseconds.round() as u64;
    if rounded < 1_000 {
        return format!("{rounded}ms");
    }
    if rounded < 60_000 {
        return format!("{}s", (rounded as f64 / 100.0).round() / 10.0);
    }
    let total_seconds = rounded / 1_000;
    let seconds = total_seconds % 60;
    let total_minutes = total_seconds / 60;
    let minutes = total_minutes % 60;
    let total_hours = total_minutes / 60;
    let hours = total_hours % 24;
    let days = total_hours / 24;
    if days > 0 {
        format!("{days}d {hours}h {minutes}m {seconds}s")
    } else if total_hours > 0 {
        format!("{total_hours}h {minutes}m {seconds}s")
    } else {
        format!("{total_minutes}m {seconds}s")
    }
}

fn order_windows(mut traces: Vec<LocalTrace>) -> Vec<LocalTrace> {
    traces.sort_by(|left, right| {
        left.start_time_ns
            .cmp(&right.start_time_ns)
            .then_with(|| left.trace_id.cmp(&right.trace_id))
    });
    traces
}

/// `resolveLocalTraces`: an exact trace/conversation id or an unambiguous prefix. One
/// conversation id can match several traces, since each turn is separate.
pub fn resolve_local_traces(
    traces: &[LocalTrace],
    reference: &str,
) -> Result<Vec<LocalTrace>, String> {
    let raw = reference.replace('\\', "/");
    let base = raw.rsplit('/').next().unwrap_or(&raw).to_string();
    let references: Vec<&str> = if raw == base {
        vec![raw.as_str()]
    } else {
        vec![raw.as_str(), base.as_str()]
    };
    if let Some(exact) = traces
        .iter()
        .find(|trace| references.contains(&trace.trace_id.as_str()))
    {
        return Ok(vec![exact.clone()]);
    }
    let exact_conversations: Vec<LocalTrace> = traces
        .iter()
        .filter(|trace| {
            trace
                .conversation_ids
                .iter()
                .any(|id| references.contains(&id.as_str()))
        })
        .cloned()
        .collect();
    if !exact_conversations.is_empty() {
        return Ok(order_windows(exact_conversations));
    }
    let matches: Vec<LocalTrace> = traces
        .iter()
        .filter(|trace| {
            references.iter().any(|candidate| {
                trace.trace_id.starts_with(candidate)
                    || trace
                        .conversation_ids
                        .iter()
                        .any(|id| id.starts_with(candidate))
            })
        })
        .cloned()
        .collect();
    if matches.is_empty() {
        return Err(format!(
            "No local trace matches {reference:?}. Run `adam traces ls` to list traces."
        ));
    }
    if matches.len() == 1 {
        return Ok(matches);
    }
    let conversations: HashSet<&str> = matches
        .iter()
        .map(|trace| {
            trace
                .conversation_id
                .as_deref()
                .unwrap_or(trace.trace_id.as_str())
        })
        .collect();
    if conversations.len() > 1 {
        let mut lines = vec![format!(
            "{reference:?} matches {} local traces:",
            matches.len()
        )];
        for trace in &matches {
            lines.push(format!(
                "  {}  {}",
                trace.trace_id,
                trace
                    .conversation_id
                    .as_deref()
                    .unwrap_or("unknown conversation")
            ));
        }
        lines.push("Pass a longer prefix or the full trace/conversation id.".to_string());
        return Err(lines.join("\n"));
    }
    Ok(order_windows(matches))
}

fn serialize_trace_for_json(trace: &LocalTrace) -> serde_json::Value {
    json!({
        "agentName": trace.agent_name,
        "durationMs": duration_ms(trace.start_time_ns, trace.end_time_ns),
        "conversationId": trace.conversation_id,
        "conversationIds": trace.conversation_ids,
        "spanCount": trace.spans.len(),
        "spans": trace.spans.iter().map(|span| json!({
            "attributes": span.attributes,
            "durationMs": duration_ms(span.start_time_ns, span.end_time_ns),
            "endTimeNs": span.end_time_ns.to_string(),
            "events": span.events.iter().map(|event| json!({
                "attributes": event.attributes,
                "name": event.name,
                "timeNs": event.time_ns.to_string(),
            })).collect::<Vec<_>>(),
            "kind": span.kind,
            "name": span.name,
            "parentSpanId": span.parent_span_id,
            "scope": span.scope,
            "spanId": span.span_id,
            "startTimeNs": span.start_time_ns.to_string(),
            "statusCode": span.status_code,
            "statusMessage": span.status_message,
        })).collect::<Vec<_>>(),
        "startedAt": started_at(trace.start_time_ns),
        "traceId": trace.trace_id,
    })
}

async fn app_root_of(root: &str) -> anyhow::Result<std::path::PathBuf> {
    Ok(std::path::PathBuf::from(resolve_project(root)?.app_root))
}

pub async fn ls(root: &str, json: bool) -> anyhow::Result<i32> {
    let app_root = app_root_of(root).await?;
    ls_in(&app_root, json).await
}

async fn ls_in(app_root: &Path, json: bool) -> anyhow::Result<i32> {
    let traces = list_local_traces(app_root).await?;
    println!("{}", render_list_output(&traces, json)?);
    Ok(0)
}

/// `runTraceListCommand`'s rendered body: the "no local traces" message, the JSON summary array,
/// or the `ls` table.
fn render_list_output(traces: &[LocalTrace], json: bool) -> anyhow::Result<String> {
    if json {
        let value: Vec<_> = traces
            .iter()
            .map(|trace| {
                json!({
                    "agentName": trace.agent_name,
                    "durationMs": duration_ms(trace.start_time_ns, trace.end_time_ns),
                    "conversationId": trace.conversation_id,
                    "spanCount": trace.spans.len(),
                    "startedAt": started_at(trace.start_time_ns),
                    "traceId": trace.trace_id,
                })
            })
            .collect();
        return Ok(serde_json::to_string_pretty(&value)?);
    }
    if traces.is_empty() {
        return Ok(format!(
            "No local traces found under {TRACE_DISPLAY_DIRECTORY}."
        ));
    }
    Ok(render_trace_table(traces))
}

fn render_trace_table(traces: &[LocalTrace]) -> String {
    let headers = [
        "TRACE",
        "CONVERSATION",
        "AGENT",
        "STARTED",
        "DURATION",
        "SPANS",
    ];
    let rows: Vec<[String; 6]> = traces
        .iter()
        .map(|trace| {
            [
                trace.trace_id.clone(),
                trace
                    .conversation_id
                    .clone()
                    .unwrap_or_else(|| "unknown".into()),
                trace.agent_name.clone().unwrap_or_else(|| "unknown".into()),
                started_at(trace.start_time_ns),
                format_elapsed(duration_ms(trace.start_time_ns, trace.end_time_ns)),
                trace.spans.len().to_string(),
            ]
        })
        .collect();
    let widths: Vec<usize> = (0..headers.len())
        .map(|index| {
            rows.iter()
                .map(|row| row[index].chars().count())
                .chain(std::iter::once(headers[index].len()))
                .max()
                .unwrap_or(0)
        })
        .collect();
    let header_row: [String; 6] = headers.map(str::to_string);
    std::iter::once(&header_row)
        .chain(rows.iter())
        .map(|row| {
            row.iter()
                .enumerate()
                .map(|(index, value)| format!("{value:<width$}", width = widths[index]))
                .collect::<Vec<_>>()
                .join("  ")
                .trim_end()
                .to_string()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub async fn show(
    root: &str,
    trace_ref: Option<String>,
    verbose: bool,
    json: bool,
) -> anyhow::Result<i32> {
    let app_root = app_root_of(root).await?;
    show_in(&app_root, trace_ref, verbose, json).await
}

async fn show_in(
    app_root: &Path,
    trace_ref: Option<String>,
    verbose: bool,
    json: bool,
) -> anyhow::Result<i32> {
    let traces = list_local_traces(app_root).await?;
    let output =
        render_show_output(&traces, trace_ref.as_deref(), verbose, json).map_err(|e| anyhow!(e))?;
    println!("{output}");
    Ok(0)
}

/// `runTraceShowCommand`'s rendered body: the "no local traces" message (a bare `--reference`
/// errors instead of printing it), the resolved trace(s)' JSON dump, or the header section plus
/// span tree, joined per trace.
fn render_show_output(
    traces: &[LocalTrace],
    trace_ref: Option<&str>,
    verbose: bool,
    json: bool,
) -> Result<String, String> {
    if traces.is_empty() {
        let message = format!("No local traces found under {TRACE_DISPLAY_DIRECTORY}.");
        return match trace_ref {
            Some(_) => Err(message),
            None => Ok(message),
        };
    }
    let selected = match trace_ref {
        None => vec![traces[0].clone()],
        Some(reference) => resolve_local_traces(traces, reference)?,
    };
    if json {
        let value: Vec<_> = selected.iter().map(serialize_trace_for_json).collect();
        return Ok(serde_json::to_string_pretty(&value).expect("trace json serializes"));
    }
    let theme = Theme::detect();
    let rendered: Vec<String> = selected
        .iter()
        .map(|trace| {
            let rows = vec![
                Row::new("Trace ID", trace.trace_id.clone()),
                Row::new(
                    "Conversation ID",
                    trace
                        .conversation_id
                        .clone()
                        .unwrap_or_else(|| "unknown".into()),
                ),
                Row::new(
                    "Agent",
                    trace.agent_name.clone().unwrap_or_else(|| "unknown".into()),
                ),
                Row::new("Started", started_at(trace.start_time_ns)),
                Row::new(
                    "Duration",
                    format_elapsed(duration_ms(trace.start_time_ns, trace.end_time_ns)),
                ),
                Row::new("Spans", trace.spans.len().to_string()),
            ];
            let rows = with_summary_rows(rows, &trace.spans);
            format!(
                "{}\n\nSpans\n{}",
                render_section(&theme, "Trace", &rows),
                render_span_tree(&trace.spans, verbose)
            )
        })
        .collect();
    Ok(rendered.join("\n\n"))
}

/// `traceHeaderRows`' usage rows: models, tokens, cost and errors, each only when present.
fn with_summary_rows(mut rows: Vec<Row>, spans: &[LocalTraceSpan]) -> Vec<Row> {
    let summary = summarize_local_trace(spans);
    if !summary.models.is_empty() {
        rows.push(Row::new("Models", summary.models.join(", ")));
    }
    if summary.input_tokens != 0.0 || summary.output_tokens != 0.0 {
        rows.push(Row::new("Tokens", format_token_summary(&summary)));
    }
    if let Some(cost) = summary.cost_usd {
        rows.push(Row::new("Cost", format_cost_usd(cost)));
    }
    if summary.error_count > 0 {
        rows.push(Row::new(
            "Errors",
            format!(
                "{} span{}",
                summary.error_count,
                if summary.error_count == 1 { "" } else { "s" }
            ),
        ));
    }
    rows
}

/// eve's `terminalWidth`: stdout's column count when it is at least 40, else 100.
fn terminal_width() -> usize {
    // No terminal-size probe is wired into `adam-cli`; eve's fallback width applies.
    100
}

/// `renderSpanTree`: roots (spans whose parent is absent) with `├─ `/`└─ ` connectors; a span
/// whose own recorded duration is zero shows its subtree's extent instead.
fn render_span_tree(spans: &[LocalTraceSpan], verbose: bool) -> String {
    let ids: HashSet<&str> = spans.iter().map(|span| span.span_id.as_str()).collect();
    let mut children: HashMap<&str, Vec<&LocalTraceSpan>> = HashMap::new();
    let mut roots: Vec<&LocalTraceSpan> = Vec::new();
    for span in spans {
        match span.parent_span_id.as_deref() {
            Some(parent) if ids.contains(parent) => children.entry(parent).or_default().push(span),
            _ => roots.push(span),
        }
    }
    roots.sort_by(|a, b| compare_local_trace_spans(a, b));
    for siblings in children.values_mut() {
        siblings.sort_by(|a, b| compare_local_trace_spans(a, b));
    }

    let mut extents: HashMap<&str, (u128, u128)> = HashMap::new();
    fn extent<'a>(
        span: &'a LocalTraceSpan,
        children: &HashMap<&str, Vec<&'a LocalTraceSpan>>,
        extents: &mut HashMap<&'a str, (u128, u128)>,
        pending: &mut HashSet<&'a str>,
    ) -> (u128, u128) {
        if let Some(cached) = extents.get(span.span_id.as_str()) {
            return *cached;
        }
        if !pending.insert(span.span_id.as_str()) {
            return (span.start_time_ns, span.end_time_ns);
        }
        let (mut start, mut end) = (span.start_time_ns, span.end_time_ns);
        for child in children.get(span.span_id.as_str()).into_iter().flatten() {
            let (child_start, child_end) = extent(child, children, extents, pending);
            start = start.min(child_start);
            end = end.max(child_end);
        }
        pending.remove(span.span_id.as_str());
        extents.insert(span.span_id.as_str(), (start, end));
        (start, end)
    }
    let mut pending = HashSet::new();
    for span in spans {
        extent(span, &children, &mut extents, &mut pending);
    }

    struct Walk<'a, 'b> {
        children: &'b HashMap<&'a str, Vec<&'a LocalTraceSpan>>,
        extents: &'b HashMap<&'a str, (u128, u128)>,
        visited: HashSet<&'a str>,
        lines: Vec<String>,
        verbose: bool,
    }
    impl<'a> Walk<'a, '_> {
        fn render(&mut self, span: &'a LocalTraceSpan, prefix: &str, connector: &str) {
            if !self.visited.insert(span.span_id.as_str()) {
                return;
            }
            let recorded = duration_ms(span.start_time_ns, span.end_time_ns);
            let elapsed = match self.extents.get(span.span_id.as_str()) {
                Some((start, end)) if recorded == 0.0 => duration_ms(*start, *end),
                _ => recorded,
            };
            let error = if is_error_span(span) { " ERROR" } else { "" };
            let chips: Vec<String> = span_metric_chips(span)
                .iter()
                .map(|chip| sanitize_for_terminal(chip))
                .collect();
            let metrics = if chips.is_empty() {
                String::new()
            } else {
                format!("  {}", chips.join(" "))
            };
            let details: Vec<String> = describe_local_trace_span(span)
                .iter()
                .map(|detail| sanitize_for_terminal(detail))
                .collect();
            let detail = if details.is_empty() {
                String::new()
            } else {
                format!(" [{}]", details.join(", "))
            };
            self.lines.push(format!(
                "{prefix}{connector}{}{detail}  {}{metrics}{error}",
                sanitize_for_terminal(&span.name),
                format_elapsed(elapsed)
            ));
            let child_prefix = format!(
                "{prefix}{}",
                match connector {
                    "" => "",
                    "└─ " => "   ",
                    _ => "│  ",
                }
            );
            let descendants = self
                .children
                .get(span.span_id.as_str())
                .cloned()
                .unwrap_or_default();
            if self.verbose {
                // Detail entries render as `tree(1)`-style entries beneath the span's row.
                let mute = |text: &str| text.to_string();
                self.lines.extend(render_span_detail_tree(
                    span,
                    &SpanDetailOptions {
                        children_follow: !descendants.is_empty(),
                        margin: &child_prefix,
                        mute: &mute,
                        width: terminal_width(),
                    },
                ));
            }
            let count = descendants.len();
            for (index, child) in descendants.into_iter().enumerate() {
                let connector = if index + 1 == count {
                    "└─ "
                } else {
                    "├─ "
                };
                self.render(child, &child_prefix, connector);
            }
        }
    }
    let mut walk = Walk {
        children: &children,
        extents: &extents,
        visited: HashSet::new(),
        lines: Vec::new(),
        verbose,
    };
    for root in roots {
        walk.render(root, "", "");
    }
    let mut rest: Vec<&LocalTraceSpan> = spans.iter().collect();
    rest.sort_by(|a, b| compare_local_trace_spans(a, b));
    for span in rest {
        walk.render(span, "", "");
    }
    walk.lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn span(id: &str, parent: Option<&str>, start: u128, end: u128) -> LocalTraceSpan {
        LocalTraceSpan {
            attributes: serde_json::Map::new(),
            end_time_ns: end,
            events: Vec::new(),
            kind: None,
            name: format!("span-{id}"),
            parent_span_id: parent.map(str::to_string),
            scope: None,
            span_id: id.to_string(),
            start_time_ns: start,
            status_code: "unset".to_string(),
            status_message: None,
            trace_id: "t".to_string(),
        }
    }

    fn trace(id: &str, conversation: &str, start: u128) -> LocalTrace {
        LocalTrace {
            agent_name: Some("agent".into()),
            end_time_ns: start + 5_000_000,
            conversation_id: Some(conversation.into()),
            conversation_ids: vec![conversation.into()],
            spans: Vec::new(),
            start_time_ns: start,
            trace_id: id.into(),
        }
    }

    #[test]
    fn resolves_exact_ids_conversations_and_unambiguous_prefixes() {
        let traces = vec![
            trace("aaa111", "wrun_one", 3),
            trace("aaa222", "wrun_one", 1),
            trace("bbb333", "wrun_two", 2),
        ];
        let ids = |selected: Vec<LocalTrace>| {
            selected.into_iter().map(|t| t.trace_id).collect::<Vec<_>>()
        };
        assert_eq!(
            ids(resolve_local_traces(&traces, "aaa111").unwrap()),
            ["aaa111"]
        );
        // A conversation id selects every trace it produced, oldest first.
        assert_eq!(
            ids(resolve_local_traces(&traces, "wrun_one").unwrap()),
            ["aaa222", "aaa111"]
        );
        assert_eq!(
            ids(resolve_local_traces(&traces, "bb").unwrap()),
            ["bbb333"]
        );
        // A prefix spanning one conversation is not ambiguous.
        assert_eq!(
            ids(resolve_local_traces(&traces, "aaa").unwrap()),
            ["aaa222", "aaa111"]
        );
        // A path to a segment resolves by its basename.
        assert_eq!(
            ids(resolve_local_traces(&traces, ".adam/traces/v1/bbb333").unwrap()),
            ["bbb333"]
        );
    }

    #[test]
    fn rejects_unknown_and_ambiguous_references() {
        let traces = vec![
            trace("aaa111", "wrun_one", 1),
            trace("aab222", "wrun_two", 2),
        ];
        let missing = resolve_local_traces(&traces, "zzz").unwrap_err();
        assert!(missing.contains("No local trace matches"), "{missing}");
        let ambiguous = resolve_local_traces(&traces, "aa").unwrap_err();
        assert!(ambiguous.contains("matches 2 local traces"), "{ambiguous}");
        assert!(ambiguous.contains("Pass a longer prefix"), "{ambiguous}");
    }

    /// eve `cli/format-elapsed.test.ts`'s `it.each` table: "formats %dms as %s".
    #[test]
    fn formats_ms_as_s() {
        let cases: &[(f64, &str)] = &[
            (0.0, "0ms"),
            (467.0, "467ms"),
            (1_000.0, "1s"),
            (13_200.0, "13.2s"),
            (60_000.0, "1m 0s"),
            (62_000.0, "1m 2s"),
            (3_599_999.0, "59m 59s"),
            (3_600_000.0, "1h 0m 0s"),
            (3_662_000.0, "1h 1m 2s"),
            (86_399_999.0, "23h 59m 59s"),
            (86_400_000.0, "1d 0h 0m 0s"),
            (90_062_000.0, "1d 1h 1m 2s"),
        ];
        for &(milliseconds, expected) in cases {
            assert_eq!(format_elapsed(milliseconds), expected, "{milliseconds}ms");
        }
    }

    /// eve `cli/format-elapsed.test.ts`: "rejects invalid elapsed times" (eve throws
    /// `RangeError`; adam panics, since `format_elapsed` takes an internally-computed duration
    /// rather than external input).
    #[test]
    fn rejects_invalid_elapsed_times() {
        assert!(std::panic::catch_unwind(|| format_elapsed(-1.0)).is_err());
        assert!(std::panic::catch_unwind(|| format_elapsed(f64::NAN)).is_err());
    }

    #[test]
    fn span_tree_nests_children_and_uses_subtree_extents_for_zero_duration_parents() {
        let spans = vec![
            span("root", None, 0, 0),
            span("a", Some("root"), 1_000_000, 3_000_000),
            span("b", Some("root"), 4_000_000, 9_000_000),
            span("c", Some("a"), 1_000_000, 2_000_000),
        ];
        assert_eq!(
            render_span_tree(&spans, false),
            "span-root  9ms\n├─ span-a  2ms\n│  └─ span-c  1ms\n└─ span-b  5ms"
        );
    }

    // Ported from eve's `cli/commands/trace.integration.test.ts`. eve writes raw OTLP/JSON
    // segment fixtures against `listLocalTraces`/`runTraceListCommand`/`runTraceShowCommand`; this
    // crate's spool schema is its own (see
    // [`adam_tracing::local_trace_span_processor::LocalSpanSegment`]), so these write fixtures in
    // that schema instead and drive the render functions (`ls`/`show` factored to build a `String`
    // for testability) with the same assertions. Every case ported; none adapted.
    mod integration {
        use adam_tracing::local_trace_span_processor::{
            LocalSpanEvent, LocalSpanSegment, resolve_local_trace_segments_directory,
        };
        use serde_json::json;

        use super::*;

        fn fixture_span_id(id: &str) -> String {
            id.repeat(16).chars().take(16).collect()
        }

        fn fixture_trace_id(c: char) -> String {
            std::iter::repeat_n(c, 32).collect()
        }

        struct FixtureSegment {
            trace_id: String,
            span_id: String,
            parent_span_id: Option<String>,
            name: String,
            start_ns: u128,
            end_ns: u128,
            attributes: serde_json::Map<String, serde_json::Value>,
            status_code: String,
            status_message: Option<String>,
            events: Vec<LocalSpanEvent>,
        }

        impl FixtureSegment {
            fn new(trace_id: &str, id: &str, name: &str, start_ms: u128, end_ms: u128) -> Self {
                Self {
                    trace_id: trace_id.to_string(),
                    span_id: fixture_span_id(id),
                    parent_span_id: None,
                    name: name.to_string(),
                    start_ns: start_ms * 1_000_000,
                    end_ns: end_ms * 1_000_000,
                    attributes: serde_json::Map::new(),
                    status_code: "unset".to_string(),
                    status_message: None,
                    events: Vec::new(),
                }
            }

            fn parent(mut self, id: &str) -> Self {
                self.parent_span_id = Some(fixture_span_id(id));
                self
            }

            fn attr(mut self, key: &str, value: serde_json::Value) -> Self {
                self.attributes.insert(key.to_string(), value);
                self
            }

            fn error(mut self, message: Option<&str>) -> Self {
                self.status_code = "error".to_string();
                self.status_message = message.map(str::to_string);
                self
            }

            fn event(
                mut self,
                name: &str,
                time_ms: u128,
                attributes: serde_json::Map<String, serde_json::Value>,
            ) -> Self {
                self.events.push(LocalSpanEvent {
                    name: name.to_string(),
                    time_unix_nano: time_ms * 1_000_000,
                    attributes,
                });
                self
            }

            fn write(self, app_root: &Path) {
                let dir = resolve_local_trace_segments_directory(app_root, &self.trace_id);
                std::fs::create_dir_all(&dir).unwrap();
                let segment = LocalSpanSegment {
                    trace_id: self.trace_id,
                    span_id: self.span_id.clone(),
                    parent_span_id: self.parent_span_id,
                    name: self.name,
                    kind: "Internal".to_string(),
                    start_time_unix_nano: self.start_ns,
                    end_time_unix_nano: self.end_ns,
                    attributes: self.attributes,
                    status_code: self.status_code,
                    status_message: self.status_message,
                    events: self.events,
                    instrumentation_scope: "adam.agent".to_string(),
                };
                std::fs::write(
                    dir.join(format!("{}.json", segment.span_id)),
                    serde_json::to_vec(&segment).unwrap(),
                )
                .unwrap();
            }
        }

        /// "lists traces newest first and skips malformed segments"
        #[tokio::test]
        async fn lists_traces_newest_first_and_skips_malformed_segments() {
            let root = tempfile::tempdir().unwrap();
            let trace_one = fixture_trace_id('1');
            let trace_two = fixture_trace_id('2');
            FixtureSegment::new(&trace_one, "a", "agent.turn", 10, 20)
                .attr("agent.name", json!("weather"))
                .attr("gen_ai.conversation.id", json!("session-one"))
                .write(root.path());
            FixtureSegment::new(&trace_two, "b", "agent.turn", 30, 40)
                .attr("agent.name", json!("research"))
                .attr("gen_ai.conversation.id", json!("session-two"))
                .write(root.path());
            // A non-JSON segment is skipped without breaking the trace.
            let segments_two = resolve_local_trace_segments_directory(root.path(), &trace_two);
            std::fs::write(
                segments_two.join(format!("{}.json", fixture_span_id("c"))),
                "not json",
            )
            .unwrap();
            // A segment whose end precedes its start is also skipped.
            FixtureSegment::new(&trace_two, "d", "invalid-time", 2, 1).write(root.path());

            let traces = list_local_traces(root.path()).await.unwrap();

            assert_eq!(
                traces
                    .iter()
                    .map(|t| t.trace_id.clone())
                    .collect::<Vec<_>>(),
                [trace_two.clone(), trace_one.clone()]
            );
            assert_eq!(traces[0].agent_name.as_deref(), Some("research"));
            assert_eq!(traces[0].conversation_id.as_deref(), Some("session-two"));
        }

        /// "resolves trace ids, session ids, and unambiguous prefixes"
        #[tokio::test]
        async fn resolves_trace_ids_session_ids_and_unambiguous_prefixes_from_listed_traces() {
            let root = tempfile::tempdir().unwrap();
            let trace_one = fixture_trace_id('1');
            let trace_two = fixture_trace_id('2');
            FixtureSegment::new(&trace_one, "a", "agent.turn", 10, 20)
                .attr("gen_ai.conversation.id", json!("session-one"))
                .write(root.path());
            FixtureSegment::new(&trace_two, "b", "agent.turn", 20, 30)
                .attr("gen_ai.conversation.id", json!("session-two"))
                .write(root.path());
            let traces = list_local_traces(root.path()).await.unwrap();
            let ids = |selected: Vec<LocalTrace>| {
                selected.into_iter().map(|t| t.trace_id).collect::<Vec<_>>()
            };

            assert_eq!(
                ids(resolve_local_traces(&traces, &trace_one).unwrap()),
                [trace_one.as_str()]
            );
            assert_eq!(
                ids(resolve_local_traces(&traces, "session-two").unwrap()),
                [trace_two.as_str()]
            );
            assert_eq!(
                ids(resolve_local_traces(&traces, "session-o").unwrap()),
                [trace_one.as_str()]
            );
            let ambiguous = resolve_local_traces(&traces, "session-").unwrap_err();
            assert!(ambiguous.contains("matches 2 local traces"), "{ambiguous}");
            let missing = resolve_local_traces(&traces, "missing").unwrap_err();
            assert!(missing.contains("No local trace matches"), "{missing}");
        }

        /// "resolves a session with multiple traces oldest first"
        #[tokio::test]
        async fn resolves_a_session_with_multiple_traces_oldest_first() {
            let root = tempfile::tempdir().unwrap();
            let trace_one = fixture_trace_id('1');
            let trace_two = fixture_trace_id('2');
            FixtureSegment::new(&trace_two, "b", "agent.session", 100, 100)
                .attr("gen_ai.conversation.id", json!("session-one"))
                .write(root.path());
            FixtureSegment::new(&trace_one, "a", "agent.session", 10, 10)
                .attr("gen_ai.conversation.id", json!("session-one"))
                .write(root.path());
            let traces = list_local_traces(root.path()).await.unwrap();
            let ids = |selected: Vec<LocalTrace>| {
                selected.into_iter().map(|t| t.trace_id).collect::<Vec<_>>()
            };
            assert_eq!(
                ids(resolve_local_traces(&traces, "session-one").unwrap()),
                [trace_one.clone(), trace_two.clone()]
            );

            let output = render_show_output(&traces, Some("session-one"), false, false).unwrap();
            let one_at = output.find(&trace_one).unwrap();
            let two_at = output.find(&trace_two).unwrap();
            assert!(one_at < two_at, "{output}");
        }

        /// "resolves a subagent child to the parent trace it recorded into"
        #[tokio::test]
        async fn resolves_a_subagent_child_to_the_parent_trace_it_recorded_into() {
            let root = tempfile::tempdir().unwrap();
            let trace_one = fixture_trace_id('1');
            let session = "a".repeat(16);
            let child = "b".repeat(16);
            FixtureSegment::new(&trace_one, &session, "agent.session", 10, 10)
                .attr("gen_ai.conversation.id", json!("session-one"))
                .write(root.path());
            FixtureSegment::new(&trace_one, &child, "agent.turn", 20, 30)
                .parent(&session)
                .attr("gen_ai.conversation.id", json!("child-one"))
                .write(root.path());
            let traces = list_local_traces(root.path()).await.unwrap();
            let ids = |selected: Vec<LocalTrace>| {
                selected.into_iter().map(|t| t.trace_id).collect::<Vec<_>>()
            };

            // The opener still names the trace, so `adam traces ls` reads unchanged.
            assert_eq!(traces[0].conversation_id.as_deref(), Some("session-one"));
            assert_eq!(
                ids(resolve_local_traces(&traces, "child-one").unwrap()),
                [trace_one.as_str()]
            );
            assert_eq!(
                ids(resolve_local_traces(&traces, "session-one").unwrap()),
                [trace_one.as_str()]
            );
        }

        /// "renders a parented span tree and tolerates missing parents"
        #[tokio::test]
        async fn renders_a_parented_span_tree_and_tolerates_missing_parents() {
            let root = tempfile::tempdir().unwrap();
            let trace_one = fixture_trace_id('1');
            let turn = "a".repeat(16);
            let step = "b".repeat(16);
            let action = "c".repeat(16);
            FixtureSegment::new(&trace_one, &turn, "invoke_agent weather", 10, 100)
                .attr("agent.name", json!("weather"))
                .attr("gen_ai.conversation.id", json!("session-one"))
                .attr("agent.turn.id", json!("turn-1"))
                .attr("gen_ai.operation.name", json!("invoke_agent"))
                .write(root.path());
            FixtureSegment::new(&trace_one, &step, "agent.step", 20, 90)
                .parent(&turn)
                .attr("gen_ai.conversation.id", json!("session-one"))
                .attr("agent.step.attempt", json!(0))
                .attr("agent.step.index", json!(0))
                .write(root.path());
            FixtureSegment::new(&trace_one, &action, "agent.action", 30, 80)
                .parent(&step)
                .attr("agent.action.kind", json!("tool-call"))
                .attr("agent.action.name", json!("\u{1b}[31mweather\u{1b}[0m"))
                .attr("gen_ai.conversation.id", json!("session-one"))
                .write(root.path());
            FixtureSegment::new(&trace_one, "d", "\u{1b}[31mfailed\u{1b}[0m", 40, 50)
                .parent(&"f".repeat(16))
                .error(None)
                .write(root.path());

            let traces = list_local_traces(root.path()).await.unwrap();
            let output = render_show_output(&traces, Some("session-one"), false, false).unwrap();

            assert!(output.contains("invoke_agent weather [turn-1]"), "{output}");
            assert!(
                output.contains("└─ agent.step [step 0, attempt 0]"),
                "{output}"
            );
            assert!(
                output.contains("└─ agent.action [tool-call: weather]"),
                "{output}"
            );
            assert!(output.contains("failed  10ms ERROR"), "{output}");
            assert!(!output.contains('\u{1b}'), "{output}");
        }

        /// "shows subtree extent for a marker span instead of no duration"
        #[tokio::test]
        async fn shows_subtree_extent_for_a_marker_span_instead_of_no_duration() {
            let root = tempfile::tempdir().unwrap();
            let trace_one = fixture_trace_id('1');
            let session = "a".repeat(16);
            let turn = "b".repeat(16);
            let step = "c".repeat(16);
            let orphan_marker = "d".repeat(16);
            FixtureSegment::new(&trace_one, &session, "agent.session", 10, 10)
                .attr("gen_ai.conversation.id", json!("session-one"))
                .write(root.path());
            FixtureSegment::new(&trace_one, &turn, "agent.turn", 10, 95)
                .parent(&session)
                .attr("gen_ai.conversation.id", json!("session-one"))
                .write(root.path());
            FixtureSegment::new(&trace_one, &step, "agent.step", 20, 90)
                .parent(&turn)
                .attr("gen_ai.conversation.id", json!("session-one"))
                .write(root.path());
            FixtureSegment::new(&trace_one, &orphan_marker, "user.marker", 95, 95)
                .parent(&turn)
                .attr("gen_ai.conversation.id", json!("session-one"))
                .write(root.path());

            let traces = list_local_traces(root.path()).await.unwrap();
            let output = render_show_output(&traces, Some("session-one"), false, false).unwrap();

            assert!(output.contains("agent.session  85ms"), "{output}");
            assert!(output.contains("agent.turn  85ms"), "{output}");
            assert!(output.contains("agent.step  70ms"), "{output}");
            // A zero-duration span with no descendants has no extent to borrow.
            assert!(output.contains("user.marker  0ms"), "{output}");
        }

        /// "shows usage and cost chips on span rows and totals in the header"
        #[tokio::test]
        async fn shows_usage_and_cost_chips_on_span_rows_and_totals_in_the_header() {
            let root = tempfile::tempdir().unwrap();
            let trace_one = fixture_trace_id('1');
            FixtureSegment::new(&trace_one, "a", "agent.step", 10, 80)
                .attr("agent.model.id", json!("gpt-5"))
                .attr("gen_ai.conversation.id", json!("session-one"))
                .attr("agent.step.attempt", json!(0))
                .attr("agent.step.index", json!(0))
                .attr("agent.usage.input_tokens", json!(1400))
                .attr("agent.usage.output_tokens", json!(213))
                .attr("gen_ai.usage.gateway_cost", json!(0.0031))
                .write(root.path());
            FixtureSegment::new(&trace_one, "b", "ai.toolCall", 20, 30)
                .parent("a")
                .attr("gen_ai.tool.name", json!("get_weather"))
                .write(root.path());

            let traces = list_local_traces(root.path()).await.unwrap();
            let output = render_show_output(&traces, Some("session-one"), false, false).unwrap();

            assert!(output.contains("Models"), "{output}");
            assert!(output.contains("gpt-5"), "{output}");
            assert!(output.contains("Tokens"), "{output}");
            assert!(output.contains("↑1.4K in · ↓213 out"), "{output}");
            assert!(output.contains("Cost"), "{output}");
            assert!(output.contains("$0.0031"), "{output}");
            assert!(
                output.contains("agent.step [step 0, attempt 0]  70ms  ↑1.4K ↓213 $0.0031"),
                "{output}"
            );
            assert!(output.contains("ai.toolCall  10ms"), "{output}");
            // Attributes and events stay behind --verbose.
            assert!(!output.contains("events:"), "{output}");
            assert!(!output.contains("agent.model.id:"), "{output}");
        }

        /// "expands every span with all attributes and events under --verbose"
        #[tokio::test]
        async fn expands_every_span_with_all_attributes_and_events_under_verbose() {
            let root = tempfile::tempdir().unwrap();
            let trace_one = fixture_trace_id('1');
            FixtureSegment::new(&trace_one, "a", "agent.step", 10, 80)
                .attr("agent.model.id", json!("gpt-5"))
                .attr("gen_ai.conversation.id", json!("session-one"))
                .attr("agent.step.index", json!(0))
                .event("step.started", 10, serde_json::Map::new())
                .event(
                    "step.completed",
                    80,
                    [("step.index".to_string(), json!(0))].into_iter().collect(),
                )
                .write(root.path());
            FixtureSegment::new(&trace_one, "b", "ai.toolCall", 20, 30)
                .parent("a")
                .attr("gen_ai.tool.name", json!("get_weather"))
                .error(Some("tool exploded"))
                .write(root.path());

            let traces = list_local_traces(root.path()).await.unwrap();
            let output = render_show_output(&traces, Some("session-one"), true, false).unwrap();

            assert!(output.contains("agent.step [step 0]"), "{output}");
            assert!(output.contains("├─ status: ok"), "{output}");
            assert!(output.contains("├─ agent.model.id: gpt-5"), "{output}");
            assert!(output.contains("├─ events:"), "{output}");
            assert!(output.contains("├─ step.started  +0ms"), "{output}");
            assert!(output.contains("└─ step.completed  +70ms"), "{output}");
            assert!(output.contains("step.index: 0"), "{output}");
            assert!(output.contains("└─ ai.toolCall  10ms ERROR"), "{output}");
            assert!(
                output.contains("├─ status: ERROR — tool exploded"),
                "{output}"
            );
            assert!(
                output.contains("└─ gen_ai.tool.name: get_weather"),
                "{output}"
            );
            assert!(output.contains("Errors"), "{output}");
            assert!(!output.contains('\u{1b}'), "{output}");
        }

        /// "dumps full span data including attributes and events as JSON"
        #[tokio::test]
        async fn dumps_full_span_data_including_attributes_and_events_as_json() {
            let root = tempfile::tempdir().unwrap();
            let trace_one = fixture_trace_id('1');
            FixtureSegment::new(&trace_one, "a", "agent.step", 10, 80)
                .attr("agent.model.id", json!("gpt-5"))
                .attr("gen_ai.conversation.id", json!("session-one"))
                .event("step.started", 10, serde_json::Map::new())
                .write(root.path());
            FixtureSegment::new(&trace_one, "b", "ai.toolCall", 20, 30)
                .parent("a")
                .attr("gen_ai.tool.name", json!("get_weather"))
                .error(Some("tool exploded"))
                .write(root.path());

            let traces = list_local_traces(root.path()).await.unwrap();
            let output = render_show_output(&traces, Some("session-one"), false, true).unwrap();
            let parsed: serde_json::Value = serde_json::from_str(&output).unwrap();
            let trace = &parsed[0];
            assert_eq!(trace["traceId"], json!(trace_one));
            let spans = trace["spans"].as_array().unwrap();
            let step_span = spans.iter().find(|s| s["name"] == "agent.step").unwrap();
            assert_eq!(step_span["attributes"]["agent.model.id"], json!("gpt-5"));
            assert_eq!(
                step_span["events"],
                json!([{"attributes": {}, "name": "step.started", "timeNs": "10000000"}])
            );
            let tool_span = spans.iter().find(|s| s["name"] == "ai.toolCall").unwrap();
            assert_eq!(tool_span["statusMessage"], json!("tool exploded"));
        }

        /// "prints empty and JSON list output"
        #[tokio::test]
        async fn prints_empty_and_json_list_output() {
            let root = tempfile::tempdir().unwrap();
            let empty_traces = list_local_traces(root.path()).await.unwrap();
            assert_eq!(
                render_show_output(&empty_traces, None, false, false).unwrap(),
                "No local traces found under .adam/traces/v1."
            );
            assert_eq!(
                render_list_output(&empty_traces, false).unwrap(),
                "No local traces found under .adam/traces/v1."
            );

            let trace_one = fixture_trace_id('1');
            FixtureSegment::new(&trace_one, "a", "agent.turn", 10, 20)
                .attr("gen_ai.conversation.id", json!("session-one"))
                .write(root.path());

            let traces = list_local_traces(root.path()).await.unwrap();
            let latest = render_show_output(&traces, None, false, false).unwrap();
            assert!(latest.contains(&trace_one), "{latest}");

            let listed = render_list_output(&traces, true).unwrap();
            let parsed: serde_json::Value = serde_json::from_str(&listed).unwrap();
            assert_eq!(parsed[0]["conversationId"], json!("session-one"));
            assert_eq!(parsed[0]["spanCount"], json!(1));
            assert_eq!(parsed[0]["traceId"], json!(trace_one));
        }
    }
}
