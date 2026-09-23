//! `adam traces [trace]|ls` (`cli/commands/trace.ts`): views the local `.adam/traces/v1` spool
//! [`adam_tracing::local_trace_reader`] writes.
//!
//! Ported: reference resolution (`resolveLocalTraces`: exact trace id, exact conversation id — every
//! trace of that conversation, oldest first — or an unambiguous prefix of either), the `ls` table
//! and JSON summaries, the show header rows, the parent/child span tree with subtree-extent
//! durations, and the JSON dump shape, plus [`crate::trace_detail`]'s per-span metric chips, the
//! header's model/token/cost/error aggregates, and `--verbose`'s detail tree. Not yet ported:
//! `describeLocalTraceSpan`'s bracketed span details.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use adam_tracing::local_trace_reader::{
    LocalTrace, LocalTraceSpan, compare_local_trace_spans, list_local_traces,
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

/// `formatElapsed` (`cli/format-elapsed.ts`).
pub fn format_elapsed(milliseconds: f64) -> String {
    let rounded = milliseconds.max(0.0).round() as u64;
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
    let traces = list_local_traces(&app_root).await?;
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
        println!("{}", serde_json::to_string_pretty(&value)?);
        return Ok(0);
    }
    if traces.is_empty() {
        println!("No local traces found under {TRACE_DISPLAY_DIRECTORY}.");
        return Ok(0);
    }
    println!("{}", render_trace_table(&traces));
    Ok(0)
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
    if traces.is_empty() {
        let message = format!("No local traces found under {TRACE_DISPLAY_DIRECTORY}.");
        if trace_ref.is_some() {
            return Err(anyhow!(message));
        }
        println!("{message}");
        return Ok(0);
    }
    let selected = match &trace_ref {
        None => vec![traces[0].clone()],
        Some(reference) => resolve_local_traces(&traces, reference).map_err(|e| anyhow!(e))?,
    };
    if json {
        let value: Vec<_> = selected.iter().map(serialize_trace_for_json).collect();
        println!("{}", serde_json::to_string_pretty(&value)?);
        return Ok(0);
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
    println!("{}", rendered.join("\n\n"));
    Ok(0)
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
            self.lines.push(format!(
                "{prefix}{connector}{}  {}{metrics}{error}",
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

    #[test]
    fn format_elapsed_matches_eves_breakdown() {
        assert_eq!(format_elapsed(12.4), "12ms");
        assert_eq!(format_elapsed(1_540.0), "1.5s");
        assert_eq!(format_elapsed(61_000.0), "1m 1s");
        assert_eq!(format_elapsed(3_661_000.0), "1h 1m 1s");
        assert_eq!(format_elapsed(90_061_000.0), "1d 1h 1m 1s");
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
}
