//! `adam traces [trace]|ls` (`cli/commands/trace.ts`): views the local `.adam/traces/v1` spool
//! [`adam_tracing::local_trace_reader`] writes.

use std::path::Path;

use adam_tracing::local_trace_reader::{
    LocalTrace, LocalTraceSpan, list_local_traces, read_local_trace,
};
use anyhow::anyhow;
use serde_json::json;

use crate::ui::{Row, Theme, Tone, render_section, render_tagged_line};

fn span_json(span: &LocalTraceSpan) -> serde_json::Value {
    json!({
        "spanId": span.span_id,
        "parentSpanId": span.parent_span_id,
        "name": span.name,
        "kind": span.kind,
        "statusCode": span.status_code,
        "statusMessage": span.status_message,
        "startTimeNs": span.start_time_ns.to_string(),
        "endTimeNs": span.end_time_ns.to_string(),
        "attributes": span.attributes,
    })
}

fn trace_json(trace: &LocalTrace, verbose: bool) -> serde_json::Value {
    json!({
        "traceId": trace.trace_id,
        "agentName": trace.agent_name,
        "conversationId": trace.conversation_id,
        "startTimeNs": trace.start_time_ns.to_string(),
        "endTimeNs": trace.end_time_ns.to_string(),
        "spanCount": trace.spans.len(),
        "spans": if verbose {
            trace.spans.iter().map(span_json).collect::<Vec<_>>()
        } else {
            Vec::new()
        },
    })
}

pub async fn ls(root: &str, json: bool) -> anyhow::Result<i32> {
    let traces = list_local_traces(Path::new(root)).await?;
    if json {
        let value: Vec<_> = traces.iter().map(|t| trace_json(t, false)).collect();
        println!("{}", serde_json::to_string_pretty(&value)?);
        return Ok(0);
    }
    let theme = Theme::detect();
    if traces.is_empty() {
        println!("No traces yet; run `adam dev` and take a turn first.");
        return Ok(0);
    }
    for trace in &traces {
        let label = trace
            .agent_name
            .clone()
            .unwrap_or_else(|| "agent".to_string());
        println!(
            "{}",
            render_tagged_line(
                &theme,
                "traces",
                Tone::Info,
                &format!(
                    "{} ({} spans, {})",
                    trace.trace_id,
                    trace.spans.len(),
                    label
                )
            )
        );
    }
    Ok(0)
}

pub async fn show(
    root: &str,
    trace_ref: Option<String>,
    verbose: bool,
    json: bool,
) -> anyhow::Result<i32> {
    let app_root = Path::new(root);
    let trace = match trace_ref {
        Some(id) => read_local_trace(app_root, &id).await?.ok_or_else(|| {
            anyhow!("no trace named `{id}`; run `adam traces ls` to see what's available")
        })?,
        None => list_local_traces(app_root)
            .await?
            .into_iter()
            .next()
            .ok_or_else(|| anyhow!("no traces yet; run `adam dev` and take a turn first"))?,
    };
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&trace_json(&trace, true))?
        );
        return Ok(0);
    }
    let theme = Theme::detect();
    let mut rows = vec![
        Row::new("Trace", trace.trace_id.clone()),
        Row::new(
            "Agent",
            trace.agent_name.clone().unwrap_or_else(|| "-".to_string()),
        ),
        Row::new("Spans", trace.spans.len().to_string()),
    ];
    if let Some(conversation) = &trace.conversation_id {
        rows.push(Row::new("Conversation", conversation.clone()));
    }
    println!("{}", render_section(&theme, "Trace", &rows));
    let mut spans = trace.spans.clone();
    spans.sort_by_key(|span| span.start_time_ns);
    for span in spans {
        let duration_ms = span.end_time_ns.saturating_sub(span.start_time_ns) as f64 / 1_000_000.0;
        println!(
            "  {} {} ({duration_ms:.1}ms, {})",
            span.span_id, span.name, span.status_code
        );
        if verbose {
            for (key, value) in &span.attributes {
                println!("      {key} = {value}");
            }
        }
    }
    Ok(0)
}
