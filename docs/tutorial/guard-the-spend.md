---
title: "Guard the Spend"
description: "Part 7 of the Build an Agent tutorial. Gate expensive queries with cost-based approval. The agent pauses, asks, and resumes."
---

Use the sample dataset to practice an approval before a tool runs. The example assigns a simulated
scan cost to each query; it does not incur warehouse charges. Make the analytics assistant stop
and check with you before a query exceeds that threshold. The agent pauses, asks you, and resumes
with your answer. That's human-in-the-loop, and you wire it up with one field on the tool.

`approval` runs before the tool's handler. Return `ApprovalStatus::UserApproval` and the turn
parks on an approval request; you answer, and the run picks up from that exact step. The policy
gets the tool input, so you can make the decision cost-based — see
[Human-in-the-loop](../tools/human-in-the-loop.md#input-dependent-policies).

## Estimate, then gate

This step keeps `run_sql` on the Step 3 sample dataset so you can demo the gate locally. If you
later [connect a warehouse](./connect-a-warehouse.md), use the provider's dry-run estimate to decide
when approval is needed.

Add a cheap estimator and gate `run_sql` on it:

```rust title="agent/lib/cost.rs"
// Illustrative: a real warehouse exposes a dry-run byte estimate.
pub fn estimate_scan_gb(sql: &str) -> u32 {
    if sql.to_lowercase().contains("where") { 1 } else { 200 } // unfiltered scans are the expensive ones
}
```

```rust title="agent/tools/run_sql.rs"
use std::sync::Arc;
use adam::prelude::*;
use adam::approval::{Approval, ApprovalContext, ApprovalStatus};
use crate::lib::cost::estimate_scan_gb;
use crate::lib::sample_db::run_read_only_sql;

const THRESHOLD_GB: u32 = 50;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub sql: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
    pub truncated: bool,
}

// Cost-based gate: only the expensive queries need a human yes.
fn cost_gated_approval() -> Approval {
    Approval::Policy(Arc::new(|ctx: ApprovalContext| {
        Box::pin(async move {
            let sql = ctx.tool_input.as_ref()
                .and_then(|input| input.get("sql"))
                .and_then(|v| v.as_str())
                .unwrap_or_default();
            Ok(if estimate_scan_gb(sql) > THRESHOLD_GB {
                ApprovalStatus::UserApproval
            } else {
                ApprovalStatus::NotApplicable
            })
        })
    }))
}

/// Run a read-only SQL query against the analytics tables.
#[adam::tool(approval = cost_gated_approval())]
pub async fn run_sql(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let result = run_read_only_sql(&input.sql)?;
    let truncated = result.rows.len() > 500;
    let rows = result.rows.into_iter().take(500).collect();
    Ok(Output { columns: result.columns, rows, truncated })
}
```

(Same input-dependent `Approval::Policy` shape already documented in
[Human-in-the-loop](../tools/human-in-the-loop.md#input-dependent-policies), applied to this
tutorial's own `run_sql` tool.)

Cheap queries run straight through. A query estimated above the threshold trips the gate.

## Pause, ask, resume

Ask for something that forces a large unfiltered scan:

```text
Total revenue across all customers, all time, broken out by day.
```

The model proposes the query, the approval policy returns `UserApproval`, and the turn parks. The
stream emits `input.requested`, then `session.waiting`. How the prompt looks depends on the
channel, whether buttons in Slack or a UI control on the web. Approve it and the run resumes from
exactly that step, then the query runs. Deny it and the tool is skipped, with the model told why.

Each session has exactly one active continuation. Answer an approval against a stale handle and
it's rejected, so there's no way to double-resume the same parked turn.

The same machinery backs the built-in `ask_question` tool, where the model asks you mid-turn, and
per-connection approval via `approval: Some(adam::approval::once())`. See
[Tools and human-in-the-loop](../tools/human-in-the-loop.md).

→ Next: [Ship it](./ship-it.md)

Learn more: [Tools and human-in-the-loop](../tools/human-in-the-loop.md)
