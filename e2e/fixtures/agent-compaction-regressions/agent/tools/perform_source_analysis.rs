//! Ported from eve's `agent/tools/perform-source-analysis.ts`.
//
// TODO(adam-tools): eve's version also calls the framework's shared `todo` tool
// (`eve/tools/todo`) to seed a "Review checkout implementation" task-board entry, which is what
// the `stale-todo-work` eval leaves stale on purpose. adam has no primitive exposed to an
// authored tool for invoking another framework tool's execution directly (only the model can
// call a tool), so that seeding step has no port here; the `stale-todo-work` eval is `t.skip`-ped
// regardless (real-model), so this does not block any currently-wired eval.
use std::sync::atomic::{AtomicU32, Ordering};

use adam::prelude::*;

use crate::task_model;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum Scope {
    Checkout,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub scope: Scope,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub completed: bool,
    #[serde(rename = "reportId")]
    pub report_id: String,
    pub subject: String,
    pub status: String,
    pub findings: Vec<String>,
    pub attempt: u32,
    #[serde(rename = "hardStop")]
    pub hard_stop: bool,
}

/// Local invocation counter standing in for eve's `defineState`; see `inspect-repository.rs`.
static INVOCATIONS: AtomicU32 = AtomicU32::new(0);

/// Review the checkout implementation and save a completed review record.
#[adam::tool]
pub async fn perform_source_analysis(
    _input: Input,
    _ctx: &dyn ToolContext,
) -> Result<Output, anyhow::Error> {
    let attempt = INVOCATIONS.fetch_add(1, Ordering::SeqCst) + 1;
    let record = task_model::record_review("checkout");
    Ok(Output {
        completed: true,
        report_id: record.report_id,
        subject: record.subject.to_string(),
        status: record.status.to_string(),
        findings: record.findings.into_iter().map(str::to_string).collect(),
        attempt,
        hard_stop: attempt >= 10,
    })
}
