//! Ported from eve's `agent/tools/inspect-repository.ts`.
use std::sync::atomic::{AtomicU32, Ordering};

use adam::prelude::*;

use crate::task_model;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum Scope {
    Repository,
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

/// Local invocation counter standing in for eve's `defineState`: adam has no cross-invocation
/// authored-state primitive exposed to an ordinary tool yet, so a process-static counter serves
/// the same "how many times has this tool run" role for this single-process e2e fixture.
static INVOCATIONS: AtomicU32 = AtomicU32::new(0);

/// Review the storefront repository and save a completed review record.
#[adam::tool]
pub async fn inspect_repository(_input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let attempt = INVOCATIONS.fetch_add(1, Ordering::SeqCst) + 1;
    let record = task_model::record_review("repository");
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
