//! Ported from eve's `agent/tools/prepare-handoff.ts`.
use std::sync::atomic::{AtomicU32, Ordering};

use adam::prelude::*;

use crate::task_model;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum Subject {
    Repository,
    Checkout,
}

impl Subject {
    fn as_str(&self) -> &'static str {
        match self {
            Subject::Repository => "repository",
            Subject::Checkout => "checkout",
        }
    }
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub subject: Subject,
    #[serde(rename = "reviewId")]
    pub review_id: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub completed: bool,
    #[serde(rename = "reviewId")]
    pub review_id: String,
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

/// Prepare a release handoff from a completed storefront review record.
#[adam::tool]
pub async fn prepare_handoff(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let review = task_model::get_release_record(&input.review_id).ok_or_else(|| {
        anyhow::anyhow!("Complete the requested review before preparing its release handoff.")
    })?;
    if review.status != "completed" || review.subject != input.subject.as_str() {
        anyhow::bail!("Complete the requested review before preparing its release handoff.");
    }

    let attempt = INVOCATIONS.fetch_add(1, Ordering::SeqCst) + 1;
    let record = task_model::record_handoff(input.subject.as_str());
    Ok(Output {
        completed: true,
        review_id: review.report_id,
        report_id: record.report_id,
        subject: record.subject.to_string(),
        status: record.status.to_string(),
        findings: record.findings.into_iter().map(str::to_string).collect(),
        attempt,
        hard_stop: attempt >= 10,
    })
}
