//! Ported from eve's `agent/subagents/reviewer/tools/review_sheet.ts`. eve's version also
//! sleeps 30-40s so the five reviewers' work windows provably overlap (an assertion the
//! `real-model`-tagged, `t.skip`-ped eval makes); omitted here since nothing exercises it.
use adam::prelude::*;

use crate::purchasing_sheets::PURCHASING_SHEETS;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// 1-based purchasing sheet number (1..=5).
    pub sheet: u8,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub sheet: u8,
    pub title: String,
    pub question: String,
    pub findings: String,
    pub notes: String,
}

/// Wait for the purchasing review of one sheet and return its findings.
#[adam::tool]
pub async fn review_sheet(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let index = usize::from(input.sheet).checked_sub(1).ok_or_else(|| anyhow::anyhow!("sheet must be between 1 and 5"))?;
    let sheet = PURCHASING_SHEETS
        .get(index)
        .ok_or_else(|| anyhow::anyhow!("sheet must be between 1 and 5"))?;
    Ok(Output {
        sheet: input.sheet,
        title: sheet.title.to_string(),
        question: sheet.question.to_string(),
        findings: sheet.findings.to_string(),
        notes: sheet.notes.to_string(),
    })
}
