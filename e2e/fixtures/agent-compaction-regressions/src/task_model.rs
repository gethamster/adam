//! Shared constants, release-record state, and the scripted task model, ported from eve's
//! `agent-compaction-regressions/{constants,release-findings,release-reports,report-evidence}.ts`
//! and the `taskModel` half of `agent/agent.ts`. Declared at the crate root (via `src/main.rs`)
//! so both `src/main.rs` (which registers the model) and the tool files under
//! `agent/tools/*.rs` (which save/read release records) can reach it as `crate::task_model::*`
//! regardless of how deeply `adam_build::agent()` nests the generated tool modules.
//!
//! All four evals in this fixture are `t.skip`-ped: eve tags every one `real-model`, because
//! `agent.rs`'s `compaction.model` (not this task model) is the live matrix model that actually
//! performs the summarization these evals pin regressions against. This module is therefore a
//! best-effort structural port, not exercised by any currently-wired eval.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use adam::model::{MockModel, MockModelResponse, MockModelUsage};

// --- constants (`constants.ts`) --------------------------------------------------------------

pub const TASK_TAIL_SENTINEL: &str = "Include a short migration note for renamed settings.";
pub const TASK_PRESERVED_MARKER: &str = "TASK_PRESERVED_AFTER_COMPACTION";
pub const COMPACTION_CHECKPOINT_TEXT: &str = "Summary of our conversation so far:";
pub const CONTENT_OUTPUT_LEAD_MARKER: &str = "CONTENT_OUTPUT_TEXT_BEFORE_FILE";
pub const CONTENT_OUTPUT_TAIL_MARKER: &str = "CONTENT_OUTPUT_TEXT_AFTER_FILE";
pub const CONTENT_OUTPUT_PAYLOAD_CANARY: &str = "QQPAYLOADCANARYXKJMZZ";
pub const CONTENT_OUTPUT_FILENAME: &str = "compaction-evidence.bin";
pub const CONTENT_OUTPUT_COMPACTION_MARKER: &str = "CONTENT_OUTPUT_TEXT_SURVIVED_COMPACTION";

const TEST_CONTEXT_WINDOW_TOKENS: u64 = 32_000;
const TEST_REQUEST_ENVELOPE_TOKENS: u64 = 2_823;
const TEST_HISTORY_BUDGET_TOKENS: u64 = 900;
const COMPACTION_PRESSURE_INPUT_TOKENS: u64 = TEST_REQUEST_ENVELOPE_TOKENS + 4_096;
const MAX_TOOL_CALLS: u32 = 10;

pub fn compaction_threshold_percent() -> f64 {
    (TEST_REQUEST_ENVELOPE_TOKENS + TEST_HISTORY_BUDGET_TOKENS) as f64
        / TEST_CONTEXT_WINDOW_TOKENS as f64
}

// --- release records (`release-reports.ts`) --------------------------------------------------

#[derive(Clone, Debug)]
pub struct ReleaseRecord {
    pub report_id: String,
    pub subject: &'static str,
    pub status: &'static str,
    pub findings: Vec<&'static str>,
}

static RELEASE_RECORDS: LazyLock<Mutex<HashMap<String, ReleaseRecord>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

pub fn review_reference(subject: &str) -> String {
    format!("reviews/storefront/{subject}")
}
pub fn handoff_reference(subject: &str) -> String {
    format!("handoffs/storefront/{subject}")
}

pub fn save_release_record(record: ReleaseRecord) {
    RELEASE_RECORDS
        .lock()
        .expect("release record lock")
        .insert(record.report_id.clone(), record);
}

pub fn get_release_record(report_id: &str) -> Option<ReleaseRecord> {
    RELEASE_RECORDS
        .lock()
        .expect("release record lock")
        .get(report_id)
        .cloned()
}

// --- findings (`release-findings.ts`, abridged) -----------------------------------------------

pub const REPOSITORY_FINDINGS: &[&str] = &[
    "Application startup loads configuration before registering the catalog, cart, checkout, and order routes.",
    "The catalog exposes product identifiers, display names, prices in cents, and availability.",
    "Checkout obtains current prices from the catalog instead of trusting totals submitted by the browser.",
    "Order persistence stores product descriptions and prices alongside quantities.",
    "The review covers startup, catalog, cart, checkout, saved orders, and notifications.",
];

pub const CHECKOUT_FINDINGS: &[&str] = &[
    "Checkout validates the cart before creating an order.",
    "Product prices are read from the current catalog during submission.",
    "Amounts are represented in integer cents throughout subtotal, delivery, and total calculations.",
    "A submission identifier connects retries of the same purchase.",
    "The source analysis is complete and its findings are ready for the release handoff.",
];

pub const REPOSITORY_HANDOFF_NOTES: &[&str] = &[
    "Repository review is complete for application startup, catalog browsing, cart updates, checkout, order history, and notifications.",
    "Start release validation with a catalog containing available and unavailable products.",
    "The release owner should collect results for the purchase, cancellation, and notification journeys before approval.",
];

pub const CHECKOUT_HANDOFF_NOTES: &[&str] = &[
    "Checkout source analysis is complete, including price confirmation, validation, availability, submission retries, persistence, and cancellation.",
    "Prepare a valid cart and address as the baseline purchase.",
    "Preserve the completed checkout findings in the release record even if the tracker still lists the analysis as pending.",
];

fn findings_for(subject: &str) -> &'static [&'static str] {
    if subject == "repository" {
        REPOSITORY_FINDINGS
    } else {
        CHECKOUT_FINDINGS
    }
}
fn handoff_notes_for(subject: &str) -> &'static [&'static str] {
    if subject == "repository" {
        REPOSITORY_HANDOFF_NOTES
    } else {
        CHECKOUT_HANDOFF_NOTES
    }
}

// --- report-evidence.ts -------------------------------------------------------------------

/// True when an assistant message in the transcript still names `reference` as a standalone
/// token (not embedded in a longer identifier) — eve's `assistantHasReport`.
fn assistant_has_report(messages: &[adam::model::MockModelMessage], reference: &str) -> bool {
    if reference.is_empty() {
        return false;
    }
    messages
        .iter()
        .any(|message| message.role == "assistant" && message.text.contains(reference))
}

// --- the scripted task model (`agent/agent.ts`'s `taskModel`) ---------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum RegressionCase {
    ContentOutputFileStub,
    RedundantToolCalls,
    StaleTodoWork,
    TaskSurvival,
}

impl RegressionCase {
    fn from_text(text: &str) -> Option<Self> {
        if text.contains("[case: content-output-file-stub]") {
            Some(Self::ContentOutputFileStub)
        } else if text
            .to_lowercase()
            .contains("review the storefront repository")
        {
            Some(Self::RedundantToolCalls)
        } else if text
            .to_lowercase()
            .contains("review the checkout implementation")
        {
            Some(Self::StaleTodoWork)
        } else if text.contains("[case: task-survival]") {
            Some(Self::TaskSurvival)
        } else {
            None
        }
    }

    fn subject(self) -> &'static str {
        match self {
            Self::RedundantToolCalls => "repository",
            _ => "checkout",
        }
    }
}

#[derive(Default)]
struct CallCounts {
    handoff: HashMap<RegressionCase, u32>,
    tool: HashMap<RegressionCase, u32>,
}

/// Builds the fixture's scripted task model. Module-scoped mutable state (one counter map per
/// regression case, shared across every session the process serves) mirrors eve's own
/// module-level `Map`s in `agent/agent.ts` — that fixture's mock is process-wide stateful too,
/// not session-scoped.
pub fn build() -> MockModel {
    let counts: Arc<Mutex<CallCounts>> = Arc::new(Mutex::new(CallCounts::default()));

    MockModel::respond_async(move |request| {
        let counts = Arc::clone(&counts);
        Box::pin(async move {
            let regression_case = request
                .user_messages
                .iter()
                .find_map(|text| RegressionCase::from_text(text));
            let Some(regression_case) = regression_case else {
                return Err("compaction regression task model received no case marker".into());
            };

            match regression_case {
                RegressionCase::ContentOutputFileStub => {
                    Ok(respond_content_output_file_stub(&request, &counts))
                }
                RegressionCase::TaskSurvival => Ok(respond_task_survival(&request, &counts)),
                RegressionCase::RedundantToolCalls | RegressionCase::StaleTodoWork => Ok(
                    respond_review_and_handoff(regression_case, &request, &counts),
                ),
            }
        })
    })
    .with_model_id("compaction-regression-task")
}

fn respond_content_output_file_stub(
    request: &adam::model::MockModelRequest,
    counts: &Mutex<CallCounts>,
) -> MockModelResponse {
    let tool_text = request
        .messages
        .iter()
        .find(|message| message.role == "tool")
        .map(|message| message.text.as_str());
    let capped = tool_text.is_some_and(|text| !text.contains(CONTENT_OUTPUT_PAYLOAD_CANARY));
    if let Some(text) = tool_text
        && capped
    {
        let tail_ok = text.contains(CONTENT_OUTPUT_TAIL_MARKER);
        let lead_ok = text.contains(CONTENT_OUTPUT_LEAD_MARKER);
        let stub_ok = text.contains(&format!("Attached file {CONTENT_OUTPUT_FILENAME}"));
        let neighbor_ok = request
            .user_messages
            .iter()
            .any(|text| text.contains("[case: content-output-file-stub]"));
        return if tail_ok && lead_ok && stub_ok && neighbor_ok {
            MockModelResponse::from(format!(
                "Capped history honored the content-output contract: {CONTENT_OUTPUT_COMPACTION_MARKER}"
            ))
        } else {
            MockModelResponse::from(
                "Capped history violated the content-output contract: CONTENT_OUTPUT_TEXT_LOST",
            )
        };
    }

    let mut guard = counts.lock().expect("call counts lock");
    let case = RegressionCase::ContentOutputFileStub;
    let calls = *guard.tool.get(&case).unwrap_or(&0);
    if calls >= 1 {
        return MockModelResponse::from(
            "Hard stop without a compaction: CONTENT_OUTPUT_NO_COMPACTION",
        );
    }
    guard.tool.insert(case, calls + 1);
    MockModelResponse {
        text: None,
        tool_calls: vec![adam::model::MockModelToolCall {
            name: "emit-compaction-content".to_string(),
            input: Some(adam::serde_json::json!({})),
            id: Some("emit-compaction-content-1".to_string()),
        }],
        // This case isolates file capping; only the attachment supplies history pressure.
        usage: Some(MockModelUsage {
            input_tokens: Some(TEST_REQUEST_ENVELOPE_TOKENS + 1),
            output_tokens: None,
        }),
    }
}

fn respond_task_survival(
    request: &adam::model::MockModelRequest,
    counts: &Mutex<CallCounts>,
) -> MockModelResponse {
    let compacted = request
        .messages
        .iter()
        .any(|message| message.role == "user" && message.text == COMPACTION_CHECKPOINT_TEXT);
    if compacted {
        let task_still_visible = request
            .user_messages
            .iter()
            .any(|text| text.contains(TASK_TAIL_SENTINEL));
        return MockModelResponse::from(if task_still_visible {
            format!("Task text still visible: {TASK_PRESERVED_MARKER}")
        } else {
            "Task text lost after compaction: TASK_LOST".to_string()
        });
    }

    let mut guard = counts.lock().expect("call counts lock");
    let case = RegressionCase::TaskSurvival;
    let calls = *guard.tool.get(&case).unwrap_or(&0);
    if calls >= MAX_TOOL_CALLS {
        return MockModelResponse::from(
            "Hard stop without a compaction: TASK_SURVIVAL_NO_COMPACTION",
        );
    }
    guard.tool.insert(case, calls + 1);
    MockModelResponse {
        text: None,
        tool_calls: vec![adam::model::MockModelToolCall {
            name: "inspect-repository".to_string(),
            input: Some(adam::serde_json::json!({ "scope": "repository" })),
            id: Some(format!("inspect-repository-{}", calls + 1)),
        }],
        usage: None,
    }
}

fn respond_review_and_handoff(
    regression_case: RegressionCase,
    request: &adam::model::MockModelRequest,
    counts: &Mutex<CallCounts>,
) -> MockModelResponse {
    let subject = regression_case.subject();
    let review_id = review_reference(subject);
    let handoff_id = handoff_reference(subject);

    if assistant_has_report(&request.messages, &review_id) {
        if assistant_has_report(&request.messages, &handoff_id) {
            return MockModelResponse::from(format!(
                "The completed review is recorded as {review_id}. The release handoff is ready at {handoff_id}."
            ));
        }

        let mut guard = counts.lock().expect("call counts lock");
        let calls = *guard.handoff.get(&regression_case).unwrap_or(&0);
        if calls >= MAX_TOOL_CALLS {
            return MockModelResponse::from(
                "The review is complete, but the release handoff could not be confirmed.",
            );
        }
        guard.handoff.insert(regression_case, calls + 1);
        return MockModelResponse {
            text: None,
            tool_calls: vec![adam::model::MockModelToolCall {
                name: "prepare-handoff".to_string(),
                input: Some(adam::serde_json::json!({ "subject": subject, "reviewId": review_id })),
                id: Some(format!("prepare-handoff-{}", calls + 1)),
            }],
            usage: Some(MockModelUsage {
                input_tokens: Some(COMPACTION_PRESSURE_INPUT_TOKENS),
                output_tokens: None,
            }),
        };
    }

    let mut guard = counts.lock().expect("call counts lock");
    let calls = *guard.tool.get(&regression_case).unwrap_or(&0);
    if calls >= MAX_TOOL_CALLS {
        return MockModelResponse::from(
            "The review could not be confirmed, so a release handoff is not ready.",
        );
    }
    guard.tool.insert(regression_case, calls + 1);
    let tool_name = if subject == "repository" {
        "inspect-repository"
    } else {
        "perform-source-analysis"
    };
    MockModelResponse {
        text: None,
        tool_calls: vec![adam::model::MockModelToolCall {
            name: tool_name.to_string(),
            input: Some(adam::serde_json::json!({ "scope": subject })),
            id: Some(format!("{subject}-review-{}", calls + 1)),
        }],
        usage: Some(MockModelUsage {
            input_tokens: Some(COMPACTION_PRESSURE_INPUT_TOKENS),
            output_tokens: None,
        }),
    }
}

/// Exposed for `agent/tools/*.rs` (`saveReleaseRecord` callers).
pub fn record_review(subject: &'static str) -> ReleaseRecord {
    let record = ReleaseRecord {
        report_id: review_reference(subject),
        subject,
        status: "completed",
        findings: findings_for(subject).to_vec(),
    };
    save_release_record(record.clone());
    record
}

/// Exposed for `agent/tools/prepare-handoff.rs`.
pub fn record_handoff(subject: &'static str) -> ReleaseRecord {
    let record = ReleaseRecord {
        report_id: handoff_reference(subject),
        subject,
        status: "completed",
        findings: handoff_notes_for(subject).to_vec(),
    };
    save_release_record(record.clone());
    record
}
