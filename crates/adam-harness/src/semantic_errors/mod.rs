//! The semantic-error catalog (`harness/semantic-errors/*`): an ordered list of declarative rules
//! applied to any error to classify it. Rules match on structural signals only; the first match
//! wins.

pub mod rule;
pub mod rules;
pub mod signals;

pub use rule::*;
pub use signals::*;

use std::sync::LazyLock;

use crate::error::HarnessError;

static CATALOG: LazyLock<Vec<SemanticErrorRule>> = LazyLock::new(|| {
    let mut catalog = Vec::new();
    catalog.extend(rules::gateway::gateway_rules());
    catalog.extend(rules::model_provider::model_provider_rules());
    catalog.extend(rules::workflow::workflow_rules());
    catalog.extend(rules::sandbox::sandbox_rules());
    catalog.extend(rules::system::system_rules());
    catalog
});

/// Projects an error into its cataloged semantic summary, or `None` when no rule matches.
pub fn summarize_known_error(error: &HarnessError) -> Option<SemanticErrorSummary> {
    evaluate_semantic_error_rules(&CATALOG, &extract_error_signals(error))
}
