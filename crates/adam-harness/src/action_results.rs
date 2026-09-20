//! `runtime/actions/results.ts`.

use adam_protocol::RuntimeActionResult;

/// Returns results in pending-call order once every requested call has completed.
pub fn resolve_runtime_action_results_for_call_ids(
    pending_call_ids: &[String],
    results: &[RuntimeActionResult],
) -> Option<Vec<RuntimeActionResult>> {
    let mut ordered = Vec::with_capacity(pending_call_ids.len());
    for call_id in pending_call_ids {
        let result = results
            .iter()
            .rev()
            .find(|result| result.call_id() == call_id)?;
        ordered.push(result.clone());
    }
    Some(ordered)
}
