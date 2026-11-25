//! Retiring a parent turn interrupts its outstanding local invocation; it does not invent a result.
use super::*;
use std::collections::BTreeMap;

pub(crate) fn retired_calls(
    state: &DeliveryState,
    ending: &JsonValue,
    before: usize,
) -> SessionResult<Vec<JsonValue>> {
    if ending["type"] != "turn.settled" {
        return Ok(Vec::new());
    }
    let mut active = BTreeMap::new();
    for entry in state.records.iter().take(before) {
        let SessionJournalRecord::Publication(record) = entry else {
            continue;
        };
        let binding = state.source_binding(record)?;
        if matches!(binding.detail, SourceDetail::NativeWorkflowChild)
            && binding.original_input["kind"] == "opened"
        {
            let owner = &binding.original_input["owner"];
            let call = owner["callId"].as_str().ok_or_else(invalid)?;
            if active.insert(call.to_string(), owner.clone()).is_some() {
                return Err(invalid());
            }
        }
        for f in super::super::model_publication::current_facts(record)? {
            if f["type"] == "call.settled" {
                active.remove(f["data"]["callId"].as_str().ok_or_else(invalid)?);
            }
        }
    }
    active
        .values()
        .filter(|owner| owner["turnId"] == ending["data"]["turnId"])
        .map(|owner| {
            let outcome = if ending["data"]["outcome"] == "cancelled" {
                "interrupted"
            } else {
                "abandoned"
            };
            fact(
                "call.settled",
                owner,
                json!({"callId":owner["callId"],"outcome":outcome}),
            )
        })
        .collect()
}
