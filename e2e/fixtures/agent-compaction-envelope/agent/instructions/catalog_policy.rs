//! Dynamic instructions mirroring eve's `agent/instructions/catalog-policy.ts`: the preamble
//! cannot read the eval's `[expand-envelope]` turn's own message yet at `turn.started`, so it
//! keys off the turn's 0-based `sequence` instead — the six seed turns (`sequence` 0..6) precede
//! the turn under test and must NOT expand.
adam::export!({
    use std::collections::BTreeMap;
    use std::sync::Arc;

    let resolve: adam::DynamicResolver<adam::DynamicInstructionsResult> = Arc::new(|event, _ctx| {
        Box::pin(async move {
            // The resolver receives the raw stream event JSON (`{"type": ..., "data": {...}}`,
            // `StreamEventBody`'s `#[serde(tag = "type", content = "data")]` shape), not just the
            // event's data payload — so `sequence` is nested one level under `data`.
            let sequence = event
                .get("data")
                .and_then(|data| data.get("sequence"))
                .and_then(adam::JsonValue::as_u64)
                .unwrap_or(0);
            if sequence < 6 {
                return Ok(None);
            }
            Ok(Some(adam::InstructionsDefinition::system(format!(
                "EXPANDED_POLICY {}",
                "Use the configured catalog policy. ".repeat(140),
            ))))
        })
    });

    adam::DynamicDefinition::new(BTreeMap::from([(adam::DynamicEvent::TurnStarted, resolve)]))
});
