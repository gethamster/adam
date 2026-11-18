//! Expands the policy at the tested opening turn’s sequence; the six seed turns stay small.
adam::export!({
    use std::sync::Arc;

    let resolve: adam::DynamicResolver<adam::DynamicInstructionsResult> = Arc::new(|ctx| {
        Box::pin(async move {
            let sequence = ctx.turn.as_ref().map_or(0, |turn| turn.sequence);
            if sequence < 6 {
                return Ok(None);
            }
            Ok(Some(adam::InstructionsDefinition::system(format!(
                "EXPANDED_POLICY {}",
                "Use the configured catalog policy. ".repeat(140),
            ))))
        })
    });

    adam::DynamicDefinition::new(resolve)
});
