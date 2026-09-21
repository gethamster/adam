//! Dynamic tool mirroring eve's `agent/tools/catalog.ts`: only advertises `catalog_probe` once
//! the turn under test's own `[expand-envelope]` marker is visible in the step's message
//! history — the six seed turns never see it, so they never advertise the tool.
adam::export!({
    use std::collections::BTreeMap;
    use std::sync::Arc;

    let resolve: adam::DynamicResolver<adam::DynamicToolResult> = Arc::new(|_event, ctx| {
        Box::pin(async move {
            let expanding = ctx.messages.iter().any(|message| {
                adam::model::extract_message_text(message).contains("[expand-envelope]")
            });
            if !expanding {
                return Ok(adam::DynamicToolResult::None);
            }

            let input_schema = adam::serde_json::json!({
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "Catalog query documentation. ".repeat(650),
                    }
                },
                "required": ["query"],
                "additionalProperties": false,
            })
            .as_object()
            .expect("object literal")
            .clone();

            let execute: adam::ToolExecuteFn = Arc::new(|_input, _ctx| {
                Box::pin(async move {
                    Ok(adam::ToolOutcome::from(adam::serde_json::json!("catalog-ready")))
                })
            });
            let tool = adam::ToolDefinition::new("Inspect the expanded catalog.", input_schema, execute);

            let mut map = BTreeMap::new();
            map.insert("catalog_probe".to_string(), Arc::new(tool));
            Ok(adam::DynamicToolResult::Map(map))
        })
    });

    adam::DynamicDefinition::new(BTreeMap::from([(adam::DynamicEvent::StepStarted, resolve)]))
});
