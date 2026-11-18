//! Ordinary dynamic connection functions evaluated before each model call.

use std::sync::Arc;

use adam_definitions::connection::DynamicConnectionResult;
use adam_definitions::dynamic::{DynamicDefinition, DynamicResolveContext, DynamicResolver};

/// Defines a runtime connection function. Use the context memo for reusable observations.
pub fn define_dynamic_connections(
    evaluate: DynamicResolver<DynamicConnectionResult>,
) -> Arc<DynamicDefinition<DynamicConnectionResult>> {
    Arc::new(DynamicDefinition::new(evaluate).with_key_prefix("dynamic-connections"))
}

/// Builds a resolver from an async function of the current immutable frame.
pub fn dynamic_connection_resolver<F, Fut>(resolver: F) -> DynamicResolver<DynamicConnectionResult>
where
    F: Fn(DynamicResolveContext) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<DynamicConnectionResult, adam_definitions::BoxError>>
        + Send
        + 'static,
{
    Arc::new(move |ctx| Box::pin(resolver(ctx)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stamps_the_function_definition_key() {
        let definition = define_dynamic_connections(dynamic_connection_resolver(|_ctx| async {
            Ok(DynamicConnectionResult::None)
        }));
        assert_eq!(definition.definition_key.0, "dynamic-connections");
    }
}
