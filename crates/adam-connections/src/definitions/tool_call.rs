//! Per-call behavior shared by tools exposed through a connection
//! (`public/definitions/connections/tool-call.ts`).
//!
//! The types themselves live in `adam_definitions::connection` so the compiler and the runtime
//! can see them without depending on this crate; this module re-exports them under eve's file
//! name and adds the authoring helpers.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_definitions::BoxFuture;
pub use adam_definitions::connection::{
    ConnectionToolCallDefinition, ProvidedArgumentContext, ProvidedArgumentValue,
};
use adam_protocol::JsonValue;

/// Connection tool argument values supplied by the application instead of the model.
pub type ProvidedArgumentsDefinition = BTreeMap<String, ProvidedArgumentValue>;

/// A static application-provided argument.
pub fn provided(value: impl Into<JsonValue>) -> ProvidedArgumentValue {
    ProvidedArgumentValue::Static(value.into())
}

/// A per-call application-provided argument.
pub fn provided_with<F, Fut>(resolver: F) -> ProvidedArgumentValue
where
    F: Fn(ProvidedArgumentContext) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<JsonValue, adam_definitions::BoxError>>
        + Send
        + 'static,
{
    ProvidedArgumentValue::Resolver(Arc::new(move |ctx| {
        Box::pin(resolver(ctx)) as BoxFuture<'static, _>
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn builds_static_and_per_call_values() {
        assert!(matches!(provided("v"), ProvidedArgumentValue::Static(_)));
        let resolver = provided_with(|ctx| async move { Ok(JsonValue::String(ctx.tool_name)) });
        assert!(matches!(resolver, ProvidedArgumentValue::Resolver(_)));
    }
}
