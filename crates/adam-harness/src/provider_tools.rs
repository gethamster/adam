//! Provider-managed tools (`harness/provider-tools.ts`), delegating to `adam-model`.

use adam_context::keys::RuntimeModelReference;
use adam_definitions::tool::WebSearchProvider;
use adam_model::ToolSpec;

pub use adam_model::{
    WEB_SEARCH_TOOL_NAME, WebSearchBackend, resolve_framework_tool_from_upstream_type,
    resolve_web_search_activity_label, resolve_web_search_output_schema,
};

/// Determines the web search backend for a model reference.
pub fn resolve_web_search_backend(
    model_ref: &RuntimeModelReference,
    gateway_provider: WebSearchProvider,
) -> Option<WebSearchBackend> {
    adam_model::resolve_web_search_backend(
        model_ref.id(),
        model_ref.model.source.is_some(),
        gateway_provider,
    )
}

/// Constructs the provider tool spec for web search on `backend`.
pub fn resolve_web_search_provider_tool(backend: WebSearchBackend) -> ToolSpec {
    adam_model::resolve_web_search_provider_tool(backend)
}
