//! Provider-managed web search configuration (`tools/provided/web-search.ts`).

use adam_definitions::Export;
use adam_definitions::tool::WebSearchProvider;

/// Discriminator of the `web_search` configuration export.
pub const WEB_SEARCH_TOOL_KIND: &str = "eve:web-search-tool";

/// Configures the framework-provided `web_search` tool for gateway-routed models.
pub fn web_search(provider: WebSearchProvider) -> Export {
    Export::WebSearch(provider)
}

/// Default provider-managed web search configuration (Exa).
pub fn default_web_search() -> Export {
    web_search(WebSearchProvider::Exa)
}
