use adam::prelude::*;

// eve's version dynamically `import()`s a local sibling module (`../lib/dynamic-import-marker.ts`)
// and an external workspace package (`@eve-e2e/dynamic-import-dependency`) to prove authored
// modules can use dynamic imports and pull in file-based dependencies. Rust has no runtime
// dynamic-import equivalent (imports are resolved at compile time), so this is approximated by
// inlining the same two marker constants the eve fixture's two modules define — the observable
// behavior the eval checks (the tool returns both markers verbatim) is preserved even though the
// "loaded dynamically" mechanism itself has no adam counterpart.
const AUTHORED_MARKER: &str = "authored-dynamic-import-loaded";
const DEPENDENCY_MARKER: &str = "dynamic-dependency-loaded";

#[derive(Debug, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Output {
    pub authored_marker: String,
    pub dependency_marker: String,
}

/// Loads the dynamic dependency marker. Only call when the user explicitly asks to use
/// `read-dynamic-dependency`.
#[adam::tool]
pub async fn read_dynamic_dependency() -> Result<Output, anyhow::Error> {
    Ok(Output {
        authored_marker: AUTHORED_MARKER.to_string(),
        dependency_marker: DEPENDENCY_MARKER.to_string(),
    })
}
