// Configures the framework-provided `web_search` tool to use the Exa provider (eve's
// `webSearch({ provider: "exa" })`). This fixture's web-search evals are `t.skip`-ped (see the
// fixture's final report), but the authored configuration itself is preserved for parity.
adam::export!(adam::web_search::web_search(adam::WebSearchProvider::Exa));
