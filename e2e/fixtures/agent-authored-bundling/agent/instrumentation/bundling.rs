//! Ported from eve's `agent/instrumentation/bundling.ts`.
//!
//! eve's fixture authors an *instrumentation* provider (`defineInstrumentation`) whose module
//! validates a `?raw`-imported asset (`authored-assets/instrumentation.txt`) at module-evaluation
//! time, throwing if the bundler failed to preserve its contents. adam's `instrumentation/`
//! discovery/compile/build wiring (`crates/adam-discover/src/discover_agent.rs`,
//! `crates/adam-compiler/src/project_sources.rs`, `crates/adam-compiler/src/normalize_manifest.rs`,
//! `crates/adam-build/src/codegen.rs`) now lands this module as a compiled binding whose
//! `logical_path` is `instrumentation/bundling`, matching `adam::serve::instrumentation_exports`'
//! contract, so this probe lives on the real `instrumentation/` slot rather than standing in on
//! `hooks/` (see git history for the earlier stand-in).
use adam::instrumentation::{InstrumentationProviderDefinition, define_instrumentation};

const INSTRUMENTATION_MARKER: &str = "authored-instrumentation-asset";
const INSTRUMENTATION_ASSET: &str = include_str!("../../authored-assets/instrumentation.txt");

pub fn __adam_default() -> adam::Export {
    if INSTRUMENTATION_ASSET.trim() != INSTRUMENTATION_MARKER {
        panic!(
            "Authored instrumentation asset did not preserve its contents: {:?}",
            INSTRUMENTATION_ASSET
        );
    }
    tracing::info!("[bundling-instrumentation] authored instrumentation asset verified");
    define_instrumentation(InstrumentationProviderDefinition {
        name: "bundling".to_string(),
        ..Default::default()
    })
}
