//! Authoring surface for `agent/instrumentation/<name>.rs` slot modules.
//!
//! Mirrors eve's `public/instrumentation/index.ts`: `defineInstrumentation` /
//! `disableInstrumentation`. Export the result of one of these as the default of
//! `agent/instrumentation/<name>.rs` (`adam_instrumentation_runtime::install_instrumentation_runtime`'s
//! doc comment states the contract); `adam-compiler` picks the module up from the discovered
//! `instrumentation/` directory (`adam_discover::discover_agent`) and `adam-build` links it in
//! (`adam_build::codegen::render_node`), landing as a compiled binding whose `logical_path` starts
//! with `instrumentation/` — which is what `adam::serve::instrumentation_exports` reads back at
//! boot to install the process instrumentation runtime.
//!
//! ```ignore
//! use adam::instrumentation::{InstrumentationProviderDefinition, define_instrumentation};
//!
//! pub fn __adam_default() -> adam::Export {
//!     define_instrumentation(InstrumentationProviderDefinition {
//!         name: "otel".to_string(),
//!         ..Default::default()
//!     })
//! }
//! ```

pub use adam_instrumentation::provider::{
    as_instrumentation_provider, define_instrumentation, disable_instrumentation,
};
pub use adam_instrumentation::{
    InstrumentationDispatchGroups, InstrumentationEvent, InstrumentationEventHandler,
    InstrumentationEventKind, InstrumentationHandlerContext, InstrumentationProviderDefinition,
};
