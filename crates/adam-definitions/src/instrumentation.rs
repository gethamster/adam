//! Instrumentation provider exports (`public/instrumentation/provider.ts`).
//!
//! The provider contract (28-variant event union, handlers, trace policy) is large and lives in
//! `adam-instrumentation`. This crate only knows the type-erased export so a slot module can produce
//! one without depending on the instrumentation crate.

use std::any::Any;

/// A `define_instrumentation` export. `adam-instrumentation` downcasts it to its provider type.
pub trait InstrumentationExport: Send + Sync + Any {
    /// The provider's display name for diagnostics.
    fn name(&self) -> &str;
    fn as_any(&self) -> &dyn Any;
}

/// A slot the author turned off rather than configured (`disableInstrumentation()`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InstrumentationDisabled;
