//! The authored provider contract under `agent/instrumentation/` (`public/instrumentation/provider.ts`,
//! `public/instrumentation/index.ts`).
//!
//! `define_instrumentation` is what an `agent/instrumentation/*.rs` slot module's
//! `__adam_default()` calls to produce an [`Export::Instrumentation`], mirroring
//! `defineInstrumentation` in eve. `disable_instrumentation` is the `Export::DisabledInstrumentation`
//! twin, mirroring `disableInstrumentation`.

use std::any::Any;
use std::sync::Arc;

use adam_definitions::Export;
use adam_definitions::instrumentation::InstrumentationExport;

use crate::lifecycle::InstrumentationProviderDefinition;

impl InstrumentationExport for InstrumentationProviderDefinition {
    fn name(&self) -> &str {
        &self.name
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Declares one instrumentation provider (`defineInstrumentation`).
///
/// Export it as the default of `agent/instrumentation/<name>.rs`. `adam-instrumentation`'s
/// `Dispatcher` downcasts every `Export::Instrumentation` entry the compiled manifest carries back
/// to [`InstrumentationProviderDefinition`] to build the trace's provider list.
pub fn define_instrumentation(definition: InstrumentationProviderDefinition) -> Export {
    Export::Instrumentation(Arc::new(definition))
}

/// Turns off the slot the file it is exported from names (`disableInstrumentation`).
///
/// Export it as the default of `agent/instrumentation/local.rs`, for instance, to stop eve
/// spooling local traces. Omitting the file entirely leaves eve's default in place, which is why
/// turning one off takes a value.
pub fn disable_instrumentation() -> Export {
    Export::DisabledInstrumentation
}

/// Downcasts an `Export::Instrumentation` entry back to its provider definition, when it was
/// produced by [`define_instrumentation`] in this crate (`isInstrumentationProvider`).
pub fn as_instrumentation_provider(export: &Export) -> Option<&InstrumentationProviderDefinition> {
    match export {
        Export::Instrumentation(provider) => provider.as_any().downcast_ref(),
        _ => None,
    }
}

/// Whether the slot the author turned off rather than configured (`isInstrumentationDisabled`).
pub fn is_instrumentation_disabled(export: &Export) -> bool {
    matches!(export, Export::DisabledInstrumentation)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn define_instrumentation_round_trips_through_export() {
        let export = define_instrumentation(InstrumentationProviderDefinition {
            name: "my-provider".to_string(),
            ..Default::default()
        });
        let provider = as_instrumentation_provider(&export).expect("downcasts");
        assert_eq!(provider.name, "my-provider");
        assert!(!is_instrumentation_disabled(&export));
    }

    #[test]
    fn disable_instrumentation_is_recognized() {
        let export = disable_instrumentation();
        assert!(is_instrumentation_disabled(&export));
        assert!(as_instrumentation_provider(&export).is_none());
    }
}

#[cfg(test)]
#[path = "provider_eve_tests.rs"]
mod eve_tests;
