//! The retired scaffold subagent (`self-modification/agent.ts`).
//!
//! Kept for source compatibility: an application that still exports
//! `agent/subagents/self-modification/agent.rs` resolves to nothing and, under `adam dev`, is told
//! once to migrate to the packaged extension. The live subagent is
//! [`crate::extension::subagents::agent::agent`].

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use adam_definitions::dynamic::DynamicDefinition;
use adam_definitions::subagent::DynamicSubagentResult;

use crate::config::SelfModificationConfig;

pub const RETIRED_SCAFFOLD_WARNING: &str = "[self-modification/retired-scaffold] The scaffolded self-modification subagent is disabled. Migrate to the new self-modification extension by running `/add adam/self-modification`.";

static WARNED: AtomicBool = AtomicBool::new(false);

/// Options retained for source compatibility with the retired scaffold.
#[derive(Clone, Debug, Default)]
pub struct SelfModificationAgentOptions {
    pub config: Option<SelfModificationConfig>,
    pub model: Option<String>,
    pub reasoning: Option<String>,
}

/// Emits the migration warning at most once per process, and only under `adam dev`. Returns
/// whether it emitted (eve asserts on a `console.warn` spy; adam asserts on the return value).
pub fn warn_retired_scaffold(dev: bool) -> bool {
    if !dev || WARNED.swap(true, Ordering::AcqRel) {
        return false;
    }
    tracing::warn!("{RETIRED_SCAFFOLD_WARNING}");
    true
}

#[cfg(test)]
fn reset_retired_scaffold_warning() {
    WARNED.store(false, Ordering::Release);
}

/// The retired scaffold's dynamic subagent: always resolves to nothing.
#[deprecated(note = "Use the packaged `adam/self-modification` extension.")]
pub fn define_self_modification_agent(
    _options: SelfModificationAgentOptions,
    dev: bool,
) -> DynamicDefinition<DynamicSubagentResult> {
    let resolve: adam_definitions::dynamic::DynamicResolver<DynamicSubagentResult> =
        Arc::new(move |_ctx| {
            Box::pin(async move {
                warn_retired_scaffold(dev);
                Ok(DynamicSubagentResult::None)
            })
        });
    DynamicDefinition::new(resolve).with_key_prefix("self-modification/retired-scaffold")
}

#[cfg(test)]
mod tests {
    #![allow(deprecated)]
    use super::*;
    use adam_definitions::dynamic::DynamicResolveContext;

    fn context() -> DynamicResolveContext {
        let mut context = adam_context::ContextContainer::new();
        context.set(&adam_context::keys::SESSION_ID_KEY, "session".into());
        context.set(&adam_context::keys::STATIC_MODEL_REFERENCE_KEY, None);
        adam_context::dynamic_resolve_context::build_resolve_context(&context, Vec::new(), None)
            .unwrap()
    }

    /// Covers eve's `it.each(["session.started", "turn.started"])("resolves to null on %s
    /// regardless of options", ...)`, both expanded cases.
    #[tokio::test]
    async fn resolves_to_nothing_across_evaluations_regardless_of_options() {
        let agent = define_self_modification_agent(
            SelfModificationAgentOptions {
                config: Some(SelfModificationConfig::default()),
                model: Some("provider/model".into()),
                reasoning: Some("high".into()),
            },
            false,
        );
        for _ in 0..2 {
            let result = (agent.evaluate)(context()).await.unwrap();
            assert!(matches!(result, DynamicSubagentResult::None));
        }
    }

    /// Covers eve's "warns once in development across both lifecycle events" and "does not warn
    /// in production". The warning flag is process-global, so both of eve's cases share one test
    /// rather than racing each other's reset.
    #[test]
    fn warns_once_in_development_and_never_in_production() {
        reset_retired_scaffold_warning();
        assert!(!warn_retired_scaffold(false), "production never warns");
        assert!(warn_retired_scaffold(true), "development warns once");
        assert!(
            !warn_retired_scaffold(true),
            "development warns only once across both lifecycle events"
        );
    }
}
