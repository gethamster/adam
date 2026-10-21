//! Shared helper module under `lib/`, exercising `adam-build`'s `lib/**` discovery slot: a
//! plain, non-`__adam_default`-exporting module other authored modules `use` directly through
//! the generated `__adam_modules` tree (`crate::__adam_modules::lib::shared::SHARED_MODULE_MARKER`).
//! Mirrors eve's `authored-assets/shared.ts`, a plain sibling module both `instructions.ts` and
//! `tools/bundle_probe.ts` import — adam's equivalent is a genuine framework-discovered `lib/`
//! module rather than an arbitrary co-located file, since Rust's module system (unlike ESM) has
//! no way to `use` an arbitrary sibling file outside the crate's declared module tree.
pub const SHARED_MODULE_MARKER: &str = "shared-authored-lib-module";

use std::sync::{
    Arc, LazyLock,
    atomic::{AtomicUsize, Ordering},
};

// A real shared dependency with initialized cache data and mutable state. Rust's one linked
// module owns this object for the process; it is not reconstructed for each importing slot.
static INITIALIZATIONS: AtomicUsize = AtomicUsize::new(0);
static SDK: LazyLock<Arc<SharedSdk>> = LazyLock::new(|| Arc::new(new_sdk()));

struct SharedSdk {
    generation: usize,
    calls: AtomicUsize,
    cache: Box<[u8]>,
}

fn new_sdk() -> SharedSdk {
    SharedSdk {
        generation: INITIALIZATIONS.fetch_add(1, Ordering::SeqCst) + 1,
        calls: AtomicUsize::new(0),
        cache: vec![7; 65_536].into_boxed_slice(),
    }
}

pub fn initializations() -> usize {
    INITIALIZATIONS.load(Ordering::SeqCst)
}

/// Each authored tool captures the same SDK, including when resolved in a child node.
pub fn shared_tool(consumer: &'static str) -> adam::tool::ToolDefinition {
    let sdk = Arc::clone(&SDK);
    adam::tool::ToolDefinition::new(
        format!(
            "Shared SDK for {consumer}: generation={}, cache={}",
            sdk.generation,
            sdk.cache.len()
        ),
        serde_json::from_value(serde_json::json!({"type":"object","properties":{}})).unwrap(),
        Arc::new(move |_, _| {
            let sdk = Arc::clone(&sdk);
            Box::pin(async move {
                Ok(adam::tool::ToolOutcome::Value(serde_json::json!({
                    "consumer":consumer, "generation":sdk.generation,
                    "calls":sdk.calls.fetch_add(1, Ordering::SeqCst) + 1,
                    "cacheBytes":sdk.cache.len(), "cacheValue":sdk.cache[0],
                })))
            })
        }),
    )
}
