//! The runtime-resolved memory definition the lifecycle dispatchers operate on
//! (`ResolvedMemoryDefinition` in `runtime/types.ts`).
//!
//! eve's type is `MemoryDefinition & ModuleSourceRef & { slot, visibility }` — a `MemoryDefinition`
//! widened with its compiled source identity. `adam-runtime`/`adam-session` build these from the
//! compiled manifest once resolution exists; `adam-memory` only needs the shape its dispatchers
//! read, so it lives here rather than forcing every consumer through `adam-runtime`.

use std::sync::Arc;

use adam_definitions::memory::MemoryDefinition;
pub use adam_definitions::memory::MemoryVisibility;

/// One authored `defineMemory()` export, resolved against its compiled source location.
#[derive(Clone)]
pub struct ResolvedMemoryDefinition {
    /// Agent-root-relative logical path for the authored source (`ModuleSourceRef.logicalPath`;
    /// e.g. `memory/profile.rs`). Dispatch order sorts memories by this field, matching eve.
    pub logical_path: String,
    /// The path-derived memory slot (the authored file's basename without extension).
    pub slot: String,
    /// `definition.visibility`, defaulted to [`MemoryVisibility::Scope`] (eve:
    /// `definition.visibility ?? "scope"`).
    pub visibility: MemoryVisibility,
    pub definition: Arc<MemoryDefinition>,
}

impl ResolvedMemoryDefinition {
    pub fn new(
        logical_path: impl Into<String>,
        slot: impl Into<String>,
        definition: MemoryDefinition,
    ) -> Self {
        let visibility = definition.visibility.unwrap_or_default();
        Self {
            logical_path: logical_path.into(),
            slot: slot.into(),
            visibility,
            definition: Arc::new(definition),
        }
    }
}

impl std::fmt::Debug for ResolvedMemoryDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedMemoryDefinition")
            .field("logical_path", &self.logical_path)
            .field("slot", &self.slot)
            .field("visibility", &self.visibility)
            .finish()
    }
}
