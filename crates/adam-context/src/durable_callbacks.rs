//! Process-wide registry binding persisted dynamic callback references to live implementations
//! (`tools/durable-callbacks.ts`). The descriptor types live in `adam-definitions`.

use std::sync::LazyLock;

use adam_definitions::durable_callbacks::{
    DurableDynamicCallbackFn, DurableDynamicCallbackPhase, DurableDynamicToolCallbacks,
};
use indexmap::IndexMap;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

const MAX_CACHED_SESSIONS: usize = 1_024;
const MAX_CACHED_CALLBACKS_PER_SESSION: usize = 4_096;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DynamicToolCallbackScope {
    Session,
    Turn,
    Step,
}

impl DynamicToolCallbackScope {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Session => "session",
            Self::Turn => "turn",
            Self::Step => "step",
        }
    }
}

/// Identity of one dynamic tool's callbacks within a session.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct DynamicToolCallbackOwner {
    /// Native evaluation partition; a string alone never establishes callback authority.
    pub evaluation_id: Option<String>,
    pub session_id: String,
    pub scope: DynamicToolCallbackScope,
    pub resolver_slug: String,
    pub entry_key: String,
    pub name: String,
}

type SessionBindings = IndexMap<String, DurableDynamicCallbackFn>;
type Registry = IndexMap<String, SessionBindings>;

static REGISTRY: LazyLock<Mutex<Registry>> = LazyLock::new(|| Mutex::new(Registry::new()));

/// Moves the session to the most-recently-used position and returns its bindings.
fn touch_session<'a>(
    registry: &'a mut Registry,
    session_id: &str,
) -> Option<&'a mut SessionBindings> {
    if let Some(bindings) = registry.shift_remove(session_id) {
        registry.insert(session_id.to_string(), bindings);
    }
    registry.get_mut(session_id)
}

fn callback_key(owner: &DynamicToolCallbackOwner, phase: DurableDynamicCallbackPhase) -> String {
    serde_json::to_string(&[
        owner.scope.as_str(),
        &owner.resolver_slug,
        &owner.entry_key,
        &owner.name,
        owner.evaluation_id.as_deref().unwrap_or(""),
        phase.as_str(),
    ])
    .expect("serializes")
}

/// Re-resolution updates only the same session's resolver and lifecycle scope.
pub fn register_durable_dynamic_callback(
    callback: DurableDynamicCallbackFn,
    phase: DurableDynamicCallbackPhase,
    owner: &DynamicToolCallbackOwner,
) {
    let mut registry = REGISTRY.lock();
    if touch_session(&mut registry, &owner.session_id).is_none() {
        registry.insert(owner.session_id.clone(), SessionBindings::new());
        // Eviction behaves like a process restart: missing bindings must rebind or fail closed.
        if registry.len() > MAX_CACHED_SESSIONS {
            registry.shift_remove_index(0);
        }
    }
    let bindings = registry
        .get_mut(&owner.session_id)
        .expect("session bindings present");
    let key = callback_key(owner, phase);
    bindings.shift_remove(&key);
    bindings.insert(key, callback);
    // An evicted implementation must reconstruct from its exact private evaluation capture.
    // Live selected tools retain their Arc; eviction never transfers ownership to another frame.
    if bindings.len() > MAX_CACHED_CALLBACKS_PER_SESSION {
        bindings.shift_remove_index(0);
    }
}

pub fn lookup_durable_dynamic_callback(
    owner: &DynamicToolCallbackOwner,
    phase: DurableDynamicCallbackPhase,
) -> Option<DurableDynamicCallbackFn> {
    let mut registry = REGISTRY.lock();
    touch_session(&mut registry, &owner.session_id)?
        .get(&callback_key(owner, phase))
        .cloned()
}

/// A resolver whose previous bindings are discarded before replacement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DynamicToolCallbackResolver {
    pub scope: DynamicToolCallbackScope,
    pub resolver_slug: String,
}

/// Discards completed sessions or a resolver's previous result before replacement.
pub fn clear_durable_dynamic_callbacks(
    session_id: &str,
    resolver: Option<&DynamicToolCallbackResolver>,
) {
    let mut registry = REGISTRY.lock();
    let Some(resolver) = resolver else {
        registry.shift_remove(session_id);
        return;
    };
    let Some(bindings) = touch_session(&mut registry, session_id) else {
        return;
    };
    let mut prefix = serde_json::to_string(&[resolver.scope.as_str(), &resolver.resolver_slug])
        .expect("serializes");
    prefix.pop();
    prefix.push(',');
    bindings.retain(|key, _| !key.starts_with(&prefix));
}

/// Downcasts a registered callback to its phase-specific type.
pub fn downcast_durable_dynamic_callback<F: 'static>(
    callback: &DurableDynamicCallbackFn,
) -> Option<&F> {
    callback.downcast_ref::<F>()
}

/// The persisted callbacks of one dynamic tool, with the identity fields that name them.
#[derive(Clone, Copy, Debug)]
pub struct DurableDynamicToolCallbacksRef<'a> {
    pub callback_scope: Option<DynamicToolCallbackScope>,
    pub evaluation: Option<&'a crate::dynamic_evaluation::DynamicEvaluationCapture>,
    pub callbacks: &'a DurableDynamicToolCallbacks,
    pub name: &'a str,
    pub resolver_slug: &'a str,
    pub entry_key: &'a str,
}

/// True when any persisted callback of these tools has no registered binding.
pub fn has_unregistered_durable_dynamic_callbacks(
    metadata: &[DurableDynamicToolCallbacksRef<'_>],
    session_id: &str,
    scope: DynamicToolCallbackScope,
) -> bool {
    metadata.iter().any(|entry| {
        let owner = DynamicToolCallbackOwner {
            evaluation_id: entry.evaluation.map(|capture| capture.id()),
            session_id: session_id.to_string(),
            scope: entry.callback_scope.unwrap_or(scope),
            resolver_slug: entry.resolver_slug.to_string(),
            entry_key: entry.entry_key.to_string(),
            name: entry.name.to_string(),
        };
        entry
            .callbacks
            .phases()
            .into_iter()
            .any(|phase| lookup_durable_dynamic_callback(&owner, phase).is_none())
    })
}
