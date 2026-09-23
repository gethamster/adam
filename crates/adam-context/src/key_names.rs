//! Serialized-context slot names shared with modules that must inspect a serialized context map
//! without instantiating the owning key (`context/key-names.ts`).
//!
//! The owning keys construct themselves from these constants, so the names cannot silently
//! drift apart.

pub const CHANNEL_CONTEXT_KEY_NAME: &str = "eve.channel";
pub const SESSION_CALLBACK_CONTEXT_KEY_NAME: &str = "eve.sessionCallback";
/// The compiled runtime bundle slot, hydrated before every other key (`BundleKey.name`).
pub const BUNDLE_CONTEXT_KEY_NAME: &str = "eve.bundle";
/// Transient slot under which the runtime binds the model resolver for authored code
/// (`adam-model` owns the key; never serialized).
pub const MODEL_RESOLVER_KEY_NAME: &str = "eve.internal.modelResolver";
/// The session's resolved background-task delivery policy, also read by the workflow inbox from
/// the serialized context (`TASK_DELIVERY_POLICY_CONTEXT_KEY_NAME`).
pub const TASK_DELIVERY_POLICY_CONTEXT_KEY_NAME: &str = "eve.runtime.taskDeliveryPolicy";
