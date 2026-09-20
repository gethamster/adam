//! Serialized-context slot names shared with modules that must inspect a serialized context map
//! without instantiating the owning key (`context/key-names.ts`).
//!
//! The owning keys construct themselves from these constants, so the names cannot silently
//! drift apart.

pub const CHANNEL_CONTEXT_KEY_NAME: &str = "eve.channel";
pub const SESSION_CALLBACK_CONTEXT_KEY_NAME: &str = "eve.sessionCallback";
/// The compiled runtime bundle slot, hydrated before every other key (`BundleKey.name`).
pub const BUNDLE_CONTEXT_KEY_NAME: &str = "eve.bundle";
