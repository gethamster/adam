//! Typed context keys and the process-wide key registry (`context/key.ts`).

use std::any::Any;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::JsonValue;
use parking_lot::Mutex;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::{ContextError, ContextResult};

/// A type-erased stored value.
pub type StoredValue = Arc<dyn Any + Send + Sync>;

/// Read-only view over the active context.
///
/// Used by context providers and codec deserialization to read values without mutating durable
/// context. Object-safe; the typed accessors live on [`ContextReaderExt`].
pub trait ContextReader: Send + Sync {
    fn get_erased(&self, name: &str) -> Option<&(dyn Any + Send + Sync)>;
}

/// Typed accessors over any [`ContextReader`].
pub trait ContextReaderExt: ContextReader {
    fn get<T: Send + Sync + 'static>(&self, key: &ContextKey<T>) -> Option<&T> {
        self.get_erased(key.name())
            .and_then(|value| value.downcast_ref::<T>())
    }
    fn require<T: Send + Sync + 'static>(&self, key: &ContextKey<T>) -> ContextResult<&T> {
        self.get(key)
            .ok_or_else(|| ContextError::new(format!("Context key \"{}\" is not set.", key.name())))
    }
    fn has<T: Send + Sync + 'static>(&self, key: &ContextKey<T>) -> bool {
        self.get_erased(key.name()).is_some()
    }
}

impl<R: ContextReader + ?Sized> ContextReaderExt for R {}

/// Serialization hooks for one context key.
///
/// `deserialize` receives the already-hydrated durable context so codecs can depend on earlier
/// durable keys such as the compiled runtime bundle.
pub trait ContextKeyCodec<T>: Send + Sync {
    /// Current compiled owners used when admitting older durable context layouts.
    fn state_mounts(&self, _value: &T) -> Result<Vec<crate::state_layout::StateMount>, BoxError> {
        Ok(Vec::new())
    }
    fn serialize(&self, value: &T) -> Result<JsonValue, BoxError>;
    fn deserialize<'a>(
        &'a self,
        data: JsonValue,
        ctx: &'a dyn ContextReader,
    ) -> BoxFuture<'a, Result<T, BoxError>>;
}

enum KeyCodec<T: 'static> {
    /// Plain serde JSON (eve's codec-less key: the value must already be JSON-safe).
    Json {
        serialize: fn(&T) -> serde_json::Result<JsonValue>,
        deserialize: fn(JsonValue) -> serde_json::Result<T>,
    },
    /// An explicit codec.
    Custom(&'static dyn ContextKeyCodec<T>),
    /// Never serialized: a step-local value rebuilt by a provider.
    Transient,
}

impl<T> Clone for KeyCodec<T> {
    fn clone(&self) -> Self {
        match self {
            KeyCodec::Json {
                serialize,
                deserialize,
            } => KeyCodec::Json {
                serialize: *serialize,
                deserialize: *deserialize,
            },
            KeyCodec::Custom(codec) => KeyCodec::Custom(*codec),
            KeyCodec::Transient => KeyCodec::Transient,
        }
    }
}

fn json_serialize<T: Serialize>(value: &T) -> serde_json::Result<JsonValue> {
    serde_json::to_value(value)
}

fn json_deserialize<T: DeserializeOwned>(value: JsonValue) -> serde_json::Result<T> {
    serde_json::from_value(value)
}

/// Typed key that identifies a named context slot.
pub struct ContextKey<T: 'static> {
    name: Cow<'static, str>,
    codec: KeyCodec<T>,
}

impl<T> Clone for ContextKey<T> {
    fn clone(&self) -> Self {
        Self {
            name: self.name.clone(),
            codec: self.codec.clone(),
        }
    }
}

impl<T> std::fmt::Debug for ContextKey<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ContextKey")
            .field("name", &self.name)
            .finish()
    }
}

impl<T: Serialize + DeserializeOwned + Send + Sync + 'static> ContextKey<T> {
    /// A durable key whose value is stored as plain JSON.
    pub const fn new(name: &'static str) -> Self {
        Self {
            name: Cow::Borrowed(name),
            codec: KeyCodec::Json {
                serialize: json_serialize::<T>,
                deserialize: json_deserialize::<T>,
            },
        }
    }

    /// A key created at runtime under a computed name; registered immediately.
    pub fn dynamic(name: impl Into<String>) -> ContextResult<Self> {
        let key = Self {
            name: Cow::Owned(name.into()),
            codec: KeyCodec::Json {
                serialize: json_serialize::<T>,
                deserialize: json_deserialize::<T>,
            },
        };
        register_key(Arc::new(key.clone()))?;
        Ok(key)
    }
}

impl<T: Send + Sync + 'static> ContextKey<T> {
    /// A durable key with an explicit codec.
    pub const fn with_codec(name: &'static str, codec: &'static dyn ContextKeyCodec<T>) -> Self {
        Self {
            name: Cow::Borrowed(name),
            codec: KeyCodec::Custom(codec),
        }
    }

    /// A step-local key whose value is never serialized.
    pub const fn transient(name: &'static str) -> Self {
        Self {
            name: Cow::Borrowed(name),
            codec: KeyCodec::Transient,
        }
    }

    /// A codec-carrying key created at runtime; registered immediately.
    pub fn dynamic_with_codec(
        name: impl Into<String>,
        codec: &'static dyn ContextKeyCodec<T>,
    ) -> ContextResult<Self> {
        let key = Self {
            name: Cow::Owned(name.into()),
            codec: KeyCodec::Custom(codec),
        };
        register_key(Arc::new(key.clone()))?;
        Ok(key)
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Whether the key carries an explicit codec (eve's `key.codec !== undefined`).
    pub fn has_codec(&self) -> bool {
        matches!(self.codec, KeyCodec::Custom(_))
    }

    /// Whether the key can be serialized at all.
    pub fn is_serializable(&self) -> bool {
        !matches!(self.codec, KeyCodec::Transient)
    }

    /// Registers the key so serialized entries can resolve back to it. Idempotent.
    pub fn register(&self) -> ContextResult<()> {
        register_key(Arc::new(self.clone()))
    }
}

/// A type-erased context key, as stored in the registry.
pub trait ErasedContextKey: Send + Sync {
    /// Current compiled mount ownership, supplied only by the runtime bundle codec.
    fn state_mounts(
        &self,
        _value: &(dyn Any + Send + Sync),
    ) -> Result<Vec<crate::state_layout::StateMount>, BoxError> {
        Ok(Vec::new())
    }
    fn name(&self) -> &str;
    fn has_codec(&self) -> bool;
    fn serialize_value(&self, value: &(dyn Any + Send + Sync)) -> Result<JsonValue, BoxError>;
    fn deserialize_value<'a>(
        &'a self,
        data: JsonValue,
        ctx: &'a dyn ContextReader,
    ) -> BoxFuture<'a, Result<StoredValue, BoxError>>;
}

impl<T: Send + Sync + 'static> ErasedContextKey for ContextKey<T> {
    fn state_mounts(
        &self,
        value: &(dyn Any + Send + Sync),
    ) -> Result<Vec<crate::state_layout::StateMount>, BoxError> {
        match &self.codec {
            KeyCodec::Custom(codec) => codec.state_mounts(
                value
                    .downcast_ref::<T>()
                    .ok_or("runtime bundle has an unexpected type")?,
            ),
            _ => Ok(Vec::new()),
        }
    }
    fn name(&self) -> &str {
        &self.name
    }

    fn has_codec(&self) -> bool {
        ContextKey::has_codec(self)
    }

    fn serialize_value(&self, value: &(dyn Any + Send + Sync)) -> Result<JsonValue, BoxError> {
        let value = value.downcast_ref::<T>().ok_or_else(|| {
            format!(
                "Context key \"{}\" holds a value of an unexpected type.",
                self.name
            )
        })?;
        match &self.codec {
            KeyCodec::Json { serialize, .. } => Ok(serialize(value)?),
            KeyCodec::Custom(codec) => codec.serialize(value),
            KeyCodec::Transient => Err(format!(
                "Context key \"{}\" is step-local and cannot be serialized.",
                self.name
            )
            .into()),
        }
    }

    fn deserialize_value<'a>(
        &'a self,
        data: JsonValue,
        ctx: &'a dyn ContextReader,
    ) -> BoxFuture<'a, Result<StoredValue, BoxError>> {
        match &self.codec {
            KeyCodec::Json { deserialize, .. } => {
                let result = deserialize(data)
                    .map(|value| Arc::new(value) as StoredValue)
                    .map_err(BoxError::from);
                Box::pin(async move { result })
            }
            KeyCodec::Custom(codec) => {
                let codec = *codec;
                Box::pin(async move {
                    codec
                        .deserialize(data, ctx)
                        .await
                        .map(|value| Arc::new(value) as StoredValue)
                })
            }
            KeyCodec::Transient => {
                let name = self.name.to_string();
                Box::pin(async move {
                    Err(
                        format!("Context key \"{name}\" is step-local and cannot be deserialized.")
                            .into(),
                    )
                })
            }
        }
    }
}

/// A static key submitted to the process-wide registry through `inventory`.
pub struct ContextKeyRegistration(pub &'static dyn ErasedContextKey);

inventory::collect!(ContextKeyRegistration);

struct StaticKey(&'static dyn ErasedContextKey);

impl ErasedContextKey for StaticKey {
    fn state_mounts(
        &self,
        value: &(dyn Any + Send + Sync),
    ) -> Result<Vec<crate::state_layout::StateMount>, BoxError> {
        self.0.state_mounts(value)
    }
    fn name(&self) -> &str {
        self.0.name()
    }
    fn has_codec(&self) -> bool {
        self.0.has_codec()
    }
    fn serialize_value(&self, value: &(dyn Any + Send + Sync)) -> Result<JsonValue, BoxError> {
        self.0.serialize_value(value)
    }
    fn deserialize_value<'a>(
        &'a self,
        data: JsonValue,
        ctx: &'a dyn ContextReader,
    ) -> BoxFuture<'a, Result<StoredValue, BoxError>> {
        self.0.deserialize_value(data, ctx)
    }
}

type Registry = HashMap<String, Arc<dyn ErasedContextKey>>;

/// Process-wide registry mapping key names to keys. Populated from every `context_key!` static at
/// first access and by dynamic keys as they register.
static KEY_REGISTRY: LazyLock<Mutex<Registry>> = LazyLock::new(|| {
    let mut registry = Registry::new();
    for registration in inventory::iter::<ContextKeyRegistration> {
        let key: Arc<dyn ErasedContextKey> = Arc::new(StaticKey(registration.0));
        if let Err(error) = insert_key(&mut registry, key) {
            panic!("{}", error.message());
        }
    }
    Mutex::new(registry)
});

fn insert_key(registry: &mut Registry, key: Arc<dyn ErasedContextKey>) -> ContextResult<()> {
    // The registry is last-write-wins, so a key legitimately re-registers under the same name.
    // But a collision where one key carries a (de)serialization codec and the other does not
    // silently corrupts serialization at step boundaries. Surface that case loudly.
    if let Some(existing) = registry.get(key.name())
        && existing.has_codec() != key.has_codec()
    {
        return Err(ContextError::new(format!(
            "ContextKey name collision: \"{}\" is already registered {} a codec, but a key {} a codec is being registered under the same name. This silently breaks context serialization — use a distinct name.",
            key.name(),
            if existing.has_codec() {
                "with"
            } else {
                "without"
            },
            if key.has_codec() { "with" } else { "without" },
        )));
    }
    registry.insert(key.name().to_string(), key);
    Ok(())
}

/// Registers a key by name (last write wins); errors on a codec-presence collision.
pub fn register_key(key: Arc<dyn ErasedContextKey>) -> ContextResult<()> {
    insert_key(&mut KEY_REGISTRY.lock(), key)
}

/// Looks up a registered key by name. Returns `None` for unknown names.
pub fn resolve_key(name: &str) -> Option<Arc<dyn ErasedContextKey>> {
    KEY_REGISTRY.lock().get(name).cloned()
}

/// Declares a static context key and registers it process-wide.
///
/// ```ignore
/// context_key!(pub static SESSION_ID_KEY: String = "eve.sessionId");
/// context_key!(transient pub static SANDBOX_KEY: Arc<dyn SandboxAccess> = "eve.sandbox");
/// context_key!(codec pub static CONVERSATION_KEY: ConversationContext = "eve.conversation", &CONVERSATION_CODEC);
/// ```
#[macro_export]
macro_rules! context_key {
    ($(#[$meta:meta])* $vis:vis static $NAME:ident : $T:ty = $name:expr) => {
        $(#[$meta])*
        $vis static $NAME: $crate::ContextKey<$T> = $crate::ContextKey::new($name);
        $crate::inventory::submit! { $crate::ContextKeyRegistration(&$NAME) }
    };
    (transient $(#[$meta:meta])* $vis:vis static $NAME:ident : $T:ty = $name:expr) => {
        $(#[$meta])*
        $vis static $NAME: $crate::ContextKey<$T> = $crate::ContextKey::transient($name);
        $crate::inventory::submit! { $crate::ContextKeyRegistration(&$NAME) }
    };
    (codec $(#[$meta:meta])* $vis:vis static $NAME:ident : $T:ty = $name:expr, $codec:expr) => {
        $(#[$meta])*
        $vis static $NAME: $crate::ContextKey<$T> = $crate::ContextKey::with_codec($name, $codec);
        $crate::inventory::submit! { $crate::ContextKeyRegistration(&$NAME) }
    };
}
