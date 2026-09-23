//! The JSON boundary normalizer (`shared/json.ts::parseJsonValue` / `parseJsonObject`, and the
//! `jsonValueSchema` / `jsonObjectSchema` wrappers in `shared/json-schemas.ts`).
//!
//! eve normalizes an arbitrary runtime value before it crosses a workflow or step boundary:
//! object properties whose value is `undefined` are omitted, and lossy values (`NaN`,
//! `Infinity`, `undefined` array entries, a bare `undefined`, bigints) are rejected with
//! `Expected a JSON-serializable value.`. adam's runtime values are `Serialize` types, so the
//! normalizer is a serde serializer with the same rules, mapping `Option::None` to `undefined`
//! and `()` / [`JsonValue::Null`] to `null`:
//!
//! - a `None` struct field or map value is omitted (an optional field left unset);
//! - a `None` array entry, a top-level `None`, a non-finite float, an `i128`/`u128` that does
//!   not fit a JSON number, and a map key that is not a string or number are rejected.
//!
//! eve's remaining rejections (cyclic objects, `Date` / `Map` / `Set` / class instances,
//! symbols, functions) have no `Serialize` counterpart that reaches this boundary.

use serde::ser::{self, Serialize};

use crate::json::{JsonObject, JsonValue};

const JSON_VALUE_ERROR_MESSAGE: &str = "Expected a JSON-serializable value.";
const JSON_OBJECT_ERROR_MESSAGE: &str = "Expected a JSON-serializable object.";

/// A value could not cross the JSON boundary (eve throws a `TypeError` with this message).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct JsonBoundaryError(pub String);

impl JsonBoundaryError {
    fn value() -> Self {
        Self(JSON_VALUE_ERROR_MESSAGE.into())
    }
}

impl ser::Error for JsonBoundaryError {
    fn custom<T: std::fmt::Display>(_msg: T) -> Self {
        Self::value()
    }
}

/// Returns the normalized JSON value for one runtime payload (`parseJsonValue`).
pub fn parse_json_value<T: Serialize + ?Sized>(value: &T) -> Result<JsonValue, JsonBoundaryError> {
    match value.serialize(Normalizer)? {
        Slot::Value(value) => Ok(value),
        Slot::Undefined => Err(JsonBoundaryError::value()),
    }
}

/// Returns the normalized JSON object for one runtime payload; top-level arrays and primitives
/// are rejected (`parseJsonObject`).
pub fn parse_json_object<T: Serialize + ?Sized>(
    value: &T,
) -> Result<JsonObject, JsonBoundaryError> {
    match parse_json_value(value)? {
        JsonValue::Object(object) => Ok(object),
        _ => Err(JsonBoundaryError(JSON_OBJECT_ERROR_MESSAGE.into())),
    }
}

/// One serialized position: a JSON value, or JavaScript's `undefined`.
enum Slot {
    Undefined,
    Value(JsonValue),
}

fn value(value: impl Into<JsonValue>) -> Result<Slot, JsonBoundaryError> {
    Ok(Slot::Value(value.into()))
}

fn finite(number: f64) -> Result<Slot, JsonBoundaryError> {
    serde_json::Number::from_f64(number)
        .map(|n| Slot::Value(JsonValue::Number(n)))
        .ok_or_else(JsonBoundaryError::value)
}

fn element<T: Serialize + ?Sized>(item: &T) -> Result<JsonValue, JsonBoundaryError> {
    match item.serialize(Normalizer)? {
        Slot::Value(value) => Ok(value),
        // `[x, undefined]` is not JSON-serializable without loss.
        Slot::Undefined => Err(JsonBoundaryError::value()),
    }
}

fn insert<T: Serialize + ?Sized>(
    object: &mut JsonObject,
    key: String,
    entry: &T,
) -> Result<(), JsonBoundaryError> {
    if let Slot::Value(value) = entry.serialize(Normalizer)? {
        object.insert(key, value);
    }
    Ok(())
}

struct Normalizer;

struct SeqNormalizer {
    items: Vec<JsonValue>,
    variant: Option<&'static str>,
}

struct MapNormalizer {
    object: JsonObject,
    pending_key: Option<String>,
    variant: Option<&'static str>,
}

fn wrap(variant: Option<&'static str>, inner: JsonValue) -> Slot {
    match variant {
        None => Slot::Value(inner),
        Some(name) => {
            let mut object = JsonObject::new();
            object.insert(name.to_string(), inner);
            Slot::Value(JsonValue::Object(object))
        }
    }
}

impl ser::Serializer for Normalizer {
    type Ok = Slot;
    type Error = JsonBoundaryError;
    type SerializeSeq = SeqNormalizer;
    type SerializeTuple = SeqNormalizer;
    type SerializeTupleStruct = SeqNormalizer;
    type SerializeTupleVariant = SeqNormalizer;
    type SerializeMap = MapNormalizer;
    type SerializeStruct = MapNormalizer;
    type SerializeStructVariant = MapNormalizer;

    fn serialize_bool(self, v: bool) -> Result<Slot, Self::Error> {
        value(v)
    }
    fn serialize_i8(self, v: i8) -> Result<Slot, Self::Error> {
        value(v)
    }
    fn serialize_i16(self, v: i16) -> Result<Slot, Self::Error> {
        value(v)
    }
    fn serialize_i32(self, v: i32) -> Result<Slot, Self::Error> {
        value(v)
    }
    fn serialize_i64(self, v: i64) -> Result<Slot, Self::Error> {
        value(v)
    }
    fn serialize_i128(self, v: i128) -> Result<Slot, Self::Error> {
        i64::try_from(v)
            .map_err(|_| JsonBoundaryError::value())
            .and_then(value)
    }
    fn serialize_u8(self, v: u8) -> Result<Slot, Self::Error> {
        value(v)
    }
    fn serialize_u16(self, v: u16) -> Result<Slot, Self::Error> {
        value(v)
    }
    fn serialize_u32(self, v: u32) -> Result<Slot, Self::Error> {
        value(v)
    }
    fn serialize_u64(self, v: u64) -> Result<Slot, Self::Error> {
        value(v)
    }
    fn serialize_u128(self, v: u128) -> Result<Slot, Self::Error> {
        u64::try_from(v)
            .map_err(|_| JsonBoundaryError::value())
            .and_then(value)
    }
    fn serialize_f32(self, v: f32) -> Result<Slot, Self::Error> {
        finite(f64::from(v))
    }
    fn serialize_f64(self, v: f64) -> Result<Slot, Self::Error> {
        finite(v)
    }
    fn serialize_char(self, v: char) -> Result<Slot, Self::Error> {
        value(v.to_string())
    }
    fn serialize_str(self, v: &str) -> Result<Slot, Self::Error> {
        value(v)
    }
    fn serialize_bytes(self, v: &[u8]) -> Result<Slot, Self::Error> {
        value(v.iter().map(|b| JsonValue::from(*b)).collect::<Vec<_>>())
    }
    fn serialize_none(self) -> Result<Slot, Self::Error> {
        Ok(Slot::Undefined)
    }
    fn serialize_some<T: Serialize + ?Sized>(self, v: &T) -> Result<Slot, Self::Error> {
        v.serialize(self)
    }
    fn serialize_unit(self) -> Result<Slot, Self::Error> {
        value(JsonValue::Null)
    }
    fn serialize_unit_struct(self, _name: &'static str) -> Result<Slot, Self::Error> {
        value(JsonValue::Null)
    }
    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
    ) -> Result<Slot, Self::Error> {
        value(variant)
    }
    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        v: &T,
    ) -> Result<Slot, Self::Error> {
        v.serialize(self)
    }
    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        v: &T,
    ) -> Result<Slot, Self::Error> {
        let mut object = JsonObject::new();
        insert(&mut object, variant.to_string(), v)?;
        value(JsonValue::Object(object))
    }
    fn serialize_seq(self, len: Option<usize>) -> Result<SeqNormalizer, Self::Error> {
        Ok(SeqNormalizer {
            items: Vec::with_capacity(len.unwrap_or(0)),
            variant: None,
        })
    }
    fn serialize_tuple(self, len: usize) -> Result<SeqNormalizer, Self::Error> {
        self.serialize_seq(Some(len))
    }
    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        len: usize,
    ) -> Result<SeqNormalizer, Self::Error> {
        self.serialize_seq(Some(len))
    }
    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<SeqNormalizer, Self::Error> {
        Ok(SeqNormalizer {
            items: Vec::with_capacity(len),
            variant: Some(variant),
        })
    }
    fn serialize_map(self, _len: Option<usize>) -> Result<MapNormalizer, Self::Error> {
        Ok(MapNormalizer {
            object: JsonObject::new(),
            pending_key: None,
            variant: None,
        })
    }
    fn serialize_struct(
        self,
        _name: &'static str,
        len: usize,
    ) -> Result<MapNormalizer, Self::Error> {
        self.serialize_map(Some(len))
    }
    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        _len: usize,
    ) -> Result<MapNormalizer, Self::Error> {
        Ok(MapNormalizer {
            object: JsonObject::new(),
            pending_key: None,
            variant: Some(variant),
        })
    }
}

macro_rules! seq_impl {
    ($trait:ident, $method:ident) => {
        impl ser::$trait for SeqNormalizer {
            type Ok = Slot;
            type Error = JsonBoundaryError;
            fn $method<T: Serialize + ?Sized>(&mut self, item: &T) -> Result<(), Self::Error> {
                self.items.push(element(item)?);
                Ok(())
            }
            fn end(self) -> Result<Slot, Self::Error> {
                Ok(wrap(self.variant, JsonValue::Array(self.items)))
            }
        }
    };
}
seq_impl!(SerializeSeq, serialize_element);
seq_impl!(SerializeTuple, serialize_element);
seq_impl!(SerializeTupleStruct, serialize_field);
seq_impl!(SerializeTupleVariant, serialize_field);

impl ser::SerializeMap for MapNormalizer {
    type Ok = Slot;
    type Error = JsonBoundaryError;
    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Self::Error> {
        let key = match key.serialize(Normalizer)? {
            Slot::Value(JsonValue::String(key)) => key,
            Slot::Value(JsonValue::Number(key)) => key.to_string(),
            _ => return Err(JsonBoundaryError::value()),
        };
        self.pending_key = Some(key);
        Ok(())
    }
    fn serialize_value<T: Serialize + ?Sized>(&mut self, entry: &T) -> Result<(), Self::Error> {
        let key = self
            .pending_key
            .take()
            .ok_or_else(JsonBoundaryError::value)?;
        insert(&mut self.object, key, entry)
    }
    fn end(self) -> Result<Slot, Self::Error> {
        Ok(wrap(self.variant, JsonValue::Object(self.object)))
    }
}

macro_rules! struct_impl {
    ($trait:ident) => {
        impl ser::$trait for MapNormalizer {
            type Ok = Slot;
            type Error = JsonBoundaryError;
            fn serialize_field<T: Serialize + ?Sized>(
                &mut self,
                key: &'static str,
                entry: &T,
            ) -> Result<(), Self::Error> {
                insert(&mut self.object, key.to_string(), entry)
            }
            fn end(self) -> Result<Slot, Self::Error> {
                Ok(wrap(self.variant, JsonValue::Object(self.object)))
            }
        }
    };
}
struct_impl!(SerializeStruct);
struct_impl!(SerializeStructVariant);
