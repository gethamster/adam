//! What a typed value holds in memory once parsed, counted without building it.
//!
//! [`parsed_bytes`] walks a value's serialization and adds up what
//! [`super::json_value_bytes`] counts on its JSON tree: the same nodes, strings and object
//! entries, in the same shapes `serde_json::to_value` gives them. Building that tree for every
//! event of a long run allocates the run's journal a second time, one event at a time; counting
//! allocates nothing but a map key that is not already a string.
use serde::ser::{self, Impossible, Serialize};

const NODE: usize = std::mem::size_of::<serde_json::Value>();
/// A map entry also carries its key's String and the map's own per-entry overhead.
const ENTRY: usize = std::mem::size_of::<String>() + 2 * std::mem::size_of::<usize>();
/// How `serde_json` marks a raw JSON text; `to_value` parses it into a tree.
const RAW_VALUE: &str = "$serde_json::private::RawValue";

/// Bytes `item` holds as a parsed JSON tree, or `None` where it has no JSON form.
pub(super) fn parsed_bytes<T: Serialize + ?Sized>(item: &T) -> Option<usize> {
    item.serialize(Counter).ok()
}

/// The value has no JSON form, as when `serde_json::to_value` refuses it.
#[derive(Debug)]
struct NoJsonForm;

impl std::fmt::Display for NoJsonForm {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("the value has no JSON form")
    }
}

impl std::error::Error for NoJsonForm {}

impl ser::Error for NoJsonForm {
    fn custom<T: std::fmt::Display>(_: T) -> Self {
        Self
    }
}

type Counted = Result<usize, NoJsonForm>;

/// An object with one entry named `variant`, as an enum variant with content serializes.
fn variant_bytes(variant: &str, content: usize) -> usize {
    NODE + ENTRY + variant.len() + content
}

struct Counter;

/// The elements or entries counted so far of an array or object, with the variant that wraps it.
struct Compound {
    bytes: usize,
    variant: Option<&'static str>,
    raw: bool,
}

impl Compound {
    fn new(variant: Option<&'static str>) -> Self {
        Self {
            bytes: 0,
            variant,
            raw: false,
        }
    }

    fn element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), NoJsonForm> {
        self.bytes += value.serialize(Counter)?;
        Ok(())
    }

    fn entry<T: Serialize + ?Sized>(&mut self, key: usize, value: &T) -> Result<(), NoJsonForm> {
        self.bytes += ENTRY + key + value.serialize(Counter)?;
        Ok(())
    }

    fn finish(self) -> Counted {
        let own = NODE + self.bytes;
        Ok(match self.variant {
            Some(variant) => variant_bytes(variant, own),
            None => own,
        })
    }
}

macro_rules! scalar {
    ($($method:ident: $ty:ty,)*) => {$(
        fn $method(self, _: $ty) -> Counted {
            Ok(NODE)
        }
    )*};
}

impl ser::Serializer for Counter {
    type Ok = usize;
    type Error = NoJsonForm;
    type SerializeSeq = Compound;
    type SerializeTuple = Compound;
    type SerializeTupleStruct = Compound;
    type SerializeTupleVariant = Compound;
    type SerializeMap = Compound;
    type SerializeStruct = Compound;
    type SerializeStructVariant = Compound;

    scalar! {
        serialize_bool: bool,
        serialize_i8: i8, serialize_i16: i16, serialize_i32: i32, serialize_i64: i64,
        serialize_u8: u8, serialize_u16: u16, serialize_u32: u32, serialize_u64: u64,
        serialize_f32: f32, serialize_f64: f64,
    }

    fn serialize_i128(self, value: i128) -> Counted {
        if u64::try_from(value).is_ok() || i64::try_from(value).is_ok() {
            Ok(NODE)
        } else {
            Err(NoJsonForm)
        }
    }

    fn serialize_u128(self, value: u128) -> Counted {
        u64::try_from(value).map(|_| NODE).map_err(|_| NoJsonForm)
    }

    fn serialize_char(self, value: char) -> Counted {
        Ok(NODE + value.len_utf8())
    }

    fn serialize_str(self, value: &str) -> Counted {
        Ok(NODE + value.len())
    }

    /// Bytes become an array of numbers.
    fn serialize_bytes(self, value: &[u8]) -> Counted {
        Ok(NODE + NODE * value.len())
    }

    fn serialize_none(self) -> Counted {
        Ok(NODE)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Counted {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Counted {
        Ok(NODE)
    }

    fn serialize_unit_struct(self, _: &'static str) -> Counted {
        Ok(NODE)
    }

    fn serialize_unit_variant(self, _: &'static str, _: u32, variant: &'static str) -> Counted {
        Ok(NODE + variant.len())
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Counted {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        value: &T,
    ) -> Counted {
        Ok(variant_bytes(variant, value.serialize(self)?))
    }

    fn serialize_seq(self, _: Option<usize>) -> Result<Compound, NoJsonForm> {
        Ok(Compound::new(None))
    }

    fn serialize_tuple(self, _: usize) -> Result<Compound, NoJsonForm> {
        Ok(Compound::new(None))
    }

    fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Compound, NoJsonForm> {
        Ok(Compound::new(None))
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        _: usize,
    ) -> Result<Compound, NoJsonForm> {
        Ok(Compound::new(Some(variant)))
    }

    fn serialize_map(self, _: Option<usize>) -> Result<Compound, NoJsonForm> {
        Ok(Compound::new(None))
    }

    fn serialize_struct(self, name: &'static str, _: usize) -> Result<Compound, NoJsonForm> {
        Ok(Compound {
            raw: name == RAW_VALUE,
            ..Compound::new(None)
        })
    }

    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        _: usize,
    ) -> Result<Compound, NoJsonForm> {
        Ok(Compound::new(Some(variant)))
    }
}

macro_rules! elements {
    ($($trait:ident: $method:ident,)*) => {$(
        impl ser::$trait for Compound {
            type Ok = usize;
            type Error = NoJsonForm;

            fn $method<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), NoJsonForm> {
                self.element(value)
            }

            fn end(self) -> Counted {
                self.finish()
            }
        }
    )*};
}

elements! {
    SerializeSeq: serialize_element,
    SerializeTuple: serialize_element,
    SerializeTupleStruct: serialize_field,
    SerializeTupleVariant: serialize_field,
}

impl ser::SerializeMap for Compound {
    type Ok = usize;
    type Error = NoJsonForm;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), NoJsonForm> {
        self.bytes += ENTRY + key.serialize(KeyLength)?;
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), NoJsonForm> {
        self.element(value)
    }

    fn end(self) -> Counted {
        self.finish()
    }
}

impl ser::SerializeStruct for Compound {
    type Ok = usize;
    type Error = NoJsonForm;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), NoJsonForm> {
        if self.raw {
            // A raw JSON text is parsed into its tree, so count that tree.
            let text = serde_json::to_value(value).map_err(|_| NoJsonForm)?;
            let tree: serde_json::Value = text
                .as_str()
                .and_then(|text| serde_json::from_str(text).ok())
                .ok_or(NoJsonForm)?;
            self.bytes = super::json_value_bytes(&tree);
            return Ok(());
        }
        self.entry(key.len(), value)
    }

    fn end(self) -> Counted {
        if self.raw {
            return Ok(self.bytes);
        }
        self.finish()
    }
}

impl ser::SerializeStructVariant for Compound {
    type Ok = usize;
    type Error = NoJsonForm;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), NoJsonForm> {
        self.entry(key.len(), value)
    }

    fn end(self) -> Counted {
        self.finish()
    }
}

/// The length of a map key as JSON text gives it: a string as it is, a number or boolean in
/// its text form. Anything else is not a JSON key.
struct KeyLength;

macro_rules! key_text {
    ($($method:ident: $ty:ty,)*) => {$(
        fn $method(self, value: $ty) -> Counted {
            Ok(value.to_string().len())
        }
    )*};
}

macro_rules! not_a_key {
    ($($method:ident($($ty:ty),*) -> $ok:ty,)*) => {$(
        fn $method(self, $(_: $ty),*) -> Result<$ok, NoJsonForm> {
            Err(NoJsonForm)
        }
    )*};
}

impl ser::Serializer for KeyLength {
    type Ok = usize;
    type Error = NoJsonForm;
    type SerializeSeq = Impossible<usize, NoJsonForm>;
    type SerializeTuple = Impossible<usize, NoJsonForm>;
    type SerializeTupleStruct = Impossible<usize, NoJsonForm>;
    type SerializeTupleVariant = Impossible<usize, NoJsonForm>;
    type SerializeMap = Impossible<usize, NoJsonForm>;
    type SerializeStruct = Impossible<usize, NoJsonForm>;
    type SerializeStructVariant = Impossible<usize, NoJsonForm>;

    key_text! {
        serialize_bool: bool,
        serialize_i8: i8, serialize_i16: i16, serialize_i32: i32, serialize_i64: i64,
        serialize_i128: i128,
        serialize_u8: u8, serialize_u16: u16, serialize_u32: u32, serialize_u64: u64,
        serialize_u128: u128,
    }

    fn serialize_f32(self, value: f32) -> Counted {
        self.serialize_f64(f64::from(value))
    }

    fn serialize_f64(self, value: f64) -> Counted {
        serde_json::Number::from_f64(value)
            .map(|number| number.to_string().len())
            .ok_or(NoJsonForm)
    }

    fn serialize_char(self, value: char) -> Counted {
        Ok(value.len_utf8())
    }

    fn serialize_str(self, value: &str) -> Counted {
        Ok(value.len())
    }

    fn serialize_unit_variant(self, _: &'static str, _: u32, variant: &'static str) -> Counted {
        Ok(variant.len())
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Counted {
        value.serialize(self)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, _: &T) -> Counted {
        Err(NoJsonForm)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: &T,
    ) -> Counted {
        Err(NoJsonForm)
    }

    not_a_key! {
        serialize_bytes(&[u8]) -> usize,
        serialize_none() -> usize,
        serialize_unit() -> usize,
        serialize_unit_struct(&'static str) -> usize,
        serialize_seq(Option<usize>) -> Self::SerializeSeq,
        serialize_tuple(usize) -> Self::SerializeTuple,
        serialize_tuple_struct(&'static str, usize) -> Self::SerializeTupleStruct,
        serialize_tuple_variant(&'static str, u32, &'static str, usize) -> Self::SerializeTupleVariant,
        serialize_map(Option<usize>) -> Self::SerializeMap,
        serialize_struct(&'static str, usize) -> Self::SerializeStruct,
        serialize_struct_variant(&'static str, u32, &'static str, usize) -> Self::SerializeStructVariant,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::retained::json_value_bytes;
    use serde::Serialize;
    use std::collections::BTreeMap;

    #[derive(Serialize)]
    #[serde(tag = "type", rename_all = "snake_case")]
    enum Tagged {
        StepCompleted { output: serde_json::Value },
        Bare,
    }

    #[derive(Serialize)]
    enum Shape {
        Unit,
        Newtype(String),
        Tuple(u8, String),
        Struct { name: String },
    }

    #[derive(Serialize)]
    struct Wrapper(Vec<u8>);

    #[derive(Serialize)]
    struct Sample {
        id: String,
        slot: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        absent: Option<String>,
        present: Option<String>,
        nothing: Option<u8>,
        at: chrono::DateTime<chrono::Utc>,
        #[serde(flatten)]
        data: Tagged,
        shapes: Vec<Shape>,
        by_number: BTreeMap<u32, bool>,
        by_name: BTreeMap<String, f64>,
        pair: (i64, char),
        wrapped: Wrapper,
        unit: (),
        raw: Box<serde_json::value::RawValue>,
    }

    fn sample(data: Tagged) -> Sample {
        Sample {
            id: "evnt_1".into(),
            slot: 7,
            absent: None,
            present: Some("here".into()),
            nothing: None,
            at: chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap(),
            data,
            shapes: vec![
                Shape::Unit,
                Shape::Newtype("text".into()),
                Shape::Tuple(1, "two".into()),
                Shape::Struct { name: "n".into() },
            ],
            by_number: BTreeMap::from([(1, true), (20, false)]),
            by_name: BTreeMap::from([("a".into(), 1.5), ("bc".into(), -2.0)]),
            pair: (-3, 'é'),
            wrapped: Wrapper(vec![1, 2, 3]),
            unit: (),
            raw: serde_json::value::RawValue::from_string(
                r#"{"k":[1,"two",null,{"deep":true}]}"#.into(),
            )
            .unwrap(),
        }
    }

    #[test]
    fn counting_matches_the_parsed_tree() {
        let payload = serde_json::json!({
            "messages": vec![serde_json::json!({"role": "user", "content": "x".repeat(1000)}); 5],
            "n": [1, 2.5, -3, null, true],
            "nested": {"a": {"b": {"c": "d"}}},
        });
        for item in [
            sample(Tagged::StepCompleted { output: payload }),
            sample(Tagged::Bare),
        ] {
            let tree = serde_json::to_value(&item).unwrap();
            assert_eq!(parsed_bytes(&item), Some(json_value_bytes(&tree)));
        }
    }

    #[test]
    fn a_value_without_a_json_form_is_not_counted() {
        let keyed_by_list = BTreeMap::from([(vec![1], 1)]);
        assert!(serde_json::to_value(&keyed_by_list).is_err());
        assert_eq!(parsed_bytes(&keyed_by_list), None);
        assert!(serde_json::to_value(u128::MAX).is_err());
        assert_eq!(parsed_bytes(&u128::MAX), None);
    }
}
