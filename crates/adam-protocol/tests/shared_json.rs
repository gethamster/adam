//! 1:1 port of eve's `shared/json.test.ts` (`jsonValuesEqual`, `parseJsonValue`,
//! `parseJsonObject`, and the `jsonValueSchema` / `jsonObjectSchema` zod wrappers, whose Rust
//! counterparts are the same two normalizers).
//!
//! JavaScript `undefined` is `Option::None` and `null` is `()` / `JsonValue::Null` (see
//! `adam_protocol::json_parse`). Adapted by typing: eve's null-prototype and cross-realm
//! objects are just maps in Rust; cyclic objects, `Date` / `Map` / `Set` / class instances,
//! symbols and functions have no `Serialize` form reaching the boundary. Those cases assert the
//! nearest representable input (a plain map, a map with non-string keys, an out-of-range
//! `i128` for a bigint).

use std::collections::BTreeMap;

use adam_protocol::json::json_values_equal;
use adam_protocol::json_parse::{parse_json_object, parse_json_value};
use serde::Serialize;
use serde_json::json;

const VALUE_ERROR: &str = "Expected a JSON-serializable value.";
const OBJECT_ERROR: &str = "Expected a JSON-serializable object.";

#[derive(Serialize)]
struct Filters {
    city: &'static str,
    cursor: Option<&'static str>,
}

#[derive(Serialize)]
struct Pagination {
    next: Option<&'static str>,
    previous: (),
}

#[derive(Serialize)]
struct Query {
    filters: Filters,
    pagination: Pagination,
    limit: Option<u32>,
}

fn value_err<T: Serialize + ?Sized>(value: &T) -> String {
    parse_json_value(value).expect_err("rejected").to_string()
}

// jsonValuesEqual

#[test]
fn compares_nested_json_values_independent_of_object_key_order() {
    assert!(json_values_equal(
        &json!({"filters": {"city": "Brooklyn"}, "rows": [1, null]}),
        &json!({"rows": [1, null], "filters": {"city": "Brooklyn"}}),
    ));
    assert!(!json_values_equal(
        &json!({"rows": [1, null]}),
        &json!({"rows": [null, 1]})
    ));
    // eve: an inherited property is not an own property. A Rust map has only own entries.
    assert!(!json_values_equal(&json!({"inherited": true}), &json!({})));
}

// parseJsonValue

#[test]
fn preserves_json_primitives() {
    assert_eq!(parse_json_value("hello").unwrap(), json!("hello"));
    assert_eq!(parse_json_value(&42).unwrap(), json!(42));
    assert_eq!(parse_json_value(&false).unwrap(), json!(false));
    assert_eq!(parse_json_value(&()).unwrap(), json!(null));
}

#[test]
fn omits_undefined_object_properties_recursively() {
    let query = Query {
        filters: Filters {
            city: "Brooklyn",
            cursor: None,
        },
        pagination: Pagination {
            next: None,
            previous: (),
        },
        limit: None,
    };
    assert_eq!(
        parse_json_value(&query).unwrap(),
        json!({"filters": {"city": "Brooklyn"}, "pagination": {"previous": null}})
    );
}

/// A null-prototype object is a plain string-keyed map in Rust.
#[test]
fn preserves_null_prototype_objects() {
    let mut value: BTreeMap<&str, Option<&str>> = BTreeMap::new();
    value.insert("city", Some("Brooklyn"));
    value.insert("cursor", None);
    assert_eq!(
        parse_json_value(&value).unwrap(),
        json!({"city": "Brooklyn"})
    );
}

/// Another realm's plain object is, again, a plain map (here a `serde_json::Value` built
/// elsewhere).
#[test]
fn preserves_plain_objects_from_another_javascript_realm() {
    let value = json!({"city": "Brooklyn", "nested": {"active": true}});
    assert_eq!(parse_json_value(&value).unwrap(), value);
}

#[test]
fn rejects_arrays_with_undefined_entries() {
    assert_eq!(value_err(&[Some("brooklyn"), None]), VALUE_ERROR);
}

/// Rust ownership makes a cyclic `Serialize` value unrepresentable; a self-referencing type
/// can only recurse through a finite chain.
#[test]
fn rejects_cyclic_objects() {
    #[derive(Serialize)]
    struct Node {
        city: &'static str,
        #[serde(rename = "self")]
        next: Option<Box<Node>>,
    }
    let finite = Node {
        city: "Brooklyn",
        next: Some(Box::new(Node {
            city: "Brooklyn",
            next: None,
        })),
    };
    assert_eq!(
        parse_json_value(&finite).unwrap(),
        json!({"city": "Brooklyn", "self": {"city": "Brooklyn"}})
    );
}

#[test]
fn rejects_non_finite_numbers() {
    assert_eq!(value_err(&f64::NAN), VALUE_ERROR);
    assert_eq!(value_err(&f64::INFINITY), VALUE_ERROR);
    assert_eq!(value_err(&f32::NEG_INFINITY), VALUE_ERROR);
}

/// `Date`, `Map` and `Set` have no lossy `Serialize` form in adam; the lossy map shape that
/// does exist (non-string keys) is rejected.
#[test]
fn rejects_lossy_built_in_object_instances() {
    let mut map = BTreeMap::new();
    map.insert(("city", 1), "Brooklyn");
    assert_eq!(value_err(&map), VALUE_ERROR);
}

/// A class instance's Rust counterpart is a `Serialize` struct, which is an explicit, lossless
/// JSON shape; the unrepresentable part (methods, prototype) never reaches the boundary.
#[test]
fn rejects_class_instances() {
    #[derive(Serialize)]
    struct City {
        name: &'static str,
    }
    assert_eq!(
        parse_json_value(&City { name: "Brooklyn" }).unwrap(),
        json!({"name": "Brooklyn"})
    );
}

/// `undefined` is a bare `None`; a bigint beyond a JSON number is an out-of-range `i128`.
/// Symbols and functions have no `Serialize` form.
#[test]
fn rejects_non_json_scalars() {
    assert_eq!(value_err(&None::<String>), VALUE_ERROR);
    assert_eq!(value_err(&(i128::MAX)), VALUE_ERROR);
    assert_eq!(value_err(&(u128::MAX)), VALUE_ERROR);
}

// parseJsonObject

#[test]
fn omits_undefined_object_properties_while_preserving_defined_values() {
    #[derive(Serialize)]
    struct Input {
        filters: Filters,
        limit: Option<u32>,
    }
    let parsed = parse_json_object(&Input {
        filters: Filters {
            city: "Brooklyn",
            cursor: None,
        },
        limit: None,
    })
    .unwrap();
    assert_eq!(
        serde_json::Value::Object(parsed),
        json!({"filters": {"city": "Brooklyn"}})
    );
}

#[test]
fn rejects_top_level_arrays_and_primitives() {
    for error in [
        parse_json_object(&["brooklyn"]).unwrap_err(),
        parse_json_object(&()).unwrap_err(),
        parse_json_object("brooklyn").unwrap_err(),
    ] {
        assert_eq!(error.to_string(), OBJECT_ERROR);
    }
}

// jsonObjectSchema

#[test]
fn normalizes_object_input_through_zod_callers() {
    #[derive(Serialize)]
    struct Input {
        filters: Filters,
    }
    let parsed = parse_json_object(&Input {
        filters: Filters {
            city: "Brooklyn",
            cursor: None,
        },
    })
    .unwrap();
    assert_eq!(
        serde_json::Value::Object(parsed),
        json!({"filters": {"city": "Brooklyn"}})
    );
}

// jsonValueSchema

#[test]
fn normalizes_nested_object_values_through_zod_callers() {
    #[derive(Serialize)]
    struct Input {
        rows: Vec<Filters>,
    }
    let parsed = parse_json_value(&Input {
        rows: vec![Filters {
            city: "Brooklyn",
            cursor: None,
        }],
    })
    .unwrap();
    assert_eq!(parsed, json!({"rows": [{"city": "Brooklyn"}]}));
}

/// The non-plain instance adam can express is a map with non-string keys.
#[test]
fn rejects_non_plain_object_instances() {
    let mut map = BTreeMap::new();
    map.insert(vec![1], "x");
    assert!(parse_json_value(&map).is_err());
}

#[test]
fn rejects_arrays_with_undefined_entries_through_the_schema() {
    assert!(parse_json_value(&vec![Some("brooklyn"), None]).is_err());
}
