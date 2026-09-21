//! Shared helpers for adam's schema-drift conformance tests (plan decision 14).
//!
//! The static gates in this crate load an already-committed golden artifact (a compiled-manifest
//! or discovery-manifest `insta` snapshot, or the protocol event union), compute a structural
//! fingerprint of it, and compare that fingerprint against a checked-in inventory file under
//! `fixtures/`. A field rename or removal changes the fingerprint and fails the test; a
//! deliberate schema change updates the inventory file in the same commit, the same way an
//! `insta` snapshot itself is reviewed and re-blessed.
//!
//! See `tests/schema_drift.rs` for the gates that use these helpers.

use std::collections::BTreeSet;

use serde_json::Value;

/// One JSON object's key set, sorted so two objects with the same fields serialized in a
/// different order compare equal.
pub type KeySet = Vec<String>;

/// Strips an `insta` snapshot file's YAML front matter (the `---`-delimited `source:` and
/// `expression:` header `insta` always writes) and returns the raw snapshot body that follows
/// the second `---` line.
///
/// # Panics
///
/// Panics if `text` does not contain two `---`-only lines, since that means it is not a
/// well-formed `insta` snapshot.
pub fn strip_insta_frontmatter(text: &str) -> &str {
    let mut seen = 0usize;
    let mut offset = 0usize;
    for line in text.split_inclusive('\n') {
        offset += line.len();
        if line.trim_end_matches(['\r', '\n']) == "---" {
            seen += 1;
            if seen == 2 {
                return text[offset..].trim_start_matches('\n');
            }
        }
    }
    panic!("expected an insta snapshot with two `---` front-matter delimiter lines, found none");
}

/// Recursively collects the sorted key set of every JSON object found in `value` -- including
/// objects nested inside arrays and other objects -- into `acc`.
///
/// A JSON object that is really a dynamic map (for example the compiled manifest's `bindings`,
/// keyed by registry-qualified module id rather than a fixed field name) still contributes one
/// entry: its literal key set at the time the golden fixture was captured. That is intentional --
/// it pins the fixture's exact shape, and a change to the fixture's own content is already a
/// deliberate, reviewed edit (of both the `insta` snapshot and this crate's inventory file), not
/// an accidental drift the gate needs to distinguish from a real field rename.
pub fn collect_key_sets(value: &Value, acc: &mut BTreeSet<KeySet>) {
    match value {
        Value::Object(map) => {
            let mut keys: KeySet = map.keys().cloned().collect();
            keys.sort();
            acc.insert(keys);
            for v in map.values() {
                collect_key_sets(v, acc);
            }
        }
        Value::Array(items) => {
            for v in items {
                collect_key_sets(v, acc);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_two_dash_delimited_lines() {
        let snap = "---\nsource: x\nexpression: y\n---\n{\"a\":1}\n";
        assert_eq!(strip_insta_frontmatter(snap), "{\"a\":1}\n");
    }

    #[test]
    #[should_panic(expected = "found none")]
    fn panics_without_two_delimiters() {
        strip_insta_frontmatter("not a snapshot");
    }

    #[test]
    fn collects_nested_object_shapes() {
        let value: Value = serde_json::json!({
            "a": 1,
            "b": {"x": 1, "y": 2},
            "c": [{"x": 1, "y": 2}, {"z": 3}],
        });
        let mut acc = BTreeSet::new();
        collect_key_sets(&value, &mut acc);
        assert!(acc.contains(&vec!["a".to_string(), "b".to_string(), "c".to_string()]));
        assert!(acc.contains(&vec!["x".to_string(), "y".to_string()]));
        assert!(acc.contains(&vec!["z".to_string()]));
        assert_eq!(acc.len(), 3);
    }
}
