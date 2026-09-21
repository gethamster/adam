//! Schema-drift gates (plan decision 14).
//!
//! Each test loads a checked-in golden artifact, computes its structural fingerprint, and
//! compares that fingerprint against a checked-in inventory file under `fixtures/`. A field
//! rename or removal in the compiled manifest, the discovery manifest, or the protocol event
//! union changes the fingerprint and fails the test here -- a deliberate schema change instead
//! updates the relevant `fixtures/*.json` file in the same commit.

use std::collections::BTreeSet;

use adam_conformance_tests::{KeySet, collect_key_sets, strip_insta_frontmatter};

fn key_sets_from_insta_snapshot(path: &str) -> BTreeSet<KeySet> {
    let text = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("reading {path}: {e}"));
    let body = strip_insta_frontmatter(&text);
    let value: serde_json::Value =
        serde_json::from_str(body).unwrap_or_else(|e| panic!("parsing JSON body of {path}: {e}"));
    let mut acc = BTreeSet::new();
    collect_key_sets(&value, &mut acc);
    acc
}

fn key_set_inventory(path: &str) -> BTreeSet<KeySet> {
    let text = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("reading {path}: {e}"));
    let sets: Vec<KeySet> =
        serde_json::from_str(&text).unwrap_or_else(|e| panic!("parsing {path}: {e}"));
    sets.into_iter().collect()
}

/// Asserts that every object shape in the golden snapshot at `golden_path` is accounted for by
/// the checked-in inventory at `inventory_path`, and vice versa.
fn assert_key_shapes_match_inventory(golden_path: &str, inventory_path: &str) {
    let actual = key_sets_from_insta_snapshot(golden_path);
    let expected = key_set_inventory(inventory_path);

    let missing_from_golden: Vec<&KeySet> = expected.difference(&actual).collect();
    let missing_from_inventory: Vec<&KeySet> = actual.difference(&expected).collect();

    assert!(
        missing_from_golden.is_empty() && missing_from_inventory.is_empty(),
        "schema drift between `{golden_path}` and `{inventory_path}`:\n\
         - key sets in the inventory but no longer produced by the golden (a field was likely \
         renamed or removed): {missing_from_golden:#?}\n\
         - key sets produced by the golden but not yet in the inventory (update \
         `{inventory_path}` if this is an intentional schema change): {missing_from_inventory:#?}"
    );
}

#[test]
fn compiled_manifest_key_shapes_match_inventory() {
    assert_key_shapes_match_inventory(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../adam-compiler/tests/snapshots/compile_from_memory__compiled_manifest_golden.snap"
        ),
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/fixtures/compiled_manifest_key_inventory.json"
        ),
    );
}

#[test]
fn discovery_manifest_key_shapes_match_inventory() {
    assert_key_shapes_match_inventory(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../adam-discover/tests/snapshots/agent_integration__emits_the_full_manifest_in_eve_key_order.snap"
        ),
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/fixtures/discovery_manifest_key_inventory.json"
        ),
    );
}

#[test]
fn protocol_event_union_matches_inventory() {
    let inventory_path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/fixtures/protocol_event_union.json"
    );
    let text = std::fs::read_to_string(inventory_path)
        .unwrap_or_else(|e| panic!("reading {inventory_path}: {e}"));
    let expected: Vec<String> =
        serde_json::from_str(&text).unwrap_or_else(|e| panic!("parsing {inventory_path}: {e}"));

    assert_eq!(
        adam_protocol::STREAM_EVENT_TYPES.len(),
        34,
        "the protocol event union (`StreamEventBody`) is documented as having exactly 34 \
         variants (plan decision 14); update this test deliberately if that count changes"
    );
    assert_eq!(
        adam_protocol::STREAM_EVENT_TYPES.as_slice(),
        expected.as_slice(),
        "StreamEventBody's `type` discriminator strings drifted from the checked-in inventory \
         at `{inventory_path}`; a rename, reorder, addition, or removal of a variant's `type` \
         must update this file in the same commit"
    );
}
