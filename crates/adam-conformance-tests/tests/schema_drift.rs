//! Checks the exported protocol event names against their public inventory.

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
        35,
        "the protocol event union (`StreamEventBody`) is documented as having exactly 35 \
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
