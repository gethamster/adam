use std::path::PathBuf;

use adam_evals::conformance::{ConformanceOptions, compare_to_golden, testing::to_ndjson};
use adam_protocol::JsonValue;
use adam_protocol::message::StreamEvent;

pub fn assert_conforms(fixture: &str, eval_id: &str, observed: &[StreamEvent]) {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap() // fixture root
        .parent()
        .unwrap() // e2e/fixtures
        .parent()
        .unwrap() // e2e
        .join("goldens")
        .join(fixture)
        .join(format!("{eval_id}.ndjson"));
    // The background-task notification embeds its fresh task id in message text
    // ("Background task task_<24 hex> (export) is completed."), which the key-based id renaming
    // cannot reach, so it is canonicalized here on the observed side (and hence in the recording).
    let observed: Vec<StreamEvent> = observed
        .iter()
        .map(canonicalize_embedded_task_ids)
        .collect();
    match std::fs::read_to_string(&path) {
        Ok(golden) => {
            let report = compare_to_golden(&observed, &golden, &ConformanceOptions::default())
                .expect("golden parses as NDJSON");
            assert!(report.conforms(), "{}", report.render());
        }
        Err(_) => {
            std::fs::create_dir_all(path.parent().unwrap()).ok();
            std::fs::write(&path, to_ndjson(&observed)).ok();
            println!("recorded golden {}", path.display());
        }
    }
}

fn canonicalize_embedded_task_ids(event: &StreamEvent) -> StreamEvent {
    let mut value = serde_json::to_value(event).expect("stream event serializes");
    rewrite_strings(&mut value);
    serde_json::from_value(value).expect("canonicalized stream event deserializes")
}

fn rewrite_strings(value: &mut JsonValue) {
    match value {
        JsonValue::String(text) => *text = replace_task_ids(text),
        JsonValue::Array(items) => items.iter_mut().for_each(rewrite_strings),
        JsonValue::Object(map) => map.values_mut().for_each(rewrite_strings),
        _ => {}
    }
}

/// Replaces every `task_` followed by exactly 24 lowercase hex digits inside running text with
/// `task_<id>`; a bare id (the whole string, e.g. a `taskId` field) is left for the key-based
/// renaming.
fn replace_task_ids(text: &str) -> String {
    const PREFIX: &str = "task_";
    const HEX_LEN: usize = 24;
    let is_hex = |b: &u8| b.is_ascii_digit() || (b'a'..=b'f').contains(b);
    if text.len() == PREFIX.len() + HEX_LEN
        && text.starts_with(PREFIX)
        && text.as_bytes()[PREFIX.len()..].iter().all(is_hex)
    {
        return text.to_string();
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find(PREFIX) {
        let (head, tail) = rest.split_at(at);
        out.push_str(head);
        let after = &tail[PREFIX.len()..];
        if after.bytes().take_while(is_hex).count() >= HEX_LEN {
            out.push_str("task_<id>");
            rest = &after[HEX_LEN..];
        } else {
            out.push_str(PREFIX);
            rest = after;
        }
    }
    out.push_str(rest);
    out
}
