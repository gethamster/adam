//! Rough token estimate: serialized JSON length / 4 (`harness/token-estimate.ts`).

use adam_protocol::js_length;
use serde::Serialize;

/// `JSON.stringify(value).length / 4`, measured in UTF-16 code units like eve.
pub fn estimate_tokens<T: Serialize + ?Sized>(value: &T) -> f64 {
    let serialized = serde_json::to_string(value).unwrap_or_default();
    js_length(&serialized) as f64 / 4.0
}
