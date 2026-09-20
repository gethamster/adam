//! Shared wire-shaped types (`eve-buzz-acp-adapter/src/types.ts`).

use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

/// The channel and triggering event a Buzz prompt resolved to, plus an optional thread reply
/// anchor. Ported verbatim from `BuzzRoute`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BuzzRoute {
    pub channel_id: String,
    pub triggering_event_id: String,
    pub reply_to: Option<String>,
}

/// A loosely typed JSON-RPC 2.0 message: the proxy only needs to route on `id`/`method` and
/// mutate `params`/`result` generically, exactly like eve's `JsonRpcMessage`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct JsonRpcMessage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jsonrpc: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<JsonValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<serde_json::Map<String, JsonValue>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Map<String, JsonValue>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonValue>,
}

impl JsonRpcMessage {
    /// A stable key for correlating a response with the request that produced it, matching eve's
    /// `keyForId` (`${typeof id}:${String(id)}`) closely enough to disambiguate a numeric `1`
    /// from a string `"1"`.
    pub fn id_key(id: &JsonValue) -> String {
        match id {
            JsonValue::String(s) => format!("string:{s}"),
            JsonValue::Number(n) => format!("number:{n}"),
            JsonValue::Bool(b) => format!("boolean:{b}"),
            JsonValue::Null => "object:null".to_string(),
            other => format!("object:{other}"),
        }
    }

    pub fn param(&self, key: &str) -> Option<&JsonValue> {
        self.params.as_ref().and_then(|p| p.get(key))
    }
}
