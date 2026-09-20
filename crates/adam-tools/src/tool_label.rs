//! Presentation labels (`tools/tool-label.ts`).

use adam_protocol::JsonValue;

/// `toolLabel(verb, value)`: `"<verb> <value>"` for string or number values, else the verb.
pub fn tool_label(verb: &str, value: Option<&JsonValue>) -> String {
    let detail = match value {
        Some(JsonValue::String(text)) => text.trim().to_string(),
        Some(JsonValue::Number(number)) => number.to_string(),
        _ => return verb.to_string(),
    };
    if detail.is_empty() {
        verb.to_string()
    } else {
        format!("{verb} {detail}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn labels() {
        assert_eq!(tool_label("Run", Some(&json!(" ls "))), "Run ls");
        assert_eq!(tool_label("Run", Some(&json!(""))), "Run");
        assert_eq!(tool_label("Run", Some(&json!(3))), "Run 3");
        assert_eq!(tool_label("Run", None), "Run");
        assert_eq!(tool_label("Run", Some(&json!({}))), "Run");
    }
}
