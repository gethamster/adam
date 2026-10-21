//! Bounded human-readable connection tool signatures from Eve #4023.
use adam_definitions::connection::ConnectionToolMetadata;
use adam_protocol::JsonValue;
use std::{collections::HashSet, io::Write};
const MAX_LENGTH: usize = 4000;
const MAX_NODES: usize = 1000;
const MAX_DEPTH: usize = 6;

pub fn render_tool_signature(tool: &ConnectionToolMetadata) -> String {
    let input = render_root(&JsonValue::Object(tool.input_schema.clone()));
    let output = tool
        .output_schema
        .as_ref()
        .map(|schema| render_root(&JsonValue::Object(schema.clone())))
        .unwrap_or_else(|| "unknown".into());
    bounded(
        &format!(
            "{}(input: {input}): Promise<{output}>",
            bounded(&tool.name, MAX_LENGTH)
        ),
        MAX_LENGTH,
    )
}

fn bounded(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.into();
    }
    let mut end = max.saturating_sub(3);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &text[..end])
}
fn joined(values: impl IntoIterator<Item = String>, separator: &str) -> String {
    let mut text = String::new();
    for value in values {
        if !text.is_empty() {
            text.push_str(separator);
        }
        text.push_str(&value);
        if text.len() > MAX_LENGTH {
            return bounded(&text, MAX_LENGTH);
        }
    }
    text
}
struct LimitedJson(Vec<u8>);
impl Write for LimitedJson {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > MAX_LENGTH.saturating_sub(self.0.len()) {
            return Err(std::io::Error::other("signature literal limit"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
fn literal(value: &JsonValue) -> String {
    let mut writer = LimitedJson(Vec::new());
    if serde_json::to_writer(&mut writer, value).is_err() {
        return "unknown".into();
    }
    String::from_utf8(writer.0).expect("JSON is UTF-8")
}
fn union(values: impl IntoIterator<Item = String>) -> String {
    let mut seen = HashSet::new();
    let text = joined(
        values
            .into_iter()
            .filter(|value| seen.insert(value.clone())),
        " | ",
    );
    if text.is_empty() {
        "never".into()
    } else {
        text
    }
}
fn wrap(text: String) -> String {
    if text.contains(" | ") || text.contains(" & ") {
        format!("({text})")
    } else {
        text
    }
}
fn render_root(schema: &JsonValue) -> String {
    let mut remaining = MAX_NODES;
    render_type(schema, schema, 0, &HashSet::new(), &mut remaining)
}
fn render_type<'a>(
    schema: &'a JsonValue,
    root: &'a JsonValue,
    depth: usize,
    refs: &HashSet<&'a str>,
    nodes: &mut usize,
) -> String {
    if !schema.is_object() || depth > MAX_DEPTH || *nodes == 0 {
        return "unknown".into();
    }
    *nodes -= 1;
    if let Some(reference) = schema["$ref"].as_str() {
        if !reference.starts_with('#') || refs.contains(reference) {
            return "unknown".into();
        }
        let Some(target) = root.pointer(&reference[1..]) else {
            return "unknown".into();
        };
        let refs = refs.iter().copied().chain([reference]).collect();
        return render_type(target, root, depth, &refs, nodes);
    }
    if let Some(value) = schema.get("const") {
        return literal(value);
    }
    if let Some(values) = schema["enum"].as_array() {
        return union(values.iter().take(MAX_NODES).map(literal));
    }
    for key in ["anyOf", "oneOf"] {
        if let Some(variants) = schema[key].as_array() {
            return union(
                variants
                    .iter()
                    .take(MAX_NODES)
                    .map(|variant| render_type(variant, root, depth + 1, refs, nodes)),
            );
        }
    }
    if let Some(variants) = schema["allOf"].as_array() {
        return joined(
            variants
                .iter()
                .take(MAX_NODES)
                .map(|variant| wrap(render_type(variant, root, depth + 1, refs, nodes))),
            " & ",
        );
    }
    let types: Vec<_> = schema["type"]
        .as_array()
        .map(|types| {
            types
                .iter()
                .filter_map(JsonValue::as_str)
                .take(MAX_NODES)
                .collect()
        })
        .unwrap_or_else(|| schema["type"].as_str().into_iter().collect());
    if !types.is_empty() {
        return union(
            types
                .into_iter()
                .map(|kind| primitive(kind, schema, root, depth, refs, nodes)),
        );
    }
    if schema["properties"].is_object() || schema.get("additionalProperties").is_some() {
        return object(schema, root, depth, refs, nodes);
    }
    if schema.get("items").is_some() {
        return primitive("array", schema, root, depth, refs, nodes);
    }
    "unknown".into()
}
fn primitive<'a>(
    kind: &str,
    schema: &'a JsonValue,
    root: &'a JsonValue,
    depth: usize,
    refs: &HashSet<&'a str>,
    nodes: &mut usize,
) -> String {
    match kind {
        "string" | "boolean" | "null" => kind.into(),
        "integer" | "number" => "number".into(),
        "array" => format!(
            "{}[]",
            wrap(render_type(&schema["items"], root, depth + 1, refs, nodes))
        ),
        "object" => object(schema, root, depth, refs, nodes),
        _ => "unknown".into(),
    }
}
fn object<'a>(
    schema: &'a JsonValue,
    root: &'a JsonValue,
    depth: usize,
    refs: &HashSet<&'a str>,
    nodes: &mut usize,
) -> String {
    let required: HashSet<_> = schema["required"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(JsonValue::as_str)
        .collect();
    let mut fields = Vec::new();
    let mut length = 0;
    for (key, value) in schema["properties"].as_object().into_iter().flatten() {
        if *nodes == 0 || length >= MAX_LENGTH {
            break;
        }
        let field = format!(
            "{}{}: {}{}",
            identifier(key),
            if required.contains(key.as_str()) {
                ""
            } else {
                "?"
            },
            render_type(value, root, depth + 1, refs, nodes),
            comment(value)
        );
        length += field.len();
        fields.push(field);
    }
    if schema["additionalProperties"].is_object() && length < MAX_LENGTH {
        fields.push(format!(
            "[key: string]: {}",
            render_type(
                &schema["additionalProperties"],
                root,
                depth + 1,
                refs,
                nodes
            )
        ));
    }
    if fields.is_empty() {
        return if schema["additionalProperties"] == false {
            "{}".into()
        } else {
            "Record<string, unknown>".into()
        };
    }
    format!("{{ {} }}", joined(fields, "; "))
}
fn identifier(key: &str) -> String {
    let mut chars = key.chars();
    if chars
        .next()
        .is_some_and(|ch| ch.is_ascii_alphabetic() || matches!(ch, '_' | '$'))
        && chars.all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '$'))
    {
        bounded(key, MAX_LENGTH)
    } else {
        literal(&JsonValue::String(bounded(key, MAX_LENGTH)))
    }
}
fn comment(schema: &JsonValue) -> String {
    let mut parts = Vec::new();
    if let Some(description) = schema["description"].as_str() {
        let description = bounded(description, 120)
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        let description = description.trim_end_matches([' ', '.', ';', ',', ':']);
        if !description.is_empty() {
            parts.push(description.to_owned());
        }
    }
    for key in [
        "format",
        "pattern",
        "minimum",
        "maximum",
        "exclusiveMinimum",
        "exclusiveMaximum",
        "minLength",
        "maxLength",
        "minItems",
        "maxItems",
        "default",
    ] {
        if let Some(value) = schema.get(key) {
            parts.push(format!("{key}: {}", literal(value)));
        }
    }
    if parts.is_empty() {
        String::new()
    } else {
        format!(" /* {} */", joined(parts, "; ").replace("*/", "* /"))
    }
}
#[cfg(test)]
#[path = "connection_signature_tests.rs"]
mod tests;
