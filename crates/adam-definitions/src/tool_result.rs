//! Correlating runtime tool results back to authored definitions: the definition-source registry
//! (`internal/authored-definition/source-identity.ts`) and `toolResultFrom`
//! (`public/tools/result.ts`).
//!
//! Every tool and connection factory stamps a fallback [`DefinitionKey`] (`tool:<description>`,
//! `connection:<serialized [url, description]>`). Runtime resolution registers both a source-derived key
//! (`tool-source:<sourceId>`, `connection-source:<sourceId>`) and the fallback key against the
//! definition's resolved name, so authored code can narrow a [`RuntimeActionResult`] to a
//! definition it holds without object identity. Two definitions that register different names
//! under one fallback key make that key ambiguous: it then never matches, and the first conflict
//! yields a warning for the caller to log.
//!
//! eve stamps the key onto the definition object with a symbol; adam's tool definitions carry it
//! as [`crate::ToolDefinition::definition_key`], and [`stamp_definition_key`] wraps any other
//! definition with an explicit key.

use std::collections::HashMap;
use std::sync::{LazyLock, RwLock};

use adam_protocol::{JsonValue, RuntimeActionResult};

use crate::DefinitionKey;
use crate::connection::ConnectionDefinition;
use crate::tool::ToolDefinition;

/// Separator between a connection name and one of its tools in a model-facing tool name.
pub const CONNECTION_TOOL_SEPARATOR: &str = "__";

/// Which kind of definition a registered key resolves to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DefinitionSourceKind {
    Connection,
    Tool,
}

impl DefinitionSourceKind {
    fn as_str(self) -> &'static str {
        match self {
            DefinitionSourceKind::Connection => "connection",
            DefinitionSourceKind::Tool => "tool",
        }
    }
}

/// One registered definition source (`DefinitionSourceEntry`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DefinitionSourceEntry {
    pub kind: DefinitionSourceKind,
    pub logical_path: Option<String>,
    pub name: String,
}

impl DefinitionSourceEntry {
    pub fn tool(name: impl Into<String>, logical_path: Option<String>) -> Self {
        Self {
            kind: DefinitionSourceKind::Tool,
            logical_path,
            name: name.into(),
        }
    }

    pub fn connection(name: impl Into<String>, logical_path: Option<String>) -> Self {
        Self {
            kind: DefinitionSourceKind::Connection,
            logical_path,
            name: name.into(),
        }
    }

    fn describe(&self) -> String {
        match &self.logical_path {
            None => format!("{} \"{}\"", self.kind.as_str(), self.name),
            Some(path) => format!("{} \"{}\" from \"{path}\"", self.kind.as_str(), self.name),
        }
    }
}

/// What a key resolves to (`RegisteredDefinitionSource`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RegisteredDefinitionSource {
    Entry(DefinitionSourceEntry),
    /// Two definitions with different names share this key; it never matches.
    Ambiguous,
}

/// Process-wide, like eve's `globalThis`-anchored registry.
static DEFINITION_SOURCE_REGISTRY: LazyLock<RwLock<HashMap<String, RegisteredDefinitionSource>>> =
    LazyLock::new(Default::default);

/// Registers `entry` under `key` (`registerDefinitionSource`).
///
/// Returns the warning eve logs with `console.warn` when this registration first makes the key
/// ambiguous; callers log it.
pub fn register_definition_source(key: &str, entry: DefinitionSourceEntry) -> Option<String> {
    let mut registry = DEFINITION_SOURCE_REGISTRY
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let (next, warning) = match registry.get(key) {
        None => (RegisteredDefinitionSource::Entry(entry), None),
        Some(RegisteredDefinitionSource::Entry(existing))
            if existing.kind == entry.kind && existing.name == entry.name =>
        {
            (RegisteredDefinitionSource::Entry(entry), None)
        }
        Some(RegisteredDefinitionSource::Entry(existing)) => {
            let warning = format!(
                "eve could not assign a unique toolResultFrom identity for {}. Conflicting definitions: {} and {}. Multiple authored definitions share that fallback identity, so toolResultFrom will not match through it. Use the original definition object loaded by eve so source-derived identity can be used instead.",
                serde_json::to_string(key).unwrap_or_default(),
                existing.describe(),
                entry.describe(),
            );
            (RegisteredDefinitionSource::Ambiguous, Some(warning))
        }
        Some(RegisteredDefinitionSource::Ambiguous) => {
            (RegisteredDefinitionSource::Ambiguous, None)
        }
    };
    registry.insert(key.to_string(), next);
    warning
}

/// Reads what a definition key resolves to (`readDefinitionSource`).
pub fn read_definition_source(key: &DefinitionKey) -> Option<RegisteredDefinitionSource> {
    DEFINITION_SOURCE_REGISTRY
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&key.0)
        .cloned()
}

/// A definition with an explicitly stamped key (`stampDefinitionKey`).
#[derive(Clone, Debug)]
pub struct Stamped<T> {
    pub definition: T,
    pub key: DefinitionKey,
}

/// Stamps a source-derived key onto a definition (`stampDefinitionKey`).
pub fn stamp_definition_key<T>(definition: T, key: impl Into<String>) -> Stamped<T> {
    Stamped {
        definition,
        key: DefinitionKey(key.into()),
    }
}

/// A matched authored tool result (`MatchedToolResult`).
#[derive(Clone, Debug, PartialEq)]
pub struct MatchedToolResult {
    pub call_id: String,
    pub output: JsonValue,
    pub tool_name: String,
}

/// A matched connection tool result (`MatchedConnectionResult`).
#[derive(Clone, Debug, PartialEq)]
pub struct MatchedConnectionResult {
    pub call_id: String,
    /// The connection's own tool name, without the `<connection>__` prefix.
    pub connection_tool_name: String,
    pub output: JsonValue,
    pub tool_name: String,
}

/// A definition [`tool_result_from`] can narrow a result to.
pub trait ToolResultSource {
    type Matched;
    /// The key stamped on this definition.
    fn definition_key(&self) -> DefinitionKey;
    /// The kind of registry entry this definition matches.
    fn kind(&self) -> DefinitionSourceKind;
    /// Projects a successful tool result for the registered entry name.
    fn project(
        name: &str,
        call_id: &str,
        tool_name: &str,
        output: &JsonValue,
    ) -> Option<Self::Matched>;
}

impl ToolResultSource for ToolDefinition {
    type Matched = MatchedToolResult;
    fn definition_key(&self) -> DefinitionKey {
        self.definition_key.clone()
    }
    fn kind(&self) -> DefinitionSourceKind {
        DefinitionSourceKind::Tool
    }
    fn project(
        name: &str,
        call_id: &str,
        tool_name: &str,
        output: &JsonValue,
    ) -> Option<MatchedToolResult> {
        (tool_name == name).then(|| MatchedToolResult {
            call_id: call_id.to_string(),
            output: output.clone(),
            tool_name: tool_name.to_string(),
        })
    }
}

impl ToolResultSource for ConnectionDefinition {
    type Matched = MatchedConnectionResult;
    fn definition_key(&self) -> DefinitionKey {
        ConnectionDefinition::definition_key(self)
    }
    fn kind(&self) -> DefinitionSourceKind {
        DefinitionSourceKind::Connection
    }
    fn project(
        name: &str,
        call_id: &str,
        tool_name: &str,
        output: &JsonValue,
    ) -> Option<MatchedConnectionResult> {
        let prefix = format!("{name}{CONNECTION_TOOL_SEPARATOR}");
        let connection_tool_name = tool_name.strip_prefix(&prefix)?;
        Some(MatchedConnectionResult {
            call_id: call_id.to_string(),
            connection_tool_name: connection_tool_name.to_string(),
            output: output.clone(),
            tool_name: tool_name.to_string(),
        })
    }
}

impl<T: ToolResultSource> ToolResultSource for Stamped<T> {
    type Matched = T::Matched;
    fn definition_key(&self) -> DefinitionKey {
        self.key.clone()
    }
    fn kind(&self) -> DefinitionSourceKind {
        self.definition.kind()
    }
    fn project(
        name: &str,
        call_id: &str,
        tool_name: &str,
        output: &JsonValue,
    ) -> Option<T::Matched> {
        T::project(name, call_id, tool_name, output)
    }
}

impl<T: ToolResultSource + ?Sized> ToolResultSource for std::sync::Arc<T> {
    type Matched = T::Matched;
    fn definition_key(&self) -> DefinitionKey {
        (**self).definition_key()
    }
    fn kind(&self) -> DefinitionSourceKind {
        (**self).kind()
    }
    fn project(
        name: &str,
        call_id: &str,
        tool_name: &str,
        output: &JsonValue,
    ) -> Option<T::Matched> {
        T::project(name, call_id, tool_name, output)
    }
}

/// Narrows a runtime action result to one authored tool or connection (`toolResultFrom`).
///
/// Returns `None` when the result is not a successful `tool-result`, when the definition's key
/// was never registered by runtime resolution (or is ambiguous), or when the result came from a
/// different tool. The output is the structured value the tool returned.
pub fn tool_result_from<S: ToolResultSource>(
    result: &RuntimeActionResult,
    source: &S,
) -> Option<S::Matched> {
    let RuntimeActionResult::ToolResult(result) = result else {
        return None;
    };
    if result.is_error == Some(true) {
        return None;
    }
    let RegisteredDefinitionSource::Entry(entry) =
        read_definition_source(&source.definition_key())?
    else {
        return None;
    };
    if entry.kind != source.kind() {
        return None;
    }
    S::project(
        &entry.name,
        &result.call_id,
        &result.tool_name,
        &result.output,
    )
}

#[cfg(test)]
#[path = "tool_result_eve_tests.rs"]
mod eve_tests;
