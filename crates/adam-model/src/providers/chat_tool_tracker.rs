//! Native correlation of unreliable OpenAI-compatible labels (#18445/#21574/#22149).
use super::convert::parse_tool_input;
use crate::{ModelError, ModelResult, ModelStreamPart};
use adam_protocol::{JsonObject, JsonValue};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
pub(super) struct ChatToolTracker {
    calls: Vec<Call>,
    by_id: BTreeMap<String, BTreeSet<usize>>,
    by_index: BTreeMap<u64, BTreeSet<usize>>,
    used_ids: BTreeSet<String>,
    suffixes: BTreeMap<String, usize>,
    pending: BTreeMap<u64, JsonValue>,
    forwarded: BTreeSet<u64>,
    ended: bool,
    provider: String,
}
struct Call {
    id: String,
    index: Option<u64>,
    name: String,
    arguments: String,
    structure: ArgumentState,
    extra: Option<JsonValue>,
}
#[derive(Debug, PartialEq)]
enum Resolution {
    New,
    Existing(usize),
    Ambiguous,
}
impl ChatToolTracker {
    pub(super) fn new(provider: &str) -> Self {
        Self {
            provider: provider.into(),
            ..Default::default()
        }
    }
    fn error(&self, message: &str) -> ModelError {
        ModelError::Parse {
            provider: self.provider.clone(),
            message: message.into(),
        }
    }
    pub(super) fn process(&mut self, delta: &JsonValue) -> ModelResult<Vec<ModelStreamPart>> {
        if self.ended {
            return Ok(Vec::new());
        }
        let Some(index) = delta["index"]
            .as_u64()
            .filter(|index| self.provider != "openai.chat" && !self.forwarded.contains(index))
        else {
            return self.process_ready(delta);
        };
        // Compatible APIs may send ID/arguments/signature before the first function name.
        let pending = self
            .pending
            .entry(index)
            .or_insert_with(|| json!({"index":index,"id":null,"function":{"arguments":""}}));
        if pending["id"].is_null() {
            pending["id"] = delta["id"].clone();
        }
        if pending["extra_content"].is_null()
            && let Some(extra) = delta.get("extra_content")
        {
            pending["extra_content"] = extra.clone();
        }
        if let Some(arguments) = delta["function"]["arguments"].as_str() {
            let accumulated = pending["function"]["arguments"]
                .as_str()
                .unwrap()
                .to_owned()
                + arguments;
            pending["function"]["arguments"] = json!(accumulated);
        }
        if let Some(name) = delta["function"]["name"].as_str() {
            pending["function"]["name"] = json!(name);
            let ready = self.pending.remove(&index).unwrap();
            self.forwarded.insert(index);
            self.process_ready(&ready)
        } else {
            Ok(Vec::new())
        }
    }
    fn resolve_matching(&self, candidates: &[usize], start: bool) -> Resolution {
        if candidates.is_empty() {
            return Resolution::New;
        }
        if !start && candidates.len() == 1 {
            return Resolution::Existing(candidates[0]);
        }
        let incomplete: Vec<_> = candidates
            .iter()
            .copied()
            .filter(|&i| !self.calls[i].structure.complete())
            .collect();
        match incomplete.as_slice() {
            [only] => Resolution::Existing(*only),
            [] if start => Resolution::New,
            _ => Resolution::Ambiguous,
        }
    }
    fn resolve(
        &self,
        id: Option<&str>,
        index: Option<u64>,
        name: Option<&str>,
        start: bool,
        empty: bool,
    ) -> Resolution {
        let indexed = index.and_then(|index| self.by_index.get(&index));
        let matching: Vec<_> = indexed
            .into_iter()
            .flatten()
            .copied()
            .filter(|&i| name.is_none_or(|name| name == self.calls[i].name))
            .collect();
        if let Some(id) = id {
            if let Some(with_id) = self.by_id.get(id) {
                if index.is_some() {
                    let both: Vec<_> = matching
                        .iter()
                        .copied()
                        .filter(|i| with_id.contains(i))
                        .collect();
                    let resolved = self.resolve_matching(&both, start);
                    if resolved != Resolution::New {
                        return resolved;
                    }
                    if name.is_some() {
                        return Resolution::New;
                    }
                    if indexed.is_some() {
                        return Resolution::Ambiguous;
                    }
                    return self
                        .resolve_matching(&with_id.iter().copied().collect::<Vec<_>>(), false);
                }
                let matching_id: Vec<_> = with_id
                    .iter()
                    .copied()
                    .filter(|&i| name.is_none_or(|name| name == self.calls[i].name))
                    .collect();
                return self.resolve_matching(&matching_id, start);
            }
            if !matching.is_empty() {
                return if start {
                    Resolution::New
                } else {
                    self.resolve_matching(&matching, name.is_some() && empty)
                };
            }
            return Resolution::New;
        }
        if indexed.is_some() {
            return self.resolve_matching(&matching, start);
        }
        if name.is_some() {
            return Resolution::New;
        }
        self.resolve_matching(&(0..self.calls.len()).collect::<Vec<_>>(), false)
    }
    fn unique_id(&mut self, wire: Option<&str>, generate: impl FnOnce() -> String) -> String {
        if let Some(id) = wire
            && self.used_ids.insert(id.to_owned())
        {
            return id.to_owned();
        }
        let generated = generate();
        let base = nonblank(&generated).unwrap_or("tool-call");
        if self.used_ids.insert(base.into()) {
            return base.into();
        }
        let next = self.suffixes.entry(base.into()).or_insert(1);
        // At most used_ids.len()+1 candidates guarantees a free ID, without retrying randomness.
        for suffix in *next..=*next + self.used_ids.len() {
            let id = format!("{base}-{suffix}");
            if self.used_ids.insert(id.clone()) {
                *next = suffix + 1;
                return id;
            }
        }
        unreachable!("bounded unique tool-call ID search exhausted")
    }
    fn process_ready(&mut self, delta: &JsonValue) -> ModelResult<Vec<ModelStreamPart>> {
        let wire_name = delta["function"]["name"].as_str();
        let name = wire_name.and_then(nonblank);
        let id = delta["id"].as_str().and_then(nonblank);
        let index = delta["index"].as_u64();
        let arguments = delta["function"]["arguments"].as_str();
        let start = name.is_some()
            && arguments.is_some_and(|args| args.trim_start().starts_with(['{', '[']));
        let resolution = self.resolve(
            id,
            index,
            name,
            start,
            arguments.is_none_or(|args| args.trim().is_empty()),
        );
        let mut parts = Vec::new();
        let call_index = match resolution {
            Resolution::Ambiguous => return Ok(parts),
            Resolution::New => {
                if wire_name.is_some_and(|name| name.trim().is_empty()) {
                    return Ok(parts);
                }
                if self.provider == "openai.chat"
                    && delta
                        .get("type")
                        .is_some_and(|kind| !kind.is_null() && kind != "function")
                {
                    return Err(self.error("Expected function tool-call type."));
                }
                let name =
                    name.ok_or_else(|| self.error("Expected function.name to be a string."))?;
                let id = self.unique_id(id, || {
                    format!("call_{}", adam_protocol::ulid::create_ulid())
                });
                parts.push(ModelStreamPart::ToolInputStart {
                    id: id.clone(),
                    tool_name: name.into(),
                    provider_executed: false,
                });
                let arguments = arguments.unwrap_or("");
                if !arguments.is_empty() {
                    parts.push(ModelStreamPart::ToolInputDelta {
                        id: id.clone(),
                        delta: arguments.into(),
                    });
                }
                let mut structure = ArgumentState::default();
                structure.append(arguments);
                let i = self.calls.len();
                self.calls.push(Call {
                    id,
                    index,
                    name: name.into(),
                    arguments: arguments.into(),
                    structure,
                    extra: delta.get("extra_content").cloned(),
                });
                i
            }
            Resolution::Existing(i) => {
                let call = &mut self.calls[i];
                if let Some(extra) = delta.get("extra_content") {
                    call.extra = Some(extra.clone());
                }
                if let Some(arguments) = arguments {
                    call.structure.append(arguments);
                    call.arguments.push_str(arguments);
                    parts.push(ModelStreamPart::ToolInputDelta {
                        id: call.id.clone(),
                        delta: arguments.into(),
                    });
                }
                i
            }
        };
        if let Some(id) = id {
            self.by_id.entry(id.into()).or_default().insert(call_index);
        }
        if let Some(index) = index {
            self.by_index.entry(index).or_default().insert(call_index);
        }
        Ok(parts)
    }
    pub(super) fn finish(&mut self) -> ModelResult<Vec<ModelStreamPart>> {
        if self.ended {
            return Ok(Vec::new());
        }
        let mut parts = Vec::new();
        for (_, pending) in std::mem::take(&mut self.pending) {
            parts.extend(self.process_ready(&pending)?);
        }
        self.ended = true;
        if self.calls.iter().all(|call| call.index.is_some()) {
            self.calls.sort_by_key(|call| call.index);
        }
        for call in std::mem::take(&mut self.calls) {
            parts.push(ModelStreamPart::ToolInputEnd {
                id: call.id.clone(),
            });
            let (input, invalid) = parse_tool_input(&call.arguments);
            parts.push(ModelStreamPart::ToolCall {
                tool_call_id: call.id,
                tool_name: call.name,
                input,
                raw_input: call.arguments,
                provider_executed: false,
                invalid,
                provider_metadata: call.extra.map(|extra| {
                    JsonObject::from_iter([("openaiChat".into(), json!({"extraContent":extra}))])
                }),
            });
        }
        Ok(parts)
    }
}
fn nonblank(value: &str) -> Option<&str> {
    (!value.trim().is_empty()).then_some(value)
}

#[derive(Default)]
struct ArgumentState {
    structure: Structure,
}
#[derive(Default)]
enum Structure {
    #[default]
    Undetermined,
    Other,
    Structured {
        stack: Vec<char>,
        in_string: bool,
        escaped: bool,
        complete: bool,
    },
}
impl ArgumentState {
    fn complete(&self) -> bool {
        matches!(self.structure, Structure::Structured { complete: true, .. })
    }
    fn append(&mut self, delta: &str) {
        for c in delta.chars() {
            match &mut self.structure {
                Structure::Undetermined if c.is_whitespace() => {}
                Structure::Undetermined => {
                    self.structure = if c == '{' || c == '[' {
                        Structure::Structured {
                            stack: vec![c],
                            in_string: false,
                            escaped: false,
                            complete: false,
                        }
                    } else {
                        Structure::Other
                    }
                }
                Structure::Other | Structure::Structured { complete: true, .. } => {}
                Structure::Structured {
                    stack,
                    in_string,
                    escaped,
                    complete,
                } => {
                    if *in_string {
                        if *escaped {
                            *escaped = false;
                        } else if c == '\\' {
                            *escaped = true;
                        } else if c == '"' {
                            *in_string = false;
                        }
                    } else if c == '"' {
                        *in_string = true;
                    } else if c == '{' || c == '[' {
                        stack.push(c);
                    } else if c == '}' || c == ']' {
                        if stack.last() != Some(&if c == '}' { '{' } else { '[' }) {
                            self.structure = Structure::Other;
                        } else {
                            stack.pop();
                            *complete = stack.is_empty();
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn generated_ids_remain_usable_unique_and_bounded_under_collisions() {
        let mut tracker = ChatToolTracker::new("compatible");
        assert_eq!(
            tracker.unique_id(Some("generated"), || "unused".into()),
            "generated"
        );
        for suffix in 1..512 {
            assert_eq!(
                tracker.unique_id(None, || "generated".into()),
                format!("generated-{suffix}")
            );
        }
        assert_eq!(tracker.unique_id(None, || "   ".into()), "tool-call");
        assert_eq!(tracker.unique_id(None, String::new), "tool-call-1");
        assert_eq!(tracker.unique_id(Some(" spaced "), String::new), " spaced ");
    }
    #[test]
    fn structural_completeness_tracks_nesting_strings_escapes_and_nonrecoverable_mismatch() {
        for (prefix, suffix, complete) in [
            ("  ", "[{}]", true),
            ("{\"value\":", "[1,{\"x\":2}]}", true),
            ("{\"value\":\"braces } ] [ {", "\"}", true),
            ("{\"value\":\"escaped \\\"", " still in string\"}", true),
            ("{\"value\":]", "}", false),
            ("1", "2", false),
            ("{\"value\":", "", false),
        ] {
            let mut state = ArgumentState::default();
            state.append(prefix);
            assert!(!state.complete());
            state.append(suffix);
            assert_eq!(state.complete(), complete);
        }
    }
    #[test]
    fn complete_arguments_finalize_only_once_at_stream_end() {
        let mut tracker = ChatToolTracker::new("openai.chat");
        let parts = tracker
            .process(&json!({"index":0,"id":"id","function":{"name":"lookup","arguments":"{}"}}))
            .unwrap();
        assert!(parts.iter().all(|part| !matches!(
            part,
            ModelStreamPart::ToolCall { .. } | ModelStreamPart::ToolInputEnd { .. }
        )));
        let parts = tracker.finish().unwrap();
        assert_eq!(parts.len(), 2);
        assert!(tracker.finish().unwrap().is_empty());
        assert!(
            tracker
                .process(&json!({"index":0,"function":{"arguments":"extra"}}))
                .unwrap()
                .is_empty()
        );
    }
    #[test]
    fn direct_chat_validates_new_call_types_while_compatible_routes_allow_extensions() {
        let custom = json!({"index":0,"id":"id","type":"custom","function":{"name":"lookup","arguments":"{}"}});
        assert!(
            ChatToolTracker::new("openai.chat")
                .process(&custom)
                .is_err()
        );
        assert!(ChatToolTracker::new("compatible").process(&custom).is_ok());
        assert!(
            ChatToolTracker::new("openai.chat")
                .process(&json!({"index":0,"function":{"arguments":"{}"}}))
                .is_err()
        );
    }
    #[test]
    fn buffered_id_aliases_preserve_arguments_progress_and_opaque_metadata() {
        let mut tracker = ChatToolTracker::new("compatible");
        tracker.process(&json!({"index":0,"id":"same","extra_content":{"google":{"thought_signature":"opaque"}},"function":{"name":"lookup","arguments":"{\"value\":1"}})).unwrap();
        assert!(
            tracker
                .process(&json!({"index":1,"id":"same","function":{"arguments":"}"}}))
                .unwrap()
                .is_empty()
        );
        let parts = tracker.finish().unwrap();
        assert!(matches!(&parts[0],ModelStreamPart::ToolInputDelta {delta,..} if delta=="}"));
        let ModelStreamPart::ToolCall {
            input,
            provider_metadata,
            ..
        } = &parts[2]
        else {
            panic!("complete call missing")
        };
        assert_eq!(input, &json!({"value":1}));
        assert_eq!(
            provider_metadata.as_ref().unwrap()["openaiChat"]["extraContent"],
            json!({"google":{"thought_signature":"opaque"}})
        );
    }
}
