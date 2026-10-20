//! Initial and positioned Anthropic effort controls (vercel/ai#21484, #21286).
use crate::{ModelError, ModelResult};
use adam_protocol::{JsonObject, JsonValue, ModelMessage};
use serde_json::json;

pub(super) struct SystemMessages {
    pub system: Option<Vec<JsonValue>>,
    pub warnings: Vec<String>,
    in_group: bool,
    initial_group: bool,
}

impl SystemMessages {
    pub fn new(system: Option<Vec<JsonValue>>) -> Self {
        Self {
            system,
            warnings: Vec::new(),
            in_group: false,
            initial_group: false,
        }
    }

    pub fn end_group(&mut self) {
        self.in_group = false;
    }

    pub fn convert(
        &mut self,
        messages: &[ModelMessage],
        index: usize,
        text: &str,
        options: Option<&JsonObject>,
    ) -> ModelResult<Option<JsonValue>> {
        if !self.in_group {
            let controls = messages[index..]
                .iter()
                .take_while(|m| matches!(m, ModelMessage::System { .. }))
                .any(|message| {
                    if let ModelMessage::System {
                        provider_options, ..
                    } = message
                    {
                        provider_options
                            .as_ref()
                            .and_then(|v| v.get("anthropic"))
                            .is_some_and(|v| {
                                ["effort", "clearAt", "toolChanges"]
                                    .iter()
                                    .any(|key| v.get(*key).is_some_and(|value| !value.is_null()))
                            })
                    } else {
                        false
                    }
                });
            self.initial_group = index == 0 || self.system.is_none() && !controls;
            self.in_group = true;
            if self.initial_group && self.system.is_none() {
                self.system = Some(Vec::new());
            }
        }
        let options = options.and_then(|options| options.get("anthropic"));
        let effort = options
            .and_then(|v| v.get("effort"))
            .filter(|v| !v.is_null());
        if effort.is_some_and(|value| {
            !value
                .as_str()
                .is_some_and(|effort| ["low", "medium", "high", "xhigh", "max"].contains(&effort))
        }) {
            return Err(ModelError::config(
                "Anthropic message effort must be low, medium, high, xhigh, or max.",
            ));
        }
        let clear = options
            .and_then(|v| v.get("clearAt"))
            .filter(|v| !v.is_null());
        if clear.is_some_and(|value| value != "next_user_message") {
            return Err(ModelError::config(
                "Anthropic message clearAt must be next_user_message.",
            ));
        }
        if options
            .and_then(|v| v.get("toolChanges"))
            .filter(|v| !v.is_null())
            .is_some_and(|v| !v.as_array().is_some_and(|a| a.is_empty()))
        {
            return Err(ModelError::config(
                "Anthropic message toolChanges requires native tool-change support, which is not implemented.",
            ));
        }
        let mut content = Vec::new();
        if !text.is_empty() || effort.is_none() && clear.is_none() {
            let mut block = json!({"type":"text", "text":text});
            if let Some(cache) = options.and_then(|v| v.get("cacheControl")) {
                block["cache_control"] = cache.clone();
            }
            content.push(block);
        }
        if self.initial_group {
            if content.is_empty()
                && clear.is_none()
                && let Some(effort) = effort
            {
                return Ok(Some(
                    json!({"role":"system", "content":[], "output_config":{"effort":effort}}),
                ));
            }
            if clear.is_some() || effort.is_some() {
                self.warnings.push("Initial Anthropic system instructions do not support clearAt or effort; use a separate empty effort-only system message. These options have been ignored.".into());
            }
            self.system.get_or_insert_with(Vec::new).extend(content);
            return Ok(None);
        }
        let mut message = json!({"role":"system", "content":content});
        if let Some(effort) = effort {
            message["output_config"] = json!({"effort":effort});
        }
        if let Some(clear) = clear {
            message["clear_at"] = clear.clone();
        }
        Ok(Some(message))
    }
}
