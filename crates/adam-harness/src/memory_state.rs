//! Memory record attribution and canonicalization (`shared/memory-state.ts`).

use std::collections::HashMap;

use adam_context::keys::LockedMemorySlot;
use adam_definitions::memory::{
    MemoryRecallMessage, MemoryScope, MemoryScopeValue, MemoryTurnContext, MemoryVisibility,
};
use adam_protocol::{JsonObject, JsonValue, ModelMessage, UserMessageContent, UserMessageKind};
use base64::Engine;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{HarnessError, HarnessResult};
use crate::types::{SessionStateMap, state_entry, write_state_entry};

pub const MEMORY_NAMESPACE_MAX_BYTES: usize = 1_024;
pub const MEMORY_SCOPE_COMPONENT_MAX_BYTES: usize = 1_024;
pub const MEMORY_SCOPE_TUPLE_MAX_COMPONENTS: usize = 16;
pub const MEMORY_CANONICAL_KEY_INPUT_MAX_BYTES: usize = 4_096;
pub const MEMORY_ITEM_ID_MAX_BYTES: usize = 1_024;
pub const MEMORY_RAW_RECORD_MAX_COUNT: usize = 512;
pub const MEMORY_RAW_RECORD_MAX_BYTES: usize = 262_144;

const MEMORY_MESSAGE_METADATA_KEY: &str = "eve.memory";
const MEMORY_SESSION_STATE_KEY: &str = "eve.memory";
const MEMORY_RECORD_VERSION: u64 = 1;
const MAX_OPERATION_DIGESTS: usize = 1_024;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InternalMemoryLock {
    #[serde(flatten)]
    pub slot: LockedMemorySlot,
    pub namespace_key: String,
    pub scope_key: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MemoryRecordAttribution {
    batch_index: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    item_key: Option<String>,
    namespace_key: String,
    operation_id: String,
    scope_key: String,
    slot: String,
    version: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemorySessionState {
    #[serde(default)]
    pub locks: IndexMap<String, InternalMemoryLock>,
    #[serde(default)]
    pub operation_digests: IndexMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NormalizedMemoryRecallMessage {
    pub content: String,
    pub item_key: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct MemoryRecallBatch {
    pub lock: InternalMemoryLock,
    pub messages: Vec<NormalizedMemoryRecallMessage>,
    pub operation_id: String,
}

pub fn create_memory_lock(
    namespace: &str,
    scope: &MemoryScopeValue,
    slot: &str,
    turn: MemoryTurnContext,
    visibility: MemoryVisibility,
) -> HarnessResult<InternalMemoryLock> {
    validate_memory_namespace(namespace)?;
    validate_memory_scope_value(scope)?;
    let namespace_encoding = encode_scalar("namespace", namespace);
    let scope_encoding = encode_scope(scope);
    if namespace_encoding.len() + scope_encoding.len() > MEMORY_CANONICAL_KEY_INPUT_MAX_BYTES {
        return Err(HarnessError::message(format!(
            "Memory slot \"{slot}\" namespace and scope encoding exceeds {MEMORY_CANONICAL_KEY_INPUT_MAX_BYTES} UTF-8 bytes."
        )));
    }
    let namespace_key = digest("memns1_", &namespace_encoding);
    let scope_key = digest("memscope1_", &scope_encoding);
    let mut composite = b"eve-memory-composite-v1\0".to_vec();
    composite.extend(length_prefix(namespace_key.as_bytes()));
    composite.extend(length_prefix(scope_key.as_bytes()));
    Ok(InternalMemoryLock {
        slot: LockedMemorySlot {
            scope: MemoryScope {
                key: digest("memscope1_", &composite),
                namespace: namespace.to_string(),
                value: scope.clone(),
            },
            slot: slot.to_string(),
            turn,
            visibility,
        },
        namespace_key,
        scope_key,
    })
}

pub fn validate_memory_recall_result(
    result: Option<&[MemoryRecallMessage]>,
    slot: &str,
) -> HarnessResult<Vec<NormalizedMemoryRecallMessage>> {
    let Some(messages) = result else {
        return Ok(Vec::new());
    };
    let mut ids = std::collections::HashSet::new();
    messages
        .iter()
        .enumerate()
        .map(|(index, message)| {
            if message.content.trim().is_empty() {
                return Err(HarnessError::message(format!(
                    "Memory slot \"{slot}\" recall message {index} content must be non-blank."
                )));
            }
            let Some(id) = &message.id else {
                return Ok(NormalizedMemoryRecallMessage {
                    content: message.content.clone(),
                    item_key: None,
                });
            };
            if id.is_empty() {
                return Err(HarnessError::message(format!(
                    "Memory slot \"{slot}\" recall message {index} id must be non-empty."
                )));
            }
            if id.len() > MEMORY_ITEM_ID_MAX_BYTES {
                return Err(HarnessError::message(format!(
                    "Memory slot \"{slot}\" recall message {index} id exceeds {MEMORY_ITEM_ID_MAX_BYTES} UTF-8 bytes."
                )));
            }
            if !ids.insert(id.clone()) {
                return Err(HarnessError::message(format!(
                    "Memory slot \"{slot}\" recall() returned duplicate id \"{id}\"."
                )));
            }
            Ok(NormalizedMemoryRecallMessage {
                content: message.content.clone(),
                item_key: Some(digest("memitem1_", &encode_scalar("item", id))),
            })
        })
        .collect()
}

pub struct AppliedMemoryRecall {
    pub history: Vec<ModelMessage>,
    pub state: SessionStateMap,
}

pub fn apply_memory_recall_batches(
    batches: &[MemoryRecallBatch],
    history: &[ModelMessage],
    state: Option<&SessionStateMap>,
) -> HarnessResult<AppliedMemoryRecall> {
    let prior = read_memory_session_state(state);
    let mut operation_digests = prior.operation_digests.clone();
    let mut latest = latest_keyed_records(history)?;
    let mut appended = Vec::new();
    for batch in batches {
        let digest_value = recall_batch_digest(&batch.messages);
        if let Some(prior_digest) = operation_digests.get(&batch.operation_id) {
            if *prior_digest != digest_value {
                return Err(HarnessError::message(format!(
                    "Memory recall operation \"{}\" replayed with a different result.",
                    batch.operation_id
                )));
            }
            continue;
        }
        operation_digests.insert(batch.operation_id.clone(), digest_value);
        for (batch_index, message) in batch.messages.iter().enumerate() {
            let attribution = MemoryRecordAttribution {
                batch_index,
                item_key: message.item_key.clone(),
                namespace_key: batch.lock.namespace_key.clone(),
                operation_id: batch.operation_id.clone(),
                scope_key: batch.lock.scope_key.clone(),
                slot: batch.lock.slot.slot.clone(),
                version: MEMORY_RECORD_VERSION,
            };
            if message.item_key.is_some() {
                let identity = memory_item_identity(&attribution);
                if latest
                    .get(&identity)
                    .is_some_and(|previous| previous.1 == message.content)
                {
                    continue;
                }
                latest.insert(identity, (attribution.clone(), message.content.clone()));
            }
            appended.push(attribute_memory_record(&message.content, &attribution));
        }
    }
    let trimmed: IndexMap<String, String> = if operation_digests.len() > MAX_OPERATION_DIGESTS {
        let skip = operation_digests.len() - MAX_OPERATION_DIGESTS;
        operation_digests.into_iter().skip(skip).collect()
    } else {
        operation_digests
    };
    let mut history = history.to_vec();
    history.extend(appended);
    Ok(AppliedMemoryRecall {
        history,
        state: write_memory_session_state(
            state,
            &MemorySessionState {
                locks: batches
                    .iter()
                    .map(|batch| (batch.lock.slot.slot.clone(), batch.lock.clone()))
                    .collect(),
                operation_digests: trimmed,
            },
        ),
    })
}

pub fn project_memory_history(
    locks: &IndexMap<String, InternalMemoryLock>,
    messages: &[ModelMessage],
) -> HarnessResult<Vec<ModelMessage>> {
    let live_keyed = latest_keyed_record_indexes(messages)?;
    let mut projected = Vec::new();
    for (index, message) in messages.iter().enumerate() {
        let Some(attribution) = read_memory_record_attribution(message)? else {
            projected.push(message.clone());
            continue;
        };
        let Some(lock) = locks.get(&attribution.slot) else {
            continue;
        };
        if lock.namespace_key != attribution.namespace_key
            || (lock.slot.visibility == MemoryVisibility::Scope
                && lock.scope_key != attribution.scope_key)
        {
            continue;
        }
        if attribution.item_key.is_some()
            && live_keyed.get(&memory_item_identity(&attribution)) != Some(&index)
        {
            continue;
        }
        projected.push(strip_memory_record_attribution(message));
    }
    Ok(projected)
}

pub fn project_memory_history_from_session_state(
    messages: &[ModelMessage],
    state: Option<&SessionStateMap>,
) -> HarnessResult<Vec<ModelMessage>> {
    project_memory_history(&read_memory_session_state(state).locks, messages)
}

pub struct CanonicalMemoryRecords {
    pub memory: Vec<ModelMessage>,
    pub ordinary: Vec<ModelMessage>,
}

pub fn canonicalize_memory_records(
    messages: &[ModelMessage],
) -> HarnessResult<CanonicalMemoryRecords> {
    let live_keyed = latest_keyed_record_indexes(messages)?;
    let mut memory = Vec::new();
    let mut ordinary = Vec::new();
    for (index, message) in messages.iter().enumerate() {
        match read_memory_record_attribution(message)? {
            None => ordinary.push(message.clone()),
            Some(attribution) => {
                if attribution.item_key.is_none()
                    || live_keyed.get(&memory_item_identity(&attribution)) == Some(&index)
                {
                    memory.push(message.clone());
                }
            }
        }
    }
    Ok(CanonicalMemoryRecords { memory, ordinary })
}

pub fn should_canonicalize_memory(messages: &[ModelMessage]) -> HarnessResult<bool> {
    let mut count = 0;
    let mut bytes = 0;
    for message in messages {
        if read_memory_record_attribution(message)?.is_none() {
            continue;
        }
        count += 1;
        bytes += serde_json::to_vec(message).map(|v| v.len()).unwrap_or(0);
    }
    Ok(count > MEMORY_RAW_RECORD_MAX_COUNT || bytes > MEMORY_RAW_RECORD_MAX_BYTES)
}

pub fn clear_memory_session_state(state: Option<&SessionStateMap>) -> SessionStateMap {
    let mut next = state.cloned().unwrap_or_default();
    next.remove(MEMORY_SESSION_STATE_KEY);
    next
}

pub fn read_memory_locks(state: Option<&SessionStateMap>) -> IndexMap<String, InternalMemoryLock> {
    read_memory_session_state(state).locks
}

fn validate_memory_namespace(namespace: &str) -> HarnessResult<()> {
    if namespace.trim().is_empty() {
        return Err(HarnessError::message("Memory namespace must be non-empty."));
    }
    if namespace.len() > MEMORY_NAMESPACE_MAX_BYTES {
        return Err(HarnessError::message(format!(
            "Memory namespace exceeds {MEMORY_NAMESPACE_MAX_BYTES} UTF-8 bytes."
        )));
    }
    Ok(())
}

fn validate_memory_scope_value(scope: &MemoryScopeValue) -> HarnessResult<()> {
    let components: Vec<&String> = match scope {
        MemoryScopeValue::One(value) => vec![value],
        MemoryScopeValue::Many(values) => {
            if values.len() > MEMORY_SCOPE_TUPLE_MAX_COMPONENTS {
                return Err(HarnessError::message(format!(
                    "Memory scope tuple exceeds {MEMORY_SCOPE_TUPLE_MAX_COMPONENTS} components."
                )));
            }
            values.iter().collect()
        }
    };
    if components.is_empty() {
        return Err(HarnessError::message(
            "Memory scope tuple must not be empty.",
        ));
    }
    for (index, component) in components.iter().enumerate() {
        if component.trim().is_empty() {
            return Err(HarnessError::message(format!(
                "Memory scope component {index} must be a non-empty string."
            )));
        }
        if component.len() > MEMORY_SCOPE_COMPONENT_MAX_BYTES {
            return Err(HarnessError::message(format!(
                "Memory scope component {index} exceeds {MEMORY_SCOPE_COMPONENT_MAX_BYTES} UTF-8 bytes."
            )));
        }
    }
    Ok(())
}

fn encode_scope(scope: &MemoryScopeValue) -> Vec<u8> {
    match scope {
        MemoryScopeValue::One(value) => encode_scalar("scope-scalar", value),
        MemoryScopeValue::Many(values) => {
            let mut out = b"scope-tuple-v1\0".to_vec();
            out.extend((values.len() as u32).to_be_bytes());
            for component in values {
                out.extend(length_prefix(component.as_bytes()));
            }
            out
        }
    }
}

fn encode_scalar(kind: &str, value: &str) -> Vec<u8> {
    let mut out = format!("{kind}-v1\0").into_bytes();
    out.extend(length_prefix(value.as_bytes()));
    out
}

fn length_prefix(value: &[u8]) -> Vec<u8> {
    let mut out = (value.len() as u32).to_be_bytes().to_vec();
    out.extend_from_slice(value);
    out
}

fn digest(prefix: &str, value: &[u8]) -> String {
    format!(
        "{prefix}{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(Sha256::digest(value))
    )
}

fn recall_batch_digest(messages: &[NormalizedMemoryRecallMessage]) -> String {
    let serialized: Vec<JsonValue> = messages
        .iter()
        .map(|message| {
            let mut object = JsonObject::new();
            object.insert("content".into(), JsonValue::String(message.content.clone()));
            if let Some(item_key) = &message.item_key {
                object.insert("itemKey".into(), JsonValue::String(item_key.clone()));
            }
            JsonValue::Object(object)
        })
        .collect();
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(Sha256::digest(
        serde_json::to_string(&serialized)
            .expect("serializes")
            .as_bytes(),
    ))
}

fn attribute_memory_record(content: &str, attribution: &MemoryRecordAttribution) -> ModelMessage {
    let mut metadata = JsonObject::new();
    metadata.insert(
        MEMORY_MESSAGE_METADATA_KEY.into(),
        serde_json::to_value(attribution).expect("serializes"),
    );
    ModelMessage::user_with_kind(
        UserMessageKind::MemoryLoad,
        UserMessageContent::Text(content.to_string()),
        Some(metadata),
    )
}

fn read_memory_record_attribution(
    message: &ModelMessage,
) -> HarnessResult<Option<MemoryRecordAttribution>> {
    let ModelMessage::User {
        metadata: Some(metadata),
        ..
    } = message
    else {
        return Ok(None);
    };
    let Some(value) = metadata.get(MEMORY_MESSAGE_METADATA_KEY) else {
        return Ok(None);
    };
    if !value.is_object() {
        return Ok(None);
    }
    let attribution: MemoryRecordAttribution =
        serde_json::from_value(value.clone()).map_err(|_| {
            HarnessError::message("Durable history contains invalid eve memory attribution.")
        })?;
    if attribution.version != MEMORY_RECORD_VERSION {
        return Err(HarnessError::message(
            "Durable history contains invalid eve memory attribution.",
        ));
    }
    Ok(Some(attribution))
}

fn strip_memory_record_attribution(message: &ModelMessage) -> ModelMessage {
    let ModelMessage::User {
        content,
        kind,
        metadata: Some(metadata),
        provider_options,
    } = message
    else {
        return message.clone();
    };
    let mut remaining = metadata.clone();
    remaining.remove(MEMORY_MESSAGE_METADATA_KEY);
    ModelMessage::User {
        content: content.clone(),
        kind: *kind,
        metadata: (!remaining.is_empty()).then_some(remaining),
        provider_options: provider_options.clone(),
    }
}

fn latest_keyed_record_indexes(messages: &[ModelMessage]) -> HarnessResult<HashMap<String, usize>> {
    let mut indexes = HashMap::new();
    for (index, message) in messages.iter().enumerate() {
        if let Some(attribution) = read_memory_record_attribution(message)?
            && attribution.item_key.is_some()
        {
            indexes.insert(memory_item_identity(&attribution), index);
        }
    }
    Ok(indexes)
}

fn latest_keyed_records(
    messages: &[ModelMessage],
) -> HarnessResult<HashMap<String, (MemoryRecordAttribution, String)>> {
    let mut latest = HashMap::new();
    for message in messages {
        let Some(attribution) = read_memory_record_attribution(message)? else {
            continue;
        };
        if attribution.item_key.is_none() {
            continue;
        }
        let content = match message {
            ModelMessage::User {
                content: UserMessageContent::Text(text),
                ..
            } => text.clone(),
            _ => String::new(),
        };
        latest.insert(memory_item_identity(&attribution), (attribution, content));
    }
    Ok(latest)
}

fn memory_item_identity(attribution: &MemoryRecordAttribution) -> String {
    serde_json::to_string(&[
        Some(attribution.slot.clone()),
        Some(attribution.namespace_key.clone()),
        Some(attribution.scope_key.clone()),
        attribution.item_key.clone(),
    ])
    .expect("serializes")
}

fn read_memory_session_state(state: Option<&SessionStateMap>) -> MemorySessionState {
    let Some(JsonValue::Object(value)) = state_entry(state, MEMORY_SESSION_STATE_KEY) else {
        return MemorySessionState::default();
    };
    MemorySessionState {
        locks: value
            .get("locks")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default(),
        operation_digests: value
            .get("operationDigests")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default(),
    }
}

fn write_memory_session_state(
    state: Option<&SessionStateMap>,
    memory: &MemorySessionState,
) -> SessionStateMap {
    write_state_entry(
        state,
        MEMORY_SESSION_STATE_KEY,
        serde_json::to_value(memory).expect("serializes"),
    )
}
