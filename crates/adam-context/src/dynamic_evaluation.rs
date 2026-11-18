//! Private durable memento of one successful definition evaluation, never a public input capability.

use crate::dynamic_memo::MemoValues;
use adam_definitions::DefinitionKey;
use adam_definitions::dynamic::DynamicFrame;
use adam_definitions::source_ref::ModuleSourceRef;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DynamicEvaluationCapture {
    owner_node_id: String,
    source: ModuleSourceRef,
    scope: String,
    definition_key: DefinitionKey,
    frame: DynamicFrame,
    memos: MemoValues,
}
impl DynamicEvaluationCapture {
    pub fn new(
        owner_node_id: String,
        source: ModuleSourceRef,
        scope: String,
        definition_key: DefinitionKey,
        frame: DynamicFrame,
        memos: MemoValues,
    ) -> Self {
        Self {
            owner_node_id,
            source,
            scope,
            definition_key,
            frame,
            memos,
        }
    }
    pub fn owner_node_id(&self) -> &str {
        &self.owner_node_id
    }
    pub fn source(&self) -> &ModuleSourceRef {
        &self.source
    }
    pub fn scope(&self) -> &str {
        &self.scope
    }
    pub fn definition_key(&self) -> &DefinitionKey {
        &self.definition_key
    }
    pub fn frame(&self) -> &DynamicFrame {
        &self.frame
    }
    pub fn memos(&self) -> &MemoValues {
        &self.memos
    }
    /// A lookup partition, never proof of authorization or permission to reconstruct callbacks.
    pub fn id(&self) -> String {
        format!(
            "{:x}",
            Sha256::digest(
                crate::dynamic_memo::canonical(
                    &serde_json::to_value(self).expect("JSON evaluation capture")
                )
                .as_bytes()
            )
        )
    }
}
impl std::fmt::Debug for DynamicEvaluationCapture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicEvaluationCapture")
            .field("source", &self.source)
            .finish_non_exhaustive()
    }
}
