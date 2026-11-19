//! Durable workflow-call integrity, not a secret or a malicious-writer authorization token.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{JsonValue, WorkflowTaskRequest};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowTaskAdmission {
    pub call_id: String,
    pub fingerprint: String,
}

// A malformed evidence field is unadmitted, not a missing coordination batch. Retain the
// surrounding request so dispatch can explicitly refuse it and release its reserved capacity.
pub(crate) fn decode_admission<'de, D>(
    deserializer: D,
) -> Result<Option<WorkflowTaskAdmission>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<JsonValue>::deserialize(deserializer)?;
    Ok(value.and_then(|value| serde_json::from_value(value).ok()))
}

impl WorkflowTaskRequest {
    /// Mint only after evaluating the policy for this exact native request. Anyone able to
    /// rewrite state can recompute this public digest; it detects drift, not malicious writers.
    pub fn admitted(self) -> Self {
        let admission = WorkflowTaskAdmission {
            call_id: self.call_id.clone(),
            fingerprint: self.admission_fingerprint(),
        };
        Self {
            admission: Some(admission),
            ..self
        }
    }

    pub fn has_valid_admission(&self) -> bool {
        self.admission.as_ref().is_some_and(|admission| {
            admission.call_id == self.call_id
                && admission.fingerprint == self.admission_fingerprint()
        })
    }

    fn admission_fingerprint(&self) -> String {
        let payload = serde_json::json!([
            self.call_id,
            self.tool_name,
            self.workflow_id,
            self.node_id,
            self.kind,
            self.input,
            self.execute_input
        ]);
        let bytes = serde_json::to_vec(&canonical_json(payload)).expect("JSON values serialize");
        format!("{:x}", Sha256::digest(bytes))
    }
}

fn canonical_json(value: JsonValue) -> JsonValue {
    match value {
        JsonValue::Array(values) => {
            JsonValue::Array(values.into_iter().map(canonical_json).collect())
        }
        JsonValue::Object(values) => {
            let ordered: std::collections::BTreeMap<_, _> = values.into_iter().collect();
            JsonValue::Object(
                ordered
                    .into_iter()
                    .map(|(key, value)| (key, canonical_json(value)))
                    .collect(),
            )
        }
        value => value,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn task() -> WorkflowTaskRequest {
        serde_json::from_value(json!({
            "callId":"call-a", "toolName":"deploy", "workflowId":"workflow//deploy",
            "nodeId":"workers/deployer", "input":{"z":[null, 1.25, true, {"b":2,"a":1}],"a":4},
            "executeInput":{"target":"staging","nested":{"a":null,"z":[1,2]}}
        }))
        .unwrap()
    }

    #[test]
    fn workflow_admission_binds_every_execution_field_and_exact_call() {
        let admitted = task().admitted();
        assert!(admitted.has_valid_admission());
        let encoded = serde_json::to_value(&admitted).unwrap();
        for (key, value) in [
            ("callId", json!("other")),
            ("toolName", json!("other")),
            ("workflowId", json!("workflow//other")),
            ("nodeId", json!("other")),
            ("input", json!({"a":5})),
            ("executeInput", json!(null)),
            ("admission", json!(null)),
            ("admission", json!("malformed")),
            (
                "admission",
                json!({"callId":"call-a","fingerprint":"wrong","extra":true}),
            ),
        ] {
            let mut changed = encoded.clone();
            changed[key] = value;
            let changed: WorkflowTaskRequest = serde_json::from_value(changed).unwrap();
            assert!(!changed.has_valid_admission(), "changed {key}");
        }
        let mut wrong_call = encoded;
        wrong_call["admission"]["callId"] = json!("sibling");
        assert!(
            !serde_json::from_value::<WorkflowTaskRequest>(wrong_call)
                .unwrap()
                .has_valid_admission()
        );
    }

    #[test]
    fn workflow_admission_canonicalizes_nested_keys_but_preserves_arrays_and_values() {
        let admitted = task().admitted();
        let mut encoded = serde_json::to_value(&admitted).unwrap();
        encoded["input"] =
            serde_json::from_str(r#"{"a":4,"z":[null,1.25,true,{"a":1,"b":2}]}"#).unwrap();
        encoded["executeInput"] =
            serde_json::from_str(r#"{"nested":{"z":[1,2],"a":null},"target":"staging"}"#).unwrap();
        let reordered: WorkflowTaskRequest = serde_json::from_value(encoded.clone()).unwrap();
        assert!(reordered.has_valid_admission());
        encoded["executeInput"]["nested"]["z"] = json!([2, 1]);
        assert!(
            !serde_json::from_value::<WorkflowTaskRequest>(encoded)
                .unwrap()
                .has_valid_admission()
        );
        assert!(!task().has_valid_admission());
    }
}
