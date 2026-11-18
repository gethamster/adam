//! Scoped consent issued by a request-time approval policy.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, Weak};

use adam_protocol::JsonValue;
use serde::{Deserialize, Serialize};

use crate::BoxError;
use crate::approval::{ApprovalContext, ApprovalPolicy, ApprovalStatus};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RememberedApprovalOutcome {
    Accepted,
    Declined,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RememberedApproval {
    pub outcome: RememberedApprovalOutcome,
    pub request_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<JsonValue>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RememberRequest {
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<JsonValue>,
}

#[derive(Clone, Debug, Default)]
pub struct ApprovalMemory {
    pub remembered: BTreeMap<String, RememberedApproval>,
    pub pending: BTreeSet<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApprovalMemoryEntry {
    pub entry: Option<RememberedApproval>,
    pub pending: bool,
}

/// A policy-issued request. Only the evaluation that minted it may remember its result.
#[derive(Clone, Debug)]
pub struct ApprovalAsk(Arc<RememberRequest>);

impl PartialEq for ApprovalAsk {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for ApprovalAsk {}

#[derive(Clone, Debug)]
pub struct ApprovalEvaluation {
    memory: Arc<ApprovalMemory>,
    issued: Arc<Mutex<Vec<Weak<RememberRequest>>>>,
    scope: String,
    namespaces: Vec<String>,
    pub recheck: bool,
}

impl ApprovalEvaluation {
    fn for_context(&self, context: &ApprovalContext) -> Self {
        // Full authenticated identity makes remembered permission fail closed when caller
        // claims change. Policies may narrow resources further with their own key.
        let scope =
            serde_json::to_string(&(&context.tool_name, &context.session.session().auth.current))
                .expect("approval identity serializes");
        Self {
            scope,
            ..self.clone()
        }
    }

    fn key(&self, key: &str) -> String {
        serde_json::to_string(&(&self.scope, &self.namespaces, key))
            .expect("approval key serializes")
    }

    /// Narrows memory with a stable resource or wrapper identity, preserving final-tool binding.
    pub fn scoped(&self, namespace: impl Into<String>) -> Self {
        let mut namespaces = self.namespaces.clone();
        namespaces.push(namespace.into());
        Self {
            namespaces,
            ..self.clone()
        }
    }

    pub fn read(&self, key: &str) -> ApprovalMemoryEntry {
        let key = self.key(key);
        ApprovalMemoryEntry {
            entry: self.memory.remembered.get(&key).cloned(),
            pending: self.memory.pending.contains(&key),
        }
    }

    /// Returns an opaque approval request whose exact returned value may be remembered.
    pub fn ask(&self, remember: RememberRequest) -> ApprovalStatus {
        let request = Arc::new(RememberRequest {
            key: self.key(&remember.key),
            state: remember.state,
        });
        self.issued
            .lock()
            .expect("approval evaluation lock poisoned")
            .push(Arc::downgrade(&request));
        ApprovalStatus::UserApprovalWithMemory(ApprovalAsk(request))
    }
}

/// Resolve against the final tool name after a connection or other adapter rewrites context.
pub fn approval_evaluation(context: &ApprovalContext) -> Option<ApprovalEvaluation> {
    context
        .evaluation
        .as_ref()
        .map(|evaluation| evaluation.for_context(context))
}

pub struct EvaluatedApproval {
    pub status: ApprovalStatus,
    pub remember: Option<RememberRequest>,
}

pub async fn evaluate_approval(
    policy: &ApprovalPolicy,
    context: ApprovalContext,
    memory: ApprovalMemory,
    recheck: bool,
) -> Result<EvaluatedApproval, BoxError> {
    evaluate_approval_scoped(policy, context, memory, recheck, None).await
}

/// Evaluate an initial request or revalidate an already accepted exact call. A recheck may
/// revoke execution with `Denied`; a fresh ask neither re-prompts nor grants remembered consent.
pub async fn evaluate_approval_scoped(
    policy: &ApprovalPolicy,
    mut context: ApprovalContext,
    memory: ApprovalMemory,
    recheck: bool,
    namespace: Option<String>,
) -> Result<EvaluatedApproval, BoxError> {
    let issued = Arc::new(Mutex::new(Vec::new()));
    let evaluation = ApprovalEvaluation {
        memory: Arc::new(memory),
        issued: issued.clone(),
        scope: String::new(),
        namespaces: namespace.into_iter().collect(),
        recheck,
    };
    context.evaluation = Some(evaluation.for_context(&context));
    let status = policy(context).await?;
    let (status, remember) = match status {
        ApprovalStatus::UserApprovalWithMemory(ask) => {
            let returned_issued_request = issued
                .lock()
                .expect("approval evaluation lock poisoned")
                .iter()
                .any(|request| {
                    request
                        .upgrade()
                        .is_some_and(|request| Arc::ptr_eq(&request, &ask.0))
                });
            let remember = (!recheck && returned_issued_request).then(|| (*ask.0).clone());
            (ApprovalStatus::UserApproval, remember)
        }
        status => (status, None),
    };
    Ok(EvaluatedApproval {
        status: if recheck && status == ApprovalStatus::UserApproval {
            ApprovalStatus::NotApplicable
        } else {
            status
        },
        remember,
    })
}

#[cfg(test)]
#[path = "approval_evaluation_tests.rs"]
mod tests;
