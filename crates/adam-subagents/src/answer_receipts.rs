//! Bounded, private answer acknowledgement associations. These are lookup data, never grants.

use adam_harness::proxy_input_requests::ProxyInputRequest;
use adam_harness::types::SessionStateMap;
use adam_protocol::{AcceptedDeliveryReceipt, InputRequestKind, JsonObject, JsonValue};
use adam_session::session::delivery_receipts::NativeAnswerSource;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const STATE_KEY: &str = "eve.runtime.subagents.answerReceipts";
const GLOBAL_OVERFLOW: &str = "$overflow";
const MAX_INTERACTION_RECEIPTS: usize = 64;
const MAX_SESSION_RECEIPTS: usize = 256;

/// A data lookup scope derived from the exact retained route. Native handle/event gates must
/// still validate that route before using this scope; its digest is not an authorization token.
pub(crate) struct ApprovalInteraction {
    key: String,
    parent_session_id: String,
    child_session_id: String,
    task_id: Option<String>,
}

impl ApprovalInteraction {
    pub(crate) fn for_route(
        parent_session_id: &str,
        parent_request_id: &str,
        route: &ProxyInputRequest,
    ) -> Option<Self> {
        if let Some(owner) = route.remote_interaction.as_ref() {
            if parent_request_id.is_empty()
                || owner.call_id.is_empty()
                || owner.interaction_id.is_empty()
                || !adam_protocol::is_receipt_identifier(parent_session_id)
                || !adam_protocol::is_receipt_identifier(&owner.child_session_id)
            {
                return None;
            }
            let binding = serde_json::json!([
                "eve.remote-answer-receipts",
                parent_session_id,
                parent_request_id,
                owner
            ]);
            return Some(Self {
                key: hex::encode(Sha256::digest(
                    serde_json::to_vec(&binding).expect("private route lookup serializes"),
                )),
                parent_session_id: parent_session_id.into(),
                child_session_id: owner.child_session_id.clone(),
                task_id: route.task_id.clone(),
            });
        }
        let owner = route.request_owner.as_ref()?;
        if route.kind != InputRequestKind::ToolApproval
            || parent_request_id.is_empty()
            || owner.call_id.is_empty()
            || owner.turn_id.is_empty()
            || !adam_protocol::is_receipt_identifier(parent_session_id)
            || !adam_protocol::is_receipt_identifier(&owner.child_session_id)
            || route
                .child_session_inbox
                .as_ref()
                .is_some_and(|inbox| inbox.session_id != owner.child_session_id)
        {
            return None;
        }
        let binding = serde_json::json!([
            "eve.answer-receipts",
            parent_session_id,
            parent_request_id,
            owner,
            route.task_id,
            route.child_request_id,
            route.child_response_url,
        ]);
        Some(Self {
            key: hex::encode(Sha256::digest(
                serde_json::to_vec(&binding).expect("route lookup data serializes"),
            )),
            parent_session_id: parent_session_id.into(),
            child_session_id: owner.child_session_id.clone(),
            task_id: route.task_id.clone(),
        })
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ReceiptSources {
    unknown: bool,
    ambiguous: bool,
    /// Two distinct native witnesses suffice to prove ambiguity; it never becomes unique
    /// again when later answers repeat either witness or exceed the bounded storage window.
    sources: Vec<NativeAnswerSource>,
}

impl ReceiptSources {
    fn add(&mut self, scope: &ApprovalInteraction, sources: &[NativeAnswerSource]) {
        self.unknown |= sources.is_empty();
        for source in sources {
            if !source.is_valid_for(&scope.parent_session_id) {
                self.unknown = true;
                continue;
            }
            if self.sources.contains(source) {
                continue;
            }
            if self.sources.len() < 2 {
                self.sources.push(source.clone());
            }
            if self.sources.len() > 1 {
                self.ambiguous = true;
            }
        }
    }

    fn valid(&self, scope: &ApprovalInteraction) -> bool {
        self.sources.len() <= 2
            && self
                .sources
                .iter()
                .all(|source| source.is_valid_for(&scope.parent_session_id))
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct InteractionReceipts {
    owner_digest: String,
    overflowed: bool,
    receipts: JsonObject,
    pending: JsonObject,
}

impl InteractionReceipts {
    fn new(scope: &ApprovalInteraction) -> Self {
        Self {
            owner_digest: scope.key.clone(),
            overflowed: false,
            receipts: JsonObject::new(),
            pending: JsonObject::new(),
        }
    }
    fn count(&self) -> usize {
        self.receipts.len().saturating_add(self.pending.len())
    }
}

fn store(state: Option<&SessionStateMap>) -> Option<JsonObject> {
    match state.and_then(|state| state.get(STATE_KEY)) {
        None => Some(JsonObject::new()),
        Some(JsonValue::Object(store)) => Some(store.clone()),
        Some(_) => None,
    }
}

fn globally_overflowed(store: &JsonObject) -> bool {
    !matches!(
        store.get(GLOBAL_OVERFLOW),
        None | Some(JsonValue::Bool(false))
    )
}

fn total_count(store: &JsonObject) -> usize {
    store
        .iter()
        .filter(|(key, _)| key.as_str() != GLOBAL_OVERFLOW)
        .map(|(_, value)| {
            let receipts = value
                .get("receipts")
                .and_then(JsonValue::as_object)
                .map_or(0, |v| v.len());
            let pending = value
                .get("pending")
                .and_then(JsonValue::as_object)
                .map_or(0, |v| v.len());
            receipts.saturating_add(pending).max(1)
        })
        .fold(0, usize::saturating_add)
}

fn interaction(store: &JsonObject, scope: &ApprovalInteraction) -> Option<InteractionReceipts> {
    match store.get(&scope.key) {
        None => Some(InteractionReceipts::new(scope)),
        Some(value) => {
            let record: InteractionReceipts = serde_json::from_value(value.clone()).ok()?;
            (record.owner_digest == scope.key).then_some(record)
        }
    }
}

fn write_store(state: Option<&SessionStateMap>, store: JsonObject) -> Option<SessionStateMap> {
    let mut state = state.cloned().unwrap_or_default();
    if store.is_empty() {
        state.remove(STATE_KEY);
    } else {
        state.insert(STATE_KEY.into(), JsonValue::Object(store));
    }
    (!state.is_empty()).then_some(state)
}

fn write_interaction(
    state: Option<&SessionStateMap>,
    mut store: JsonObject,
    scope: &ApprovalInteraction,
    record: &InteractionReceipts,
) -> Option<SessionStateMap> {
    store.insert(
        scope.key.clone(),
        serde_json::to_value(record).expect("receipt data serializes"),
    );
    write_store(state, store)
}

fn allow_new_record(store: &mut JsonObject, record: &mut InteractionReceipts) -> bool {
    if record.count() >= MAX_INTERACTION_RECEIPTS {
        record.overflowed = true;
        return false;
    }
    if total_count(store) >= MAX_SESSION_RECEIPTS {
        store.insert(GLOBAL_OVERFLOW.into(), JsonValue::Bool(true));
        return false;
    }
    true
}

/// Only a real child acknowledgement enters the receipt map. Missing/malformed/other-child
/// HTTP success stays accepted with no map entry and never becomes a request retry.
pub(crate) fn acknowledge_answer(
    state: Option<&SessionStateMap>,
    scope: &ApprovalInteraction,
    receipt: Option<&AcceptedDeliveryReceipt>,
    sources: &[NativeAnswerSource],
) -> Option<SessionStateMap> {
    let Some(receipt) = receipt.filter(|receipt| receipt.belongs_to(&scope.child_session_id))
    else {
        return state.cloned();
    };
    let Some(mut store) = store(state) else {
        return state.cloned();
    };
    if globally_overflowed(&store) {
        return state.cloned();
    }
    let Some(mut owner) = interaction(&store, scope) else {
        return state.cloned();
    };
    if owner.overflowed {
        return state.cloned();
    }
    let mut record: ReceiptSources = match owner.receipts.get(&receipt.receipt_id) {
        None => {
            if !allow_new_record(&mut store, &mut owner) {
                if globally_overflowed(&store) {
                    return write_store(state, store);
                }
                return write_interaction(state, store, scope, &owner);
            }
            ReceiptSources::default()
        }
        Some(value) => match serde_json::from_value(value.clone()) {
            Ok(record) => record,
            Err(_) => return state.cloned(),
        },
    };
    if !record.valid(scope) {
        return state.cloned();
    }
    record.add(scope, sources);
    owner.receipts.insert(
        receipt.receipt_id.clone(),
        serde_json::to_value(record).expect("receipt witnesses serialize"),
    );
    write_interaction(state, store, scope, &owner)
}

/// A task controller's inbox acknowledgement is only a pending forwarding association.
/// It cannot enter the child receipt map until the actual downstream child result returns.
pub(crate) fn remember_task_answer(
    state: Option<&SessionStateMap>,
    scope: &ApprovalInteraction,
    forwarding_id: &str,
    sources: &[NativeAnswerSource],
) -> Option<SessionStateMap> {
    if scope.task_id.is_none() || !adam_protocol::is_receipt_identifier(forwarding_id) {
        return state.cloned();
    }
    let Some(mut store) = store(state) else {
        return state.cloned();
    };
    if globally_overflowed(&store) {
        return state.cloned();
    }
    let Some(mut owner) = interaction(&store, scope) else {
        return state.cloned();
    };
    if owner.overflowed || owner.pending.contains_key(forwarding_id) {
        return state.cloned();
    }
    if !allow_new_record(&mut store, &mut owner) {
        if globally_overflowed(&store) {
            return write_store(state, store);
        }
        return write_interaction(state, store, scope, &owner);
    }
    let mut record = ReceiptSources::default();
    record.add(scope, sources);
    owner.pending.insert(
        forwarding_id.into(),
        serde_json::to_value(record).expect("sources serialize"),
    );
    write_interaction(state, store, scope, &owner)
}

/// Called only after the existing native task/event gate validates this interaction. A report
/// with no exact saved forwarding reference cannot introduce an original source or child grant.
pub(crate) fn acknowledge_task_answer(
    state: Option<&SessionStateMap>,
    scope: &ApprovalInteraction,
    forwarding_id: &str,
    receipt: Option<&AcceptedDeliveryReceipt>,
) -> Option<SessionStateMap> {
    if scope.task_id.is_none()
        || receipt.is_some_and(|receipt| !receipt.belongs_to(&scope.child_session_id))
    {
        return state.cloned();
    }
    let Some(store) = store(state) else {
        return state.cloned();
    };
    if globally_overflowed(&store) {
        return state.cloned();
    }
    let Some(mut owner) = interaction(&store, scope) else {
        return state.cloned();
    };
    let Some(value) = owner.pending.get(forwarding_id) else {
        return state.cloned();
    };
    let Ok(record) = serde_json::from_value::<ReceiptSources>(value.clone()) else {
        return state.cloned();
    };
    if !record.valid(scope) {
        return state.cloned();
    }
    owner.pending.remove(forwarding_id);
    let updated = write_interaction(state, store, scope, &owner);
    let mut updated = acknowledge_answer(updated.as_ref(), scope, receipt, &record.sources);
    if record.unknown || record.ambiguous {
        // Empty evidence is a sticky no-credit witness for an otherwise valid child receipt.
        updated = acknowledge_answer(updated.as_ref(), scope, receipt, &[]);
    }
    updated
}

#[derive(Default)]
pub(crate) struct AnswerCredit {
    pub delivery_ids: Vec<String>,
    pub parent_receipt_id: Option<String>,
}

pub(crate) fn deciding_answer_credit(
    state: Option<&SessionStateMap>,
    scope: &ApprovalInteraction,
    deciding_receipt_id: Option<&str>,
) -> AnswerCredit {
    let Some(id) = deciding_receipt_id.filter(|id| adam_protocol::is_receipt_identifier(id)) else {
        return AnswerCredit::default();
    };
    let Some(store) = store(state) else {
        return AnswerCredit::default();
    };
    if globally_overflowed(&store) {
        return AnswerCredit::default();
    }
    let Some(owner) = interaction(&store, scope) else {
        return AnswerCredit::default();
    };
    if owner.overflowed {
        return AnswerCredit::default();
    }
    let Some(record) = owner
        .receipts
        .get(id)
        .and_then(|value| serde_json::from_value::<ReceiptSources>(value.clone()).ok())
    else {
        return AnswerCredit::default();
    };
    if record.unknown || record.ambiguous || !record.valid(scope) || record.sources.len() != 1 {
        return AnswerCredit::default();
    }
    let source = &record.sources[0];
    AnswerCredit {
        delivery_ids: source.delivery_ids().to_vec(),
        parent_receipt_id: Some(source.receipt().receipt_id.clone()),
    }
}

pub(crate) fn retire_interaction(
    state: Option<&SessionStateMap>,
    scope: &ApprovalInteraction,
) -> Option<SessionStateMap> {
    let Some(mut store) = store(state) else {
        return state.cloned();
    };
    if !store.contains_key(&scope.key) || interaction(&store, scope).is_none() {
        return state.cloned();
    }
    store.remove(&scope.key);
    write_store(state, store)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // Codec fixtures are data, not authentication capabilities. The native producer and
    // actual hook/session path have separate owning tests; these exercise bounded storage.
    fn source(event: &str, label: &str) -> NativeAnswerSource {
        serde_json::from_value(json!({
            "receipt":{"sessionId":"parent","receiptId":event},
            "payloadOrdinal":0,"provenanceDigest":"a".repeat(64),
            "deliveryIds":[label],"complete":true,
        }))
        .unwrap()
    }
    fn scope(child: &str, turn: &str, task: Option<&str>) -> ApprovalInteraction {
        let route: ProxyInputRequest = serde_json::from_value(json!({
            "childContinuationToken":"private-alias","kind":"tool-approval",
            "requestOwner":{"callId":"call","childSessionId":child,"turnId":turn},
            "taskId":task,"childRequestId":task.map(|_|"approval"),
        }))
        .unwrap();
        ApprovalInteraction::for_route("parent", "approval", &route).unwrap()
    }
    fn receipt(child: &str, event: &str) -> AcceptedDeliveryReceipt {
        AcceptedDeliveryReceipt::new(child.into(), event.into()).unwrap()
    }
    fn credit(
        state: Option<&SessionStateMap>,
        scope: &ApprovalInteraction,
        id: &str,
    ) -> AnswerCredit {
        deciding_answer_credit(state, scope, Some(id))
    }

    #[test]
    fn exact_deciding_receipt_selects_only_its_original_native_source() {
        let owner = scope("child", "turn", None);
        let first = acknowledge_answer(
            None,
            &owner,
            Some(&receipt("child", "ack-a")),
            &[source("source-a", "alice")],
        );
        let second = acknowledge_answer(
            first.as_ref(),
            &owner,
            Some(&receipt("child", "ack-b")),
            &[source("source-b", "bob")],
        );
        let restored: SessionStateMap =
            serde_json::from_value(serde_json::to_value(second.unwrap()).unwrap()).unwrap();
        let a = credit(Some(&restored), &owner, "ack-a");
        assert_eq!(a.delivery_ids, vec!["alice"]);
        assert_eq!(a.parent_receipt_id.as_deref(), Some("source-a"));
        assert_eq!(
            credit(Some(&restored), &owner, "ack-b").delivery_ids,
            vec!["bob"]
        );
        assert!(
            credit(Some(&restored), &owner, "unknown")
                .delivery_ids
                .is_empty()
        );
        let wrong = scope("other-child", "turn", None);
        assert!(
            credit(Some(&restored), &wrong, "ack-a")
                .parent_receipt_id
                .is_none()
        );
    }

    #[test]
    fn identical_labels_and_claims_cannot_collapse_distinct_native_sources() {
        let scope = scope("child", "turn", None);
        let a = source("native-a", "same-label");
        let b = source("native-b", "same-label");
        let ack = receipt("child", "one-ack");
        let first = acknowledge_answer(None, &scope, Some(&ack), std::slice::from_ref(&a));
        let ambiguous = acknowledge_answer(first.as_ref(), &scope, Some(&ack), &[b]);
        let repeat = acknowledge_answer(ambiguous.as_ref(), &scope, Some(&ack), &[a]);
        assert!(
            credit(repeat.as_ref(), &scope, "one-ack")
                .delivery_ids
                .is_empty()
        );
        assert!(
            credit(repeat.as_ref(), &scope, "one-ack")
                .parent_receipt_id
                .is_none()
        );
        let owner = interaction(&store(repeat.as_ref()).unwrap(), &scope).unwrap();
        let record: ReceiptSources =
            serde_json::from_value(owner.receipts["one-ack"].clone()).unwrap();
        assert!(record.ambiguous);
        assert_eq!(record.sources.len(), 2);
    }

    #[test]
    fn absent_other_child_or_malformed_evidence_never_guesses_credit() {
        let scope = scope("child", "turn", None);
        assert!(acknowledge_answer(None, &scope, None, &[source("a", "alice")]).is_none());
        assert!(
            acknowledge_answer(
                None,
                &scope,
                Some(&receipt("foreign", "ack")),
                &[source("a", "alice")]
            )
            .is_none()
        );
        let state = acknowledge_answer(None, &scope, Some(&receipt("child", "ack")), &[]);
        let state = acknowledge_answer(
            state.as_ref(),
            &scope,
            Some(&receipt("child", "ack")),
            &[source("later", "alice")],
        );
        assert!(
            credit(state.as_ref(), &scope, "ack")
                .delivery_ids
                .is_empty()
        );
        assert!(
            deciding_answer_credit(state.as_ref(), &scope, Some(&"a".repeat(257)))
                .delivery_ids
                .is_empty()
        );
    }

    #[test]
    fn receipt_windows_overflow_without_evicting_known_or_unknown_rows() {
        let owner = scope("child", "turn", None);
        let mut state = None;
        for index in 0..MAX_INTERACTION_RECEIPTS {
            state = acknowledge_answer(
                state.as_ref(),
                &owner,
                Some(&receipt("child", &format!("ack-{index}"))),
                &[source("original", "alice")],
            );
        }
        assert_eq!(
            credit(state.as_ref(), &owner, "ack-0").delivery_ids,
            vec!["alice"]
        );
        state = acknowledge_answer(
            state.as_ref(),
            &owner,
            Some(&receipt("child", "overflow")),
            &[source("original", "alice")],
        );
        let saved = interaction(&store(state.as_ref()).unwrap(), &owner).unwrap();
        assert!(saved.overflowed);
        assert_eq!(saved.receipts.len(), MAX_INTERACTION_RECEIPTS);
        assert!(
            credit(state.as_ref(), &owner, "ack-0")
                .delivery_ids
                .is_empty()
        );

        let mut state = None;
        for index in 0..MAX_SESSION_RECEIPTS {
            let child = format!("child-{index}");
            state = acknowledge_answer(
                state.as_ref(),
                &scope(&child, "turn", None),
                Some(&receipt(&child, "ack")),
                &[source("original", "alice")],
            );
        }
        state = acknowledge_answer(
            state.as_ref(),
            &scope("overflow-child", "turn", None),
            Some(&receipt("overflow-child", "ack")),
            &[source("original", "alice")],
        );
        let stored = store(state.as_ref()).unwrap();
        assert!(globally_overflowed(&stored));
        assert_eq!(total_count(&stored), MAX_SESSION_RECEIPTS);
        assert!(
            credit(state.as_ref(), &scope("child-0", "turn", None), "ack")
                .parent_receipt_id
                .is_none()
        );
    }

    #[test]
    fn task_controller_ack_is_pending_until_the_exact_downstream_child_receipt() {
        let owner = scope("child", "turn", Some("task"));
        let pending =
            remember_task_answer(None, &owner, "forwarding", &[source("original", "alice")]);
        assert!(
            credit(pending.as_ref(), &owner, "controller-ack")
                .delivery_ids
                .is_empty()
        );
        let wrong = acknowledge_task_answer(
            pending.as_ref(),
            &owner,
            "other-forwarding",
            Some(&receipt("child", "child-ack")),
        );
        assert_eq!(wrong, pending);
        let wrong = acknowledge_task_answer(
            pending.as_ref(),
            &owner,
            "forwarding",
            Some(&receipt("foreign", "child-ack")),
        );
        assert_eq!(wrong, pending);
        let accepted = acknowledge_task_answer(
            pending.as_ref(),
            &owner,
            "forwarding",
            Some(&receipt("child", "child-ack")),
        );
        assert_eq!(
            credit(accepted.as_ref(), &owner, "child-ack").delivery_ids,
            vec!["alice"]
        );
        let repeated = acknowledge_task_answer(
            accepted.as_ref(),
            &owner,
            "forwarding",
            Some(&receipt("child", "other-ack")),
        );
        assert_eq!(repeated, accepted);
        assert!(
            credit(repeated.as_ref(), &owner, "other-ack")
                .delivery_ids
                .is_empty()
        );
    }

    #[test]
    fn malformed_receipt_and_foreign_neighbor_bytes_survive_scoped_cleanup() {
        let owner = scope("child", "turn", None);
        let successor = scope("child", "next-turn", None);
        let state = acknowledge_answer(
            None,
            &owner,
            Some(&receipt("child", "ack")),
            &[source("first", "alice")],
        );
        let mut state = acknowledge_answer(
            state.as_ref(),
            &successor,
            Some(&receipt("child", "next-ack")),
            &[source("second", "bob")],
        )
        .unwrap();
        let raw = state.get_mut(STATE_KEY).unwrap().as_object_mut().unwrap();
        raw.insert(
            "foreign-malformed".into(),
            json!(["preserve",{"unknown":true}]),
        );
        raw.get_mut(&owner.key).unwrap()["receipts"]["ack"] = json!({"futureShape":true});
        let before = state.clone();
        assert!(credit(Some(&state), &owner, "ack").delivery_ids.is_empty());
        let next = acknowledge_answer(
            Some(&state),
            &owner,
            Some(&receipt("child", "other-ack")),
            &[source("new", "carol")],
        )
        .unwrap();
        assert_eq!(
            next[STATE_KEY][&owner.key]["receipts"]["ack"],
            before[STATE_KEY][&owner.key]["receipts"]["ack"]
        );
        assert_eq!(
            next[STATE_KEY]["foreign-malformed"],
            before[STATE_KEY]["foreign-malformed"]
        );
        let retired = retire_interaction(Some(&next), &owner).unwrap();
        assert_eq!(
            retired[STATE_KEY]["foreign-malformed"],
            before[STATE_KEY]["foreign-malformed"]
        );
        assert_eq!(
            credit(Some(&retired), &successor, "next-ack").delivery_ids,
            vec!["bob"]
        );
    }
}

#[path = "answer_receipts/remote.rs"]
mod remote;
pub(crate) use remote::{acknowledge_remote_answer, deciding_remote_answer_credit};
