//! Current remote admission IDs remain distinct from native committed receipt IDs.
use super::*;

fn remote_key(delivery_id: &str) -> Option<String> {
    (!delivery_id.is_empty()
        && delivery_id.encode_utf16().count() <= 256
        && !delivery_id.chars().any(char::is_control))
    .then(|| {
        format!(
            "remote-delivery:{}",
            hex::encode(Sha256::digest(delivery_id.as_bytes()))
        )
    })
}

/// A validated exact-child HTTP admission supplies no decision credit alone.
pub(crate) fn acknowledge_remote_answer(
    state: Option<&SessionStateMap>,
    scope: &ApprovalInteraction,
    delivery_id: Option<&str>,
    sources: &[NativeAnswerSource],
) -> Option<SessionStateMap> {
    let Some(key) = delivery_id.and_then(remote_key) else {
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
    let mut record: ReceiptSources = match owner.receipts.get(&key) {
        None => {
            if !allow_new_record(&mut store, &mut owner) {
                return if globally_overflowed(&store) {
                    write_store(state, store)
                } else {
                    write_interaction(state, store, scope, &owner)
                };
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
        key,
        serde_json::to_value(record).expect("private receipt sources serialize"),
    );
    write_interaction(state, store, scope, &owner)
}

/// Child settlement must name the admitted delivery that decided this exact interaction.
pub(crate) fn deciding_remote_answer_credit(
    state: Option<&SessionStateMap>,
    scope: &ApprovalInteraction,
    cause: Option<&JsonObject>,
) -> AnswerCredit {
    let Some(key) = cause
        .and_then(|cause| cause.get("deliveryId"))
        .and_then(JsonValue::as_str)
        .and_then(remote_key)
    else {
        return AnswerCredit::default();
    };
    // This prefix is local lookup data, never a synthesized AcceptedDeliveryReceipt.
    deciding_answer_credit(state, scope, Some(&key))
}
