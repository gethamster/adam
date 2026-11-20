//! Records a failed final reply without repeating its contents on the delivery surface.
use std::future::Future;

use crate::BoxError;
use crate::adapter_context::SharedAdapterState;

const ERROR_ID: &str = "undeliveredReplyErrorId";

/// Saves a content-free error identity and best-effort notice. Provider errors can echo the
/// answer, so callers pass only a safe classification, never the original error or payload.
pub async fn report_undelivered_reply<F, Fut>(
    state: &SharedAdapterState,
    surface: &str,
    turn_id: &str,
    failure_kind: Option<&str>,
    post_notice: F,
) where
    F: FnOnce(String) -> Fut,
    Fut: Future<Output = Result<(), BoxError>>,
{
    let error_id = uuid::Uuid::new_v4().to_string();
    tracing::error!(
        error_id,
        turn_id,
        failure_kind,
        "final reply was not delivered to {}",
        surface
    );
    state
        .lock()
        .insert(ERROR_ID.into(), error_id.clone().into());
    let notice = format!(
        "I finished, but couldn't deliver my answer in {surface} (error id `{error_id}`). Please ask me to resend it."
    );
    if post_notice(notice).await.is_err() {
        tracing::error!(error_id, turn_id, "undelivered reply notice failed");
    }
}

/// A response-only/control delivery leaves the note pending for the next actual message.
/// The existing channel delivery path owns authorization and restoration before this call.
pub fn take_undelivered_reply_note(
    state: &SharedAdapterState,
    has_message: bool,
    surface: &str,
) -> Option<String> {
    if !has_message {
        return None;
    }
    let error_id = {
        let mut state = state.lock();
        let id = state.get(ERROR_ID)?.as_str()?.to_string();
        if id.is_empty() {
            return None;
        }
        state.insert(ERROR_ID.into(), serde_json::Value::Null);
        id
    };
    Some(format!(
        "Your previous reply was not delivered to {surface} (error id {error_id}). The user has not seen it. Do not assume they read it; send the answer again if they ask for it."
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[tokio::test]
    async fn failed_notice_keeps_one_id_until_a_message_in_the_same_state_consumes_it() {
        let state: SharedAdapterState = Arc::default();
        let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let recorded = sent.clone();
        report_undelivered_reply(
            &state,
            "this chat",
            "turn",
            Some("transport"),
            move |notice| async move {
                recorded.lock().push(notice);
                Err("notice transport failed".into())
            },
        )
        .await;
        let id = state.lock()[ERROR_ID].as_str().unwrap().to_owned();
        uuid::Uuid::parse_str(&id).unwrap();
        assert_eq!(sent.lock().len(), 1);
        assert!(sent.lock()[0].contains(&id));
        assert!(take_undelivered_reply_note(&state, false, "this chat").is_none());
        assert_eq!(state.lock()[ERROR_ID], id);
        let restored: SharedAdapterState = Arc::new(parking_lot::Mutex::new(
            serde_json::from_slice(&serde_json::to_vec(&*state.lock()).unwrap()).unwrap(),
        ));
        assert!(
            take_undelivered_reply_note(&restored, true, "this chat")
                .unwrap()
                .contains(&id)
        );
        assert!(take_undelivered_reply_note(&restored, true, "this chat").is_none());
        assert_eq!(
            state.lock()[ERROR_ID],
            id,
            "another state cannot consume this one"
        );
    }
}
