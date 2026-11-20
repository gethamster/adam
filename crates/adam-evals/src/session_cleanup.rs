//! Settles each distinct eval-owned session root once (`evals/session-cleanup.ts`).

use crate::abort::{EvalSignal, run_until_aborted};
use crate::session::EvalSession;

/// Ends each distinct session exactly once, returning one settled result per distinct root.
///
/// eve returns `PromiseSettledResult<void>[]`; the Rust shape is `Result<(), String>` per root,
/// which the timeout path folds into the eval's error detail.
pub async fn cleanup_eval_sessions(
    sessions: &[EvalSession],
    signal: &EvalSignal,
) -> Vec<Result<(), String>> {
    // First-seen order, as eve's `Map` keeps it: sessions end in the order the eval met them.
    let mut known: indexmap::IndexMap<String, EvalSession> = indexmap::IndexMap::new();
    for session in sessions {
        let session_id = session.session_id();
        if session_id.is_empty() {
            continue;
        }
        known.entry(session_id).or_insert_with(|| session.clone());
    }
    // eve's `fetch` rejects the moment its signal aborts. adam's end carries the signal to the
    // transport too, but a transport (or header resolver) that ignores it would otherwise hold
    // the timed-out eval open forever, so each end is also raced against the deadline.
    futures::future::join_all(known.iter().map(|(session_id, session)| async move {
        match run_until_aborted(session.cleanup(signal), signal).await {
            Some(result) => result,
            None => Err(format!(
                "Session {session_id} cleanup was aborted before end settled."
            )),
        }
    }))
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{scripted_client, scripted_session};
    use adam_client::transport::{ScriptedResponse, ScriptedTransport};
    use std::sync::Arc;

    #[tokio::test]
    async fn resets_each_distinct_session_once() {
        let transport = Arc::new(ScriptedTransport::with_handler(|request| {
            let id = url::Url::parse(&request.url)
                .unwrap()
                .path_segments()
                .unwrap()
                .nth(3)
                .unwrap()
                .to_owned();
            assert!(request.url.ends_with("/end"));
            ScriptedResponse::json(
                200,
                serde_json::json!({ "ok": true, "status": "reset", "previousSessionId":id }),
            )
        }));
        let client = scripted_client(transport.clone());
        let a = scripted_session(&client, "session-a");
        let a_again = scripted_session(&client, "session-a");
        let b = scripted_session(&client, "session-b");

        let results = cleanup_eval_sessions(&[a, a_again, b], &EvalSignal::never()).await;
        assert_eq!(results.len(), 2, "the duplicate root settles once");
        assert!(results.iter().all(Result::is_ok), "{results:?}");
        assert_eq!(transport.requests.lock().await.len(), 2);
    }

    #[tokio::test]
    async fn an_empty_list_settles_nothing() {
        assert!(
            cleanup_eval_sessions(&[], &EvalSignal::never())
                .await
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_failing_reset_is_reported_not_raised() {
        let transport = Arc::new(ScriptedTransport::with_handler(|_| {
            ScriptedResponse::text(500, "boom")
        }));
        let client = scripted_client(transport);
        let session = scripted_session(&client, "session-a");
        let results = cleanup_eval_sessions(&[session], &EvalSignal::never()).await;
        assert_eq!(results.len(), 1);
        assert!(results[0].is_err());
    }
}
