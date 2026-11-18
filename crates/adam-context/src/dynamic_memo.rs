//! Evaluation-owned JSON memo storage. Only a successful evaluator publishes its used set.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use adam_definitions::dynamic::{DynamicMemo, DynamicMemoAccess, MemoOccurrence, MemoProducer};
use adam_definitions::{BoxError, BoxFuture, CancelToken};
use adam_protocol::JsonValue;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};

pub type MemoValues = BTreeMap<String, JsonValue>;
pub const MEMO_KEY_BYTES: usize = 64 * 1024;
pub const MEMO_RESULT_BYTES: usize = 1024 * 1024;
pub const MEMO_EVALUATION_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemoMode {
    Evaluate,
    Restore,
}

#[derive(Default)]
struct Evaluation {
    closed: bool,
    pending: usize,
    seen: BTreeSet<String>,
    used: MemoValues,
}
struct Access {
    session_id: String,
    scope: String,
    kept: MemoValues,
    mode: MemoMode,
    abort: CancelToken,
    evaluation: Mutex<Evaluation>,
}

/// The runtime owns this guard; closing it invalidates every authored clone of its memo handle.
pub struct MemoRun {
    access: Arc<Access>,
}
impl MemoRun {
    pub fn open(
        session_id: String,
        scope: String,
        kept: MemoValues,
        mode: MemoMode,
        abort: CancelToken,
    ) -> Self {
        Self {
            access: Arc::new(Access {
                session_id,
                scope,
                kept,
                mode,
                abort,
                evaluation: Mutex::new(Evaluation::default()),
            }),
        }
    }
    pub fn memo(&self) -> DynamicMemo {
        DynamicMemo::new(self.access.clone())
    }
    /// Closes before publishing; pending detached producers cannot change the committed memo set.
    pub fn finish(&self) -> Result<MemoValues, BoxError> {
        let mut state = self.access.evaluation.lock();
        state.closed = true;
        if self.access.abort.is_cancelled() {
            return Err("Dynamic memo evaluation was cancelled.".into());
        }
        if state.pending != 0 {
            return Err("Dynamic evaluation returned before every memo completed.".into());
        }
        Ok(state.used.clone())
    }
    pub fn close(&self) {
        self.access.evaluation.lock().closed = true;
    }
}
impl Drop for MemoRun {
    fn drop(&mut self) {
        self.close();
    }
}

thread_local! { static PRODUCERS: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) }; }
struct ProducerScope;
impl ProducerScope {
    fn enter(token: usize) -> Self {
        PRODUCERS.with(|stack| stack.borrow_mut().push(token));
        Self
    }
}
impl Drop for ProducerScope {
    fn drop(&mut self) {
        PRODUCERS.with(|stack| {
            stack.borrow_mut().pop();
        });
    }
}
struct Producing {
    token: usize,
    future: BoxFuture<'static, Result<JsonValue, BoxError>>,
}
impl Future for Producing {
    type Output = Result<JsonValue, BoxError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let _scope = ProducerScope::enter(self.token);
        self.future.as_mut().poll(cx)
    }
}

pub(crate) fn canonical(value: &JsonValue) -> String {
    match value {
        JsonValue::Array(values) => format!(
            "[{}]",
            values.iter().map(canonical).collect::<Vec<_>>().join(",")
        ),
        JsonValue::Object(values) => {
            let sorted: BTreeMap<_, _> = values.iter().collect();
            format!(
                "{{{}}}",
                sorted
                    .into_iter()
                    .map(|(key, value)| format!(
                        "{}:{}",
                        serde_json::to_string(key).expect("JSON key"),
                        canonical(value)
                    ))
                    .collect::<Vec<_>>()
                    .join(",")
            )
        }
        _ => value.to_string(),
    }
}
fn key_digest(key: &JsonValue) -> Result<String, BoxError> {
    let json = canonical(key);
    if json.len() > MEMO_KEY_BYTES {
        return Err("Dynamic memo key exceeds 64 KiB.".into());
    }
    Ok(format!("{:x}", Sha256::digest(json.as_bytes())))
}
fn use_value(
    state: &mut Evaluation,
    digest: String,
    value: JsonValue,
) -> Result<JsonValue, BoxError> {
    if state.closed {
        return Err("Dynamic memo used after its evaluation settled.".into());
    }
    let result_size = serde_json::to_vec(&value)?.len();
    if result_size > MEMO_RESULT_BYTES {
        return Err("Dynamic memo result exceeds 1 MiB.".into());
    }
    let mut next = state.used.clone();
    next.insert(digest, value.clone());
    if serde_json::to_vec(&next)?.len() > MEMO_EVALUATION_BYTES {
        return Err("Dynamic evaluation memos exceed 4 MiB.".into());
    }
    state.used = next;
    Ok(value)
}
impl DynamicMemoAccess for Access {
    fn get_or_init(
        &self,
        key: JsonValue,
        producer: MemoProducer,
    ) -> BoxFuture<'_, Result<JsonValue, BoxError>> {
        Box::pin(async move {
            let token = self as *const Self as usize;
            if PRODUCERS.with(|stack| stack.borrow().contains(&token)) {
                return Err("Dynamic memos cannot nest.".into());
            }
            if self.abort.is_cancelled() {
                return Err("Dynamic memo evaluation was cancelled.".into());
            }
            let digest = key_digest(&key)?;
            {
                let mut state = self.evaluation.lock();
                if state.closed {
                    return Err("Dynamic memo used after its evaluation settled.".into());
                }
                if !state.seen.insert(digest.clone()) {
                    return Err("Dynamic evaluation used the same memo key twice.".into());
                }
                if let Some(value) = self.kept.get(&digest) {
                    return use_value(&mut state, digest, value.clone());
                }
                if self.mode == MemoMode::Restore {
                    return Err("Remote child credentials requested a memo absent from its opening binding.".into());
                }
                state.pending += 1;
            }
            let occurrence = MemoOccurrence {
                idempotency_key: format!("{}:{}:memo:{}", self.session_id, self.scope, digest),
                abort: self.abort.clone(),
            };
            // Enter for synchronous producer construction as well as every future poll.
            let future = {
                let _scope = ProducerScope::enter(token);
                producer(occurrence)
            };
            let result = Producing { token, future }.await;
            let mut state = self.evaluation.lock();
            state.pending -= 1;
            if self.abort.is_cancelled() {
                return Err("Dynamic memo evaluation was cancelled.".into());
            }
            use_value(&mut state, digest, result?)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::executor::block_on;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};
    fn run(kept: MemoValues, mode: MemoMode) -> MemoRun {
        MemoRun::open(
            "session".into(),
            "source:tools".into(),
            kept,
            mode,
            CancelToken::new(),
        )
    }
    #[test]
    fn canonical_reuse_restoration_and_closed_handles_do_not_run_producers() {
        block_on(async {
            let before = run(MemoValues::new(), MemoMode::Evaluate);
            let observed = before
                .memo()
                .get_or_init(json!({"b":2,"a":1}), |_| async {
                    Ok(json!({"tenant":"a"}))
                })
                .await
                .unwrap();
            assert_eq!(observed, json!({"tenant":"a"}));
            let kept = before.finish().unwrap();
            let calls = Arc::new(AtomicUsize::new(0));
            let restore = run(kept, MemoMode::Restore);
            let c = calls.clone();
            assert_eq!(
                restore
                    .memo()
                    .get_or_init(json!({"a":1,"b":2}), move |_| async move {
                        c.fetch_add(1, Ordering::SeqCst);
                        Ok(JsonValue::Null)
                    })
                    .await
                    .unwrap(),
                observed
            );
            assert!(
                restore
                    .memo()
                    .get_or_init(json!("new"), |_| async { panic!("restore producer") })
                    .await
                    .is_err()
            );
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            restore.finish().unwrap();
            assert!(
                restore
                    .memo()
                    .get_or_init(json!("late"), |_| async { panic!("late producer") })
                    .await
                    .is_err()
            );
        });
    }
    #[test]
    fn duplicate_nesting_and_key_result_limits_fail() {
        block_on(async {
            let eval = run(MemoValues::new(), MemoMode::Evaluate);
            let memo = eval.memo();
            let inner = memo.clone();
            assert!(
                memo.get_or_init(json!("outer"), move |_| async move {
                    inner
                        .get_or_init(json!("inner"), |_| async { Ok(JsonValue::Null) })
                        .await
                })
                .await
                .is_err()
            );
            assert!(
                memo.get_or_init(json!("outer"), |_| async { panic!("duplicate producer") })
                    .await
                    .is_err()
            );
            assert!(
                memo.get_or_init(json!("x".repeat(MEMO_KEY_BYTES)), |_| async {
                    panic!("large key")
                })
                .await
                .is_err()
            );
            assert!(
                memo.get_or_init(json!("large"), |_| async {
                    Ok(json!("x".repeat(MEMO_RESULT_BYTES)))
                })
                .await
                .is_err()
            );
        });
    }
    #[test]
    fn only_used_results_survive_and_occurrence_identity_is_stable() {
        block_on(async {
            let first = run(MemoValues::new(), MemoMode::Evaluate);
            let key = json!(["tenant", "a"]);
            let id = first
                .memo()
                .get_or_init(key.clone(), |o| async move { Ok(json!(o.idempotency_key)) })
                .await
                .unwrap();
            first
                .memo()
                .get_or_init(json!("unused-later"), |_| async { Ok(json!(2)) })
                .await
                .unwrap();
            let second = run(first.finish().unwrap(), MemoMode::Evaluate);
            assert_eq!(
                second
                    .memo()
                    .get_or_init(key.clone(), |_| async { panic!("cached") })
                    .await
                    .unwrap(),
                id
            );
            assert_eq!(second.finish().unwrap().len(), 1);
            let new_deployment = run(MemoValues::new(), MemoMode::Evaluate);
            assert_eq!(
                new_deployment
                    .memo()
                    .get_or_init(key, |o| async move { Ok(json!(o.idempotency_key)) })
                    .await
                    .unwrap(),
                id
            );
        });
    }
}
