//! Stop waiting at the eval deadline even if a provider ignores cancellation (`evals/abort.ts`).

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use adam_client::cancel::CancelSignal;
use adam_definitions::context::CancelToken;

/// The eval timeout signal handed to `t.signal` (eve's `AbortSignal`).
///
/// It fans out to both cancellation primitives adam uses: [`CancelSignal`] for the HTTP client
/// and [`CancelToken`] for model calls, so aborting the eval aborts everything the eval
/// started. A [`EvalSignal::never`] signal is the `new AbortController().signal` eve creates
/// when an eval declares no timeout: it can never fire.
#[derive(Clone, Debug, Default)]
pub struct EvalSignal {
    inner: Option<Arc<EvalSignalInner>>,
}

#[derive(Debug)]
struct EvalSignalInner {
    signal: CancelSignal,
    token: CancelToken,
}

impl EvalSignal {
    /// A signal that never aborts.
    pub fn never() -> Self {
        Self { inner: None }
    }

    /// A fresh, abortable signal.
    pub fn new() -> Self {
        Self {
            inner: Some(Arc::new(EvalSignalInner {
                signal: CancelSignal::new(),
                token: CancelToken::new(),
            })),
        }
    }

    /// A signal that aborts after `duration` (eve's `AbortSignal.timeout(ms)`).
    pub fn timeout(duration: Duration) -> Self {
        let signal = Self::new();
        let timer = signal.clone();
        tokio::spawn(async move {
            tokio::time::sleep(duration).await;
            timer.abort();
        });
        signal
    }

    /// Aborts the signal. Idempotent; a `never` signal ignores it.
    pub fn abort(&self) {
        if let Some(inner) = &self.inner {
            inner.signal.cancel();
            inner.token.cancel();
        }
    }

    pub fn aborted(&self) -> bool {
        self.inner
            .as_ref()
            .is_some_and(|inner| inner.signal.is_cancelled())
    }

    /// The client-facing cancel signal for requests made under this eval's deadline.
    pub fn cancel_signal(&self) -> Option<CancelSignal> {
        self.inner.as_ref().map(|inner| inner.signal.clone())
    }

    /// The model-facing cancel token for judge calls made under this eval's deadline.
    pub fn cancel_token(&self) -> Option<CancelToken> {
        self.inner.as_ref().map(|inner| inner.token.clone())
    }

    /// Resolves once the signal aborts; never resolves for a `never` signal.
    pub async fn aborted_future(&self) {
        match &self.inner {
            None => std::future::pending().await,
            Some(inner) => inner.signal.cancelled().await,
        }
    }
}

/// Races `task` against `signal`, returning `None` once the signal fires.
///
/// eve rejects with the signal's `reason`; adam's cancellation carries no reason value, so the
/// abort case is `None` and the caller turns it into the timeout diagnostic.
pub async fn run_until_aborted<T>(task: impl Future<Output = T>, signal: &EvalSignal) -> Option<T> {
    if signal.inner.is_none() {
        return Some(task.await);
    }
    if signal.aborted() {
        return None;
    }
    tokio::select! {
        biased;
        () = signal.aborted_future() => None,
        value = task => Some(value),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn resolves_the_task_when_the_signal_never_fires() {
        let signal = EvalSignal::never();
        assert_eq!(run_until_aborted(async { 7 }, &signal).await, Some(7));
    }

    #[tokio::test]
    async fn rejects_with_the_abort_reason_once_aborted() {
        let signal = EvalSignal::new();
        signal.abort();
        assert_eq!(run_until_aborted(async { 7 }, &signal).await, None);
    }

    #[tokio::test]
    async fn aborts_a_pending_task_when_the_signal_fires() {
        let signal = EvalSignal::new();
        let fired = signal.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            fired.abort();
        });
        assert_eq!(
            run_until_aborted(std::future::pending::<i32>(), &signal).await,
            None
        );
        assert!(signal.aborted());
    }

    #[tokio::test]
    async fn fans_out_to_both_cancellation_primitives() {
        let signal = EvalSignal::new();
        let client = signal.cancel_signal().expect("client signal");
        let model = signal.cancel_token().expect("model token");
        signal.abort();
        assert!(client.is_cancelled());
        assert!(model.is_cancelled());
    }
}

/// Ports of eve `evals/abort.test.ts` ("eval cancellation"). eve rejects with the signal's
/// reason; adam's abort outcome is `None` (see [`run_until_aborted`]).
#[cfg(test)]
mod eve_ports {
    use super::*;

    #[tokio::test]
    async fn rejects_an_already_aborted_signal_even_when_the_task_is_settled() {
        let signal = EvalSignal::new();
        signal.abort();
        assert_eq!(
            run_until_aborted(std::future::ready(1), &signal).await,
            None
        );
    }

    #[tokio::test]
    async fn observes_task_failures_when_cancellation_has_already_occurred() {
        let signal = EvalSignal::new();
        signal.abort();
        let failed: std::future::Ready<Result<i32, String>> =
            std::future::ready(Err("Task failed".into()));
        assert_eq!(run_until_aborted(failed, &signal).await, None);
    }
}
