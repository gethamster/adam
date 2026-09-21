//! The two runners over a set of boxes (eve `setup/runner.ts`).

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::step::{AnySetupBox, BoxedAny, OutputSink, Signal};
use crate::{SetupError, SetupResult};

/// Outcome of an interactive run over a set of boxes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunResult<State> {
    Done { state: State },
    Cancelled,
}

impl<State> RunResult<State> {
    pub fn state(self) -> Option<State> {
        match self {
            Self::Done { state } => Some(state),
            Self::Cancelled => None,
        }
    }

    pub fn is_cancelled(&self) -> bool {
        matches!(self, Self::Cancelled)
    }
}

/// Builds the read-only view handed to `should_run`, the gather faces, and
/// `perform`. eve deep-freezes the state here; Rust's `&State` already makes
/// the guarantee, so this hook exists for flows that want a redacted or
/// projected view.
pub type Snapshot<State> = Arc<dyn Fn(&State) -> State + Send + Sync>;

/// Options shared by both runners.
pub struct RunnerOptions<State> {
    pub snapshot: Option<Snapshot<State>>,
    /// Cancels the active gather/perform operation and prevents later boxes
    /// from starting.
    pub signal: Signal,
}

impl<State> Default for RunnerOptions<State> {
    fn default() -> Self {
        Self {
            snapshot: None,
            signal: Signal::none(),
        }
    }
}

impl<State> RunnerOptions<State> {
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with_signal(mut self, signal: Signal) -> Self {
        self.signal = signal;
        self
    }

    #[must_use]
    pub fn with_snapshot(mut self, snapshot: Snapshot<State>) -> Self {
        self.snapshot = Some(snapshot);
        self
    }
}

fn is_cancellation(error: &SetupError, signal: &Signal) -> bool {
    error.is_cancellation() || signal.aborted()
}

/// Linear interactive runner: walk the boxes in order, prompting for each. A
/// box whose `perform` fails with [`SetupError::Retryable`] is re-gathered with
/// the prior input as the default; a cancel ends the whole run. There is no
/// back navigation: side effects are not undone by restoring in-memory state.
pub async fn run_interactive<State>(
    boxes: &[Arc<dyn AnySetupBox<State>>],
    initial_state: State,
    sink: &dyn OutputSink,
    options: &RunnerOptions<State>,
) -> SetupResult<RunResult<State>>
where
    State: Send + Sync + 'static,
{
    let mut state = initial_state;
    let mut prior_input: BTreeMap<String, BoxedAny> = BTreeMap::new();

    for setup_box in boxes {
        if let Err(error) = options.signal.throw_if_aborted() {
            return fold(error, &options.signal);
        }
        {
            let view = snapshot(&state, options);
            if !setup_box.should_run(view.as_ref().unwrap_or(&state)) {
                continue;
            }
        }

        loop {
            // The borrow of `state` ends with this block, so `apply` below can
            // consume it.
            let step = {
                let view = snapshot(&state, options);
                let seen = view.as_ref().unwrap_or(&state);
                // A box signals a cancel by letting `SetupError::Cancelled`
                // propagate; `fold` turns it into a cancelled run.
                let input = match setup_box
                    .gather_erased(seen, prior_input.get(setup_box.id()), &options.signal)
                    .await
                {
                    Ok(input) => input,
                    Err(error) => return fold(error, &options.signal),
                };
                if let Err(error) = options.signal.throw_if_aborted() {
                    return fold(error, &options.signal);
                }
                let outcome = setup_box
                    .perform_erased(seen, &input, sink, &options.signal)
                    .await;
                (input, outcome)
            };
            let (input, outcome) = step;
            prior_input.insert(setup_box.id().to_string(), input);
            match outcome {
                Ok(payload) => {
                    if let Err(error) = options.signal.throw_if_aborted() {
                        return fold(error, &options.signal);
                    }
                    state = setup_box.apply_erased(state, payload)?;
                    break;
                }
                Err(error) => {
                    if !error.is_retryable() {
                        return fold(error, &options.signal);
                    }
                    sink.write(&error.to_string());
                }
            }
        }
    }

    Ok(RunResult::Done { state })
}

/// Non-interactive runner: derive each box's input from its options and apply
/// it. No retry loop and no prompts; a box that cannot proceed without a human
/// is expected to fail from its gather (a headless-based asker refuses required
/// questions with [`SetupError::InteractionRequired`]) or from `perform`.
pub async fn run_headless<State>(
    boxes: &[Arc<dyn AnySetupBox<State>>],
    initial_state: State,
    sink: &dyn OutputSink,
    options: &RunnerOptions<State>,
) -> SetupResult<State>
where
    State: Send + Sync + 'static,
{
    let mut state = initial_state;

    for setup_box in boxes {
        options.signal.throw_if_aborted()?;
        let payload = {
            let view = snapshot(&state, options);
            let seen = view.as_ref().unwrap_or(&state);
            if !setup_box.should_run(seen) {
                continue;
            }
            let input = setup_box.gather_erased(seen, None, &options.signal).await?;
            options.signal.throw_if_aborted()?;
            let payload = setup_box
                .perform_erased(seen, &input, sink, &options.signal)
                .await?;
            options.signal.throw_if_aborted()?;
            payload
        };
        state = setup_box.apply_erased(state, payload)?;
    }

    Ok(state)
}

fn snapshot<State>(state: &State, options: &RunnerOptions<State>) -> Option<State> {
    options.snapshot.as_ref().map(|snapshot| snapshot(state))
}

fn fold<State>(error: SetupError, signal: &Signal) -> SetupResult<RunResult<State>> {
    if is_cancellation(&error, signal) {
        return Ok(RunResult::Cancelled);
    }
    Err(error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::step::{
        AnySetupBox, GatherCtx, NullSink, PerformCtx, RecordingSink, SetupBox, erase,
    };
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug, Clone, Default, PartialEq, Eq)]
    struct TestState {
        log: Vec<String>,
    }

    /// How a scripted box behaves, standing in for eve's `Partial<SetupBox>`
    /// overrides.
    #[derive(Default)]
    struct Behavior {
        cancel_on_gather: bool,
        fail_on_perform: Option<String>,
        /// Fails with a retryable error on the first attempt only.
        retry_once: bool,
        should_run: Option<bool>,
        /// Echoes the prior input back as the gathered value.
        echo_initial: bool,
    }

    struct TestBox {
        id: String,
        behavior: Behavior,
        attempts: AtomicUsize,
        gathers: AtomicUsize,
        performs: AtomicUsize,
        applies: AtomicUsize,
        seen_initial: Mutex<Vec<Option<String>>>,
    }

    impl TestBox {
        fn new(id: &str) -> Self {
            Self::with(id, Behavior::default())
        }

        fn with(id: &str, behavior: Behavior) -> Self {
            Self {
                id: id.to_string(),
                behavior,
                attempts: AtomicUsize::new(0),
                gathers: AtomicUsize::new(0),
                performs: AtomicUsize::new(0),
                applies: AtomicUsize::new(0),
                seen_initial: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait::async_trait]
    impl SetupBox<TestState, String, String> for std::sync::Arc<TestBox> {
        fn id(&self) -> &str {
            &self.id
        }

        fn should_run(&self, _state: &TestState) -> bool {
            self.behavior.should_run.unwrap_or(true)
        }

        async fn gather(&self, ctx: GatherCtx<'_, TestState, String>) -> SetupResult<String> {
            self.gathers.fetch_add(1, Ordering::SeqCst);
            self.seen_initial
                .lock()
                .expect("lock")
                .push(ctx.initial.clone());
            if self.behavior.cancel_on_gather {
                return Err(SetupError::Cancelled);
            }
            if self.behavior.echo_initial {
                return Ok(ctx.initial.clone().unwrap_or_else(|| "first".to_string()));
            }
            Ok(self.id.clone())
        }

        async fn perform(&self, ctx: PerformCtx<'_, TestState, String>) -> SetupResult<String> {
            self.performs.fetch_add(1, Ordering::SeqCst);
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
            if let Some(message) = &self.behavior.fail_on_perform {
                return Err(SetupError::message(message.clone()));
            }
            if self.behavior.retry_once && attempt == 0 {
                return Err(SetupError::Retryable("transient".to_string()));
            }
            Ok(format!("did:{}", ctx.input))
        }

        fn apply(&self, mut state: TestState, payload: String) -> TestState {
            self.applies.fetch_add(1, Ordering::SeqCst);
            state.log.push(payload);
            state
        }
    }

    fn boxed(inner: &std::sync::Arc<TestBox>) -> Arc<dyn AnySetupBox<TestState>> {
        erase(std::sync::Arc::clone(inner))
    }

    mod run_interactive {
        use super::*;

        #[tokio::test]
        async fn threads_state_through_gather_perform_apply_for_each_box() {
            let a = std::sync::Arc::new(TestBox::new("a"));
            let b = std::sync::Arc::new(TestBox::new("b"));
            let result = run_interactive(
                &[boxed(&a), boxed(&b)],
                TestState::default(),
                &NullSink,
                &RunnerOptions::default(),
            )
            .await
            .expect("run");
            assert_eq!(
                result,
                RunResult::Done {
                    state: TestState {
                        log: vec!["did:a".to_string(), "did:b".to_string()]
                    }
                }
            );
        }

        #[tokio::test]
        async fn stops_the_whole_run_on_cancel_without_applying() {
            let cancelling = std::sync::Arc::new(TestBox::with(
                "a",
                Behavior {
                    cancel_on_gather: true,
                    ..Behavior::default()
                },
            ));
            let second = std::sync::Arc::new(TestBox::new("b"));
            let result = run_interactive(
                &[boxed(&cancelling), boxed(&second)],
                TestState::default(),
                &NullSink,
                &RunnerOptions::default(),
            )
            .await
            .expect("run");
            assert_eq!(result, RunResult::Cancelled);
            assert_eq!(second.performs.load(Ordering::SeqCst), 0);
        }

        #[tokio::test]
        async fn waits_for_an_aborted_perform_to_unwind_without_applying_its_payload() {
            let (signal, aborter) = Signal::new();
            let cancellable = std::sync::Arc::new(TestBox::new("a"));
            aborter.abort();
            let result = run_interactive(
                &[boxed(&cancellable)],
                TestState::default(),
                &NullSink,
                &RunnerOptions::default().with_signal(signal),
            )
            .await
            .expect("run");
            assert_eq!(result, RunResult::Cancelled);
            assert_eq!(cancellable.applies.load(Ordering::SeqCst), 0);
        }

        #[tokio::test]
        async fn re_gathers_and_retries_when_perform_fails_retryably() {
            let flaky = std::sync::Arc::new(TestBox::with(
                "flaky",
                Behavior {
                    retry_once: true,
                    ..Behavior::default()
                },
            ));
            let result = run_interactive(
                &[boxed(&flaky)],
                TestState::default(),
                &NullSink,
                &RunnerOptions::default(),
            )
            .await
            .expect("run");
            assert_eq!(flaky.attempts.load(Ordering::SeqCst), 2);
            assert_eq!(flaky.gathers.load(Ordering::SeqCst), 2);
            assert_eq!(
                result,
                RunResult::Done {
                    state: TestState {
                        log: vec!["did:flaky".to_string()]
                    }
                }
            );
        }

        #[tokio::test]
        async fn writes_the_retry_reason_to_the_sink() {
            let flaky = std::sync::Arc::new(TestBox::with(
                "flaky",
                Behavior {
                    retry_once: true,
                    ..Behavior::default()
                },
            ));
            let sink = RecordingSink::new();
            run_interactive(
                &[boxed(&flaky)],
                TestState::default(),
                &sink,
                &RunnerOptions::default(),
            )
            .await
            .expect("run");
            assert_eq!(sink.lines(), vec!["transient".to_string()]);
        }

        #[tokio::test]
        async fn propagates_a_non_retryable_error() {
            let boom = std::sync::Arc::new(TestBox::with(
                "boom",
                Behavior {
                    fail_on_perform: Some("fatal".to_string()),
                    ..Behavior::default()
                },
            ));
            let error = run_interactive(
                &[boxed(&boom)],
                TestState::default(),
                &NullSink,
                &RunnerOptions::default(),
            )
            .await
            .expect_err("fatal");
            assert!(error.to_string().contains("fatal"));
        }

        #[tokio::test]
        async fn skips_a_box_whose_should_run_returns_false() {
            let skipped = std::sync::Arc::new(TestBox::with(
                "skip",
                Behavior {
                    should_run: Some(false),
                    ..Behavior::default()
                },
            ));
            let b = std::sync::Arc::new(TestBox::new("b"));
            let result = run_interactive(
                &[boxed(&skipped), boxed(&b)],
                TestState::default(),
                &NullSink,
                &RunnerOptions::default(),
            )
            .await
            .expect("run");
            assert_eq!(skipped.performs.load(Ordering::SeqCst), 0);
            assert_eq!(
                result,
                RunResult::Done {
                    state: TestState {
                        log: vec!["did:b".to_string()]
                    }
                }
            );
        }
    }

    mod run_headless {
        use super::*;

        #[tokio::test]
        async fn derives_input_from_presets_and_applies_each_box() {
            let a = std::sync::Arc::new(TestBox::new("a"));
            let b = std::sync::Arc::new(TestBox::new("b"));
            let state = run_headless(
                &[boxed(&a), boxed(&b)],
                TestState::default(),
                &NullSink,
                &RunnerOptions::default(),
            )
            .await
            .expect("run");
            assert_eq!(
                state,
                TestState {
                    log: vec!["did:a".to_string(), "did:b".to_string()]
                }
            );
        }

        #[tokio::test]
        async fn respects_should_run() {
            let a = std::sync::Arc::new(TestBox::with(
                "a",
                Behavior {
                    should_run: Some(false),
                    ..Behavior::default()
                },
            ));
            let b = std::sync::Arc::new(TestBox::new("b"));
            let state = run_headless(
                &[boxed(&a), boxed(&b)],
                TestState::default(),
                &NullSink,
                &RunnerOptions::default(),
            )
            .await
            .expect("run");
            assert_eq!(
                state,
                TestState {
                    log: vec!["did:b".to_string()]
                }
            );
        }

        #[tokio::test]
        async fn has_no_retry_loop() {
            let flaky = std::sync::Arc::new(TestBox::with(
                "flaky",
                Behavior {
                    retry_once: true,
                    ..Behavior::default()
                },
            ));
            let error = run_headless(
                &[boxed(&flaky)],
                TestState::default(),
                &NullSink,
                &RunnerOptions::default(),
            )
            .await
            .expect_err("retryable");
            assert!(error.is_retryable());
            assert_eq!(flaky.attempts.load(Ordering::SeqCst), 1);
        }
    }

    // The single-gather shape (see step.rs): both runners call the same
    // gather, so the runner-level differences shrink to cancel folding and the
    // retry loop.
    mod unified_boxes {
        use super::*;

        #[tokio::test]
        async fn runs_one_gather_face_through_both_runners() {
            let u = std::sync::Arc::new(TestBox::new("u"));
            let legacy = std::sync::Arc::new(TestBox::new("legacy"));
            let interactive = run_interactive(
                &[boxed(&u), boxed(&legacy)],
                TestState::default(),
                &NullSink,
                &RunnerOptions::default(),
            )
            .await
            .expect("run");
            assert_eq!(
                interactive,
                RunResult::Done {
                    state: TestState {
                        log: vec!["did:u".to_string(), "did:legacy".to_string()]
                    }
                }
            );

            let u = std::sync::Arc::new(TestBox::new("u"));
            let legacy = std::sync::Arc::new(TestBox::new("legacy"));
            let headless = run_headless(
                &[boxed(&u), boxed(&legacy)],
                TestState::default(),
                &NullSink,
                &RunnerOptions::default(),
            )
            .await
            .expect("run");
            assert_eq!(
                headless,
                TestState {
                    log: vec!["did:u".to_string(), "did:legacy".to_string()]
                }
            );
        }

        #[tokio::test]
        async fn folds_a_cancel_thrown_by_gather_into_a_cancelled_run() {
            let cancelling = std::sync::Arc::new(TestBox::with(
                "u",
                Behavior {
                    cancel_on_gather: true,
                    ..Behavior::default()
                },
            ));
            let after = std::sync::Arc::new(TestBox::new("after"));
            let result = run_interactive(
                &[boxed(&cancelling), boxed(&after)],
                TestState::default(),
                &NullSink,
                &RunnerOptions::default(),
            )
            .await
            .expect("run");
            assert_eq!(result, RunResult::Cancelled);
            assert_eq!(after.performs.load(Ordering::SeqCst), 0);
        }

        #[tokio::test]
        async fn re_gathers_with_the_prior_input_on_a_retryable_error() {
            let flaky = std::sync::Arc::new(TestBox::with(
                "flaky",
                Behavior {
                    retry_once: true,
                    echo_initial: true,
                    ..Behavior::default()
                },
            ));
            let result = run_interactive(
                &[boxed(&flaky)],
                TestState::default(),
                &NullSink,
                &RunnerOptions::default(),
            )
            .await
            .expect("run");
            assert_eq!(flaky.attempts.load(Ordering::SeqCst), 2);
            assert_eq!(flaky.gathers.load(Ordering::SeqCst), 2);
            assert_eq!(
                flaky.seen_initial.lock().expect("lock").clone(),
                vec![None, Some("first".to_string())]
            );
            assert_eq!(
                result,
                RunResult::Done {
                    state: TestState {
                        log: vec!["did:first".to_string()]
                    }
                }
            );
        }
    }
}
