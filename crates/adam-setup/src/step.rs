//! The setup contract: one box, three faces (eve `setup/step.ts`).

use std::any::Any;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;

use crate::{SetupError, SetupResult};

/// Where a box streams progress and command output during
/// [`SetupBox::perform`].
pub trait OutputSink: Send + Sync {
    fn write(&self, line: &str);
}

/// A sink that drops everything.
#[derive(Debug, Default, Clone, Copy)]
pub struct NullSink;

impl OutputSink for NullSink {
    fn write(&self, _line: &str) {}
}

/// A sink that records every line, for tests.
#[derive(Debug, Default)]
pub struct RecordingSink(std::sync::Mutex<Vec<String>>);

impl RecordingSink {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn lines(&self) -> Vec<String> {
        self.0.lock().map(|guard| guard.clone()).unwrap_or_default()
    }
}

impl OutputSink for RecordingSink {
    fn write(&self, line: &str) {
        if let Ok(mut guard) = self.0.lock() {
            guard.push(line.to_string());
        }
    }
}

/// A sink that writes to stdout.
#[derive(Debug, Default, Clone, Copy)]
pub struct StdoutSink;

impl OutputSink for StdoutSink {
    fn write(&self, line: &str) {
        println!("{line}");
    }
}

/// Parent-flow cancellation, eve's `AbortSignal`.
#[derive(Debug, Clone, Default)]
pub struct Signal {
    flag: Option<Arc<AtomicBool>>,
}

/// The write half of a [`Signal`].
#[derive(Debug, Clone)]
pub struct Aborter(Arc<AtomicBool>);

impl Aborter {
    /// Cancels the active gather/perform operation and prevents later boxes
    /// from starting.
    pub fn abort(&self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl Signal {
    /// A signal that is never aborted.
    pub fn none() -> Self {
        Self::default()
    }

    /// A fresh signal paired with its aborter.
    pub fn new() -> (Self, Aborter) {
        let flag = Arc::new(AtomicBool::new(false));
        (
            Self {
                flag: Some(Arc::clone(&flag)),
            },
            Aborter(flag),
        )
    }

    pub fn aborted(&self) -> bool {
        self.flag
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::SeqCst))
    }

    /// Fails with [`SetupError::Cancelled`] when the signal has been aborted.
    pub fn throw_if_aborted(&self) -> SetupResult<()> {
        if self.aborted() {
            return Err(SetupError::Cancelled);
        }
        Ok(())
    }
}

/// The mode-agnostic face: resolve the input, asking through the box's asker.
pub struct GatherCtx<'a, State, Input> {
    pub state: &'a State,
    /// The prior input, when a retryable failure is re-gathering this box.
    pub initial: Option<Input>,
    pub signal: &'a Signal,
}

/// The only side-effecting face.
pub struct PerformCtx<'a, State, Input> {
    pub state: &'a State,
    pub input: &'a Input,
    pub sink: &'a dyn OutputSink,
    pub signal: &'a Signal,
}

/// A unit of work reusable by programmatic setup and channel-management flows.
///
/// Every box has ONE gather for every mode: it asks its questions through an
/// injected [`crate::ask::Asker`], whose composed stack decides how each
/// question resolves; a user cancel propagates as [`SetupError::Cancelled`] for
/// the runner to fold. `perform` owns the side effects once and `apply` records
/// the result once, so interactive and headless execution cannot drift.
///
/// `Input` is what a user/preset chooses; `Payload` is what `perform` actually
/// did (which may differ from what was requested, e.g. a skipped channel).
#[async_trait]
pub trait SetupBox<State, Input, Payload>: Send + Sync
where
    State: Send + Sync,
    Input: Send + Sync,
    Payload: Send + Sync,
{
    fn id(&self) -> &str;

    /// Skip the box when its work does not apply to the current state.
    fn should_run(&self, state: &State) -> bool {
        let _ = state;
        true
    }

    /// One-line status for a menu-driven runner (unused by the linear wizard).
    fn summary(&self, state: &State) -> Option<String> {
        let _ = state;
        None
    }

    /// Mode-agnostic face: resolve the input, asking through the box's asker.
    async fn gather(&self, ctx: GatherCtx<'_, State, Input>) -> SetupResult<Input>;

    /// The only side-effecting step. Must be idempotent: detect current files,
    /// link state, and connectors before mutating, so a rerun converges.
    async fn perform(&self, ctx: PerformCtx<'_, State, Input>) -> SetupResult<Payload>;

    /// The only in-memory state transition. Pure: no I/O.
    fn apply(&self, state: State, payload: Payload) -> State;
}

/// A type-erased box value carried between a box's faces.
pub type BoxedAny = Box<dyn Any + Send + Sync>;

/// The boxes a runner composes are heterogeneous in their `Input`/`Payload`.
/// Erasing both keeps composition possible while input still flows
/// gather -> perform and payload perform -> apply within one box.
#[async_trait]
pub trait AnySetupBox<State>: Send + Sync
where
    State: Send + Sync,
{
    fn id(&self) -> &str;
    fn should_run(&self, state: &State) -> bool;
    fn summary(&self, state: &State) -> Option<String>;
    async fn gather_erased(
        &self,
        state: &State,
        initial: Option<&BoxedAny>,
        signal: &Signal,
    ) -> SetupResult<BoxedAny>;
    async fn perform_erased(
        &self,
        state: &State,
        input: &BoxedAny,
        sink: &dyn OutputSink,
        signal: &Signal,
    ) -> SetupResult<BoxedAny>;
    fn apply_erased(&self, state: State, payload: BoxedAny) -> SetupResult<State>;
}

/// A zero-sized marker recording the type parameters [`Erased`] erases, without owning them.
type ErasedMarker<State, Input, Payload> = PhantomData<fn() -> (State, Input, Payload)>;

/// The erasure wrapper produced by [`erase`].
pub struct Erased<B, State, Input, Payload> {
    inner: B,
    marker: ErasedMarker<State, Input, Payload>,
}

/// Erases a fully-typed box so a runner can compose it with others.
pub fn erase<State, Input, Payload, B>(inner: B) -> Arc<dyn AnySetupBox<State>>
where
    B: SetupBox<State, Input, Payload> + 'static,
    State: Send + Sync + 'static,
    Input: Clone + Send + Sync + 'static,
    Payload: Send + Sync + 'static,
{
    Arc::new(Erased {
        inner,
        marker: PhantomData,
    })
}

fn downcast<'a, T: 'static>(value: &'a BoxedAny, id: &str, role: &str) -> SetupResult<&'a T> {
    value.downcast_ref::<T>().ok_or_else(|| {
        SetupError::message(format!("Setup box \"{id}\" received a mistyped {role}."))
    })
}

#[async_trait]
impl<B, State, Input, Payload> AnySetupBox<State> for Erased<B, State, Input, Payload>
where
    B: SetupBox<State, Input, Payload> + 'static,
    State: Send + Sync + 'static,
    Input: Clone + Send + Sync + 'static,
    Payload: Send + Sync + 'static,
{
    fn id(&self) -> &str {
        self.inner.id()
    }

    fn should_run(&self, state: &State) -> bool {
        self.inner.should_run(state)
    }

    fn summary(&self, state: &State) -> Option<String> {
        self.inner.summary(state)
    }

    async fn gather_erased(
        &self,
        state: &State,
        initial: Option<&BoxedAny>,
        signal: &Signal,
    ) -> SetupResult<BoxedAny> {
        let initial = match initial {
            Some(value) => Some(downcast::<Input>(value, self.inner.id(), "input")?.clone()),
            None => None,
        };
        let input = self
            .inner
            .gather(GatherCtx {
                state,
                initial,
                signal,
            })
            .await?;
        Ok(Box::new(input))
    }

    async fn perform_erased(
        &self,
        state: &State,
        input: &BoxedAny,
        sink: &dyn OutputSink,
        signal: &Signal,
    ) -> SetupResult<BoxedAny> {
        let input = downcast::<Input>(input, self.inner.id(), "input")?;
        let payload = self
            .inner
            .perform(PerformCtx {
                state,
                input,
                sink,
                signal,
            })
            .await?;
        Ok(Box::new(payload))
    }

    fn apply_erased(&self, state: State, payload: BoxedAny) -> SetupResult<State> {
        let payload = payload.downcast::<Payload>().map_err(|_| {
            SetupError::message(format!(
                "Setup box \"{}\" received a mistyped payload.",
                self.inner.id()
            ))
        })?;
        Ok(self.inner.apply(state, *payload))
    }
}
