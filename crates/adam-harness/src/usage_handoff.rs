//! Native usage collected across all Harness calls in one durable Session step attempt.
//!
//! This is a pending data handoff, not an accumulator or authority restored from JSON. The
//! Session owner supplies persistence; ordinary Harness calls without that scope are unchanged.
use std::future::Future;
use std::sync::Arc;

use adam_context::keys::{
    MemoryCompactionIdentity, MemoryCompactionOpeningInput, OpenMemoryCompaction,
};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};

use crate::attempt_usage::AttemptUsage;
use crate::turn_tag_state::{SessionUsageWindow, TokenUsageDelta};
use crate::{HarnessError, HarnessResult};

/// An actual location in the gate input, before canonicalization or answer removal.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SessionDeliveryCarrierSelection {
    PlainResponse { index: usize },
    AttributedResponse { index: usize },
    Message,
    ApprovalCandidate { candidate_id: String },
}

/// Source-owned answer dispositions; admission is distinct from a completed resolution.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SessionDeliveryDecisionOutcome {
    InputResolved {
        outcome: adam_protocol::InputResolutionOutcome,
    },
    ApprovalAdmitted {
        candidate_id: Option<String>,
    },
    ApprovalSettled {
        outcome: crate::approval_candidates::ApprovalSettlementOutcome,
        candidate_id: Option<String>,
    },
    Refused {
        reason: String,
    },
    Ignored {
        reason: String,
    },
}

/// A native gate observation. Session validates its selector and completed source output.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SessionDeliveryDecision {
    pub carrier: SessionDeliveryCarrierSelection,
    pub selector: Option<adam_protocol::SessionDeliveryCarrier>,
    pub request_id: String,
    pub response: Option<adam_protocol::InputResponse>,
    pub origin: Option<crate::pending_input_batches::PendingInputBatchEvent>,
    pub outcome: SessionDeliveryDecisionOutcome,
}

/// Public content retained by the actual adapter for one native ingress source.
/// This transient data cannot restore caller or publication authority from serialized input.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq)]
pub struct SessionDeliveryContent {
    pub source_event_id: String,
    pub payload_index: usize,
    pub parts: Vec<adam_protocol::MessageReceivedPart>,
    pub history: Option<Vec<adam_protocol::SessionHistoryMessage>>,
}

/// A completed maintenance operation observed before its native source step returns.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SessionMaintenanceDecision {
    pub kind: SessionMaintenanceKind,
    pub outcome: SessionMaintenanceOutcome,
}

/// Maintenance selected by the actual Harness configuration for this native step.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SessionMaintenanceKind {
    Clear,
    Compact,
}

/// The actual maintenance result, independent of the parked Session's continued usability.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SessionMaintenanceOutcome {
    Applied,
    Failed { code: String, message: String },
}

/// Original native provider introduction data; serialized copies confer no publication authority.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProviderCallSource {
    pub request: adam_protocol::RuntimeActionRequest,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

/// The actual native Session publisher that introduced a call, not a model-supplied identity.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProviderCallOwner {
    pub run_id: String,
    pub step_id: String,
    pub attempt: u32,
}

/// Runtime-only source descriptor minted and revalidated by the owning native Session sink.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq)]
pub struct ProviderCallDescriptor {
    source: ProviderCallSource,
    owner: ProviderCallOwner,
}

impl ProviderCallDescriptor {
    /// Constructs native data only. The sink must validate the actual owner and journal source.
    pub fn from_native(source: ProviderCallSource, owner: ProviderCallOwner) -> Self {
        Self { source, owner }
    }
    pub fn source(&self) -> &ProviderCallSource {
        &self.source
    }
    pub fn owner(&self) -> &ProviderCallOwner {
        &self.owner
    }
}

/// Runtime-only handle to one actual native physical publication, not its handler acknowledgement.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProviderCallCommit {
    pub owner: ProviderCallOwner,
    pub ordinal: u64,
    pub position: Option<u64>,
}

/// Lookup through a complete, validated native prefix. Missing ownership is never absence.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq)]
pub enum ProviderCallLookup {
    Unavailable,
    Absent,
    Pending(ProviderCallDescriptor),
    Settled(ProviderCallDescriptor),
}

/// Explicit tagged dispatch through the same Session adapter, physical writer and handler chain.
#[doc(hidden)]
pub type ProviderCallEmitFn = Arc<
    dyn Fn(
            Vec<ProviderCallDescriptor>,
            adam_protocol::StreamEventBody,
            Option<Vec<adam_protocol::ModelMessage>>,
        ) -> futures::future::BoxFuture<'static, HarnessResult<()>>
        + Send
        + Sync,
>;

/// The capture retains only a weak dispatch reference, avoiding a Session writer/capture cycle.
#[doc(hidden)]
pub type WeakProviderCallEmitFn = std::sync::Weak<
    dyn Fn(
            Vec<ProviderCallDescriptor>,
            adam_protocol::StreamEventBody,
            Option<Vec<adam_protocol::ModelMessage>>,
        ) -> futures::future::BoxFuture<'static, HarnessResult<()>>
        + Send
        + Sync,
>;

/// The native Session owner supplies this sink; ordinary Harness hosts have no sink.
/// Serialized decisions and selectors remain data until that owner validates their sources.
#[doc(hidden)]
pub trait SessionDeliveryDecisionSink: Send + Sync {
    /// Observes actual native admission before the provider effect; the opaque observation
    /// cannot be restored from model input, a public event, or serialized context.
    fn begin_model_attempt<'a>(
        &'a self,
        _observation: &'a AttemptUsage,
    ) -> futures::future::BoxFuture<'a, HarnessResult<()>> {
        Box::pin(async { Ok(()) })
    }
    /// Publishes an observed disposition before a later provider attempt can start.
    fn end_model_attempt<'a>(
        &'a self,
        _observation: &'a AttemptUsage,
    ) -> futures::future::BoxFuture<'a, HarnessResult<()>> {
        Box::pin(async { Ok(()) })
    }
    /// Only the owning modern Session installs the ordinary native call publisher.
    fn native_call_publication_enabled(&self) -> bool {
        false
    }
    /// Publishes only an opaque observation minted by the actual native tool runner.
    fn publish_native_call<'a>(
        &'a self,
        _observation: &'a crate::native_call_publication::NativeCallObservation,
    ) -> futures::future::BoxFuture<'a, HarnessResult<()>> {
        Box::pin(async { Ok(()) })
    }
    fn provider_call_owner(&self) -> Option<ProviderCallOwner> {
        None
    }
    fn mint_provider_call(
        &self,
        _source: ProviderCallSource,
    ) -> HarnessResult<ProviderCallDescriptor> {
        Err(HarnessError::message(
            "Native provider-call publication is unavailable.",
        ))
    }
    fn lookup_provider_call<'a>(
        &'a self,
        _call_id: &'a str,
        _parent_call_id: Option<&'a str>,
        _tool_name: &'a str,
    ) -> futures::future::BoxFuture<'a, HarnessResult<ProviderCallLookup>> {
        Box::pin(async { Ok(ProviderCallLookup::Unavailable) })
    }
    /// Only provably abandoned native attempts; accepted earlier pending calls are excluded.
    fn abandoned_provider_calls<'a>(
        &'a self,
    ) -> futures::future::BoxFuture<'a, HarnessResult<Vec<ProviderCallDescriptor>>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    /// Binds original source to the actual normalized write or explicit suppression.
    fn publish_call_event<'a>(
        &'a self,
        _descriptors: &'a [ProviderCallDescriptor],
        _original: &'a adam_protocol::StreamEventBody,
        _normalized: Option<&'a adam_protocol::StreamEvent>,
        _bytes: Option<bytes::Bytes>,
    ) -> futures::future::BoxFuture<'a, HarnessResult<Option<ProviderCallCommit>>> {
        Box::pin(async { Ok(None) })
    }
    /// Called only after the complete dispatch/handler chain acknowledged that publication.
    fn acknowledge_call_event<'a>(
        &'a self,
        _commit: ProviderCallCommit,
    ) -> futures::future::BoxFuture<'a, HarnessResult<()>> {
        Box::pin(async { Ok(()) })
    }
    fn bind_provider_call_emitter(&self, _emitter: WeakProviderCallEmitFn) -> HarnessResult<()> {
        Err(HarnessError::message(
            "Native provider-call publication is unavailable.",
        ))
    }
    fn emit_provider_call(
        &self,
        _descriptors: Vec<ProviderCallDescriptor>,
        _event: adam_protocol::StreamEventBody,
        _messages: Option<Vec<adam_protocol::ModelMessage>>,
    ) -> futures::future::BoxFuture<'static, HarnessResult<()>> {
        Box::pin(async {
            Err(HarnessError::message(
                "Native provider-call publication is unavailable.",
            ))
        })
    }
    /// Optional physical Session publication on this same actual per-step capture Arc.
    fn ensure_publication_live(&self) -> HarnessResult<()> {
        Ok(())
    }
    fn publish_normalized<'a>(
        &'a self,
        _event: &'a adam_protocol::StreamEvent,
        _bytes: bytes::Bytes,
    ) -> futures::future::BoxFuture<'a, HarnessResult<Option<u64>>> {
        Box::pin(async { Ok(None) })
    }
    fn record_skipped_delivery(
        &self,
        _source_event_id: &str,
        _payload_index: usize,
    ) -> HarnessResult<()> {
        Ok(())
    }

    /// Session commits consumption only for sources retained by the actual adapter pass.
    /// Source coordinates remain data and must belong to the immutable owning native step.
    fn consume_deliveries<'a>(
        &'a self,
        _content: &'a [SessionDeliveryContent],
    ) -> futures::future::BoxFuture<'a, HarnessResult<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Records the exact gate input and its actual disposition after existing admission gates.
    ///
    /// # Errors
    /// Returns the Session owner's validation or capture error.
    fn record(
        &self,
        input: &crate::types::StepInput,
        decision: SessionDeliveryDecision,
    ) -> HarnessResult<()>;

    /// Records maintenance only after its native operation and final callbacks complete.
    ///
    /// # Errors
    /// Returns the Session owner's validation or capture error.
    fn record_maintenance(&self, _decision: SessionMaintenanceDecision) -> HarnessResult<()> {
        Ok(())
    }
}

pub(crate) fn record_maintenance_decision(
    decision: SessionMaintenanceDecision,
) -> HarnessResult<()> {
    let sink = CURRENT
        .try_with(|capture| capture.delivery_decision_sink.clone())
        .ok()
        .flatten();
    match sink {
        Some(sink) => sink.record_maintenance(decision),
        None => Ok(()),
    }
}

pub(crate) fn record_delivery_decision(
    input: &crate::types::StepInput,
    carrier: SessionDeliveryCarrierSelection,
    request_id: &str,
    response: Option<&adam_protocol::InputResponse>,
    origin: Option<&crate::pending_input_batches::PendingInputBatchEvent>,
    outcome: SessionDeliveryDecisionOutcome,
) -> HarnessResult<()> {
    if !has_delivery_decision_sink() {
        return Ok(());
    }
    let selector = delivery_selector(input, &carrier)?;
    record_bound_delivery_decision(
        input,
        SessionDeliveryDecision {
            carrier,
            selector,
            request_id: request_id.into(),
            response: response.cloned(),
            origin: origin.cloned(),
            outcome,
        },
    )
}

pub(crate) fn has_delivery_decision_sink() -> bool {
    CURRENT
        .try_with(|capture| capture.delivery_decision_sink.is_some())
        .unwrap_or(false)
}

pub(crate) fn delivery_selector(
    input: &crate::types::StepInput,
    carrier: &SessionDeliveryCarrierSelection,
) -> HarnessResult<Option<adam_protocol::SessionDeliveryCarrier>> {
    Ok(match &input.session_delivery_carriers {
        None => None,
        Some(carriers) => {
            if carriers.plain_responses.len() != input.input_responses.iter().flatten().count()
                || carriers.attributed_responses.len()
                    != input.attributed_input_responses.iter().flatten().count()
                || (carriers.message.is_some() && input.message.is_none())
            {
                return Err(HarnessError::type_error(
                    "Native delivery carrier positions changed.",
                ));
            }
            match carrier {
                SessionDeliveryCarrierSelection::PlainResponse { index } => {
                    carriers.plain_responses.get(*index).cloned().flatten()
                }
                SessionDeliveryCarrierSelection::AttributedResponse { index } => {
                    carriers.attributed_responses.get(*index).cloned().flatten()
                }
                SessionDeliveryCarrierSelection::Message => carriers.message.clone(),
                SessionDeliveryCarrierSelection::ApprovalCandidate { .. } => None,
            }
        }
    })
}

pub(crate) fn record_bound_delivery_decision(
    input: &crate::types::StepInput,
    decision: SessionDeliveryDecision,
) -> HarnessResult<()> {
    let sink = CURRENT
        .try_with(|capture| capture.delivery_decision_sink.clone())
        .ok()
        .flatten();
    match sink {
        Some(sink) => sink.record(input, decision),
        None => Ok(()),
    }
}

/// Projects by actual positions rather than matching answer values or request identifiers.
pub(crate) fn project_delivery_carriers(
    input: &crate::types::StepInput,
    plain: &[usize],
    attributed: &[usize],
    message: bool,
) -> Option<Box<adam_protocol::SessionDeliveryCarriers>> {
    let carriers = input.session_delivery_carriers.as_ref()?;
    Some(Box::new(adam_protocol::SessionDeliveryCarriers {
        plain_responses: plain
            .iter()
            .map(|index| carriers.plain_responses.get(*index).cloned().flatten())
            .collect(),
        attributed_responses: attributed
            .iter()
            .map(|index| carriers.attributed_responses.get(*index).cloned().flatten())
            .collect(),
        message: message.then(|| carriers.message.clone()).flatten(),
    }))
}

/// Transfers the original message selector only when the existing resolver creates an answer.
pub(crate) fn promote_message_delivery_carrier(
    input: &mut crate::types::StepInput,
    attributed: bool,
) {
    if let Some(carriers) = &mut input.session_delivery_carriers {
        let selector = carriers.message.take();
        if attributed {
            carriers.attributed_responses.push(selector);
        } else {
            carriers.plain_responses.push(selector);
        }
    }
}

/// Bound reserved before a Model/Generate call, including calls with no observed receipt.
pub const MAX_CONTRIBUTIONS: usize = 128;
/// Native identity strings, never provider payloads, are the only variable-size fields.
pub const MAX_OWNER_BYTES: usize = 256;
/// Covers JSON's worst-case escaping of the bounded owners and all numeric dimensions.
pub const MAX_RECORD_BYTES: usize = 512 * 1024;

/// A value-only observation exported from a native collector; no constructor accepts wire data.
#[derive(Clone, Debug, PartialEq)]
pub struct ObservedUsage {
    pub ordinal: u32,
    pub target: UsageTarget,
    pub summary_ordinal: Option<u32>,
    pub delta: TokenUsageDelta,
}

/// Billing attribution only; Session summaries never create a model attempt or a turn.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UsageTarget {
    Turn {
        turn_id: String,
        step_index: u64,
        attempt_index: u32,
    },
    Session,
}

/// The existing native attempt capture supplies the Arc; callers never restore it from JSON.
#[doc(hidden)]
pub fn current_session_delivery_sink() -> Option<Arc<dyn SessionDeliveryDecisionSink>> {
    CURRENT
        .try_with(|capture| capture.delivery_decision_sink.clone())
        .ok()
        .flatten()
}

/// A complete snapshot means the native collection settled, not that an unreported call was free.
#[derive(Clone)]
pub struct UsageSnapshot {
    pub reserved: u32,
    pub observations: Vec<ObservedUsage>,
    pub models: Vec<ModelAttemptFact>,
    pub projected_models: Vec<String>,
}

/// Native lifecycle facts, independent from a provider's optional paid Finish receipt.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelAttemptFact {
    pub ordinal: u32,
    pub attempt_id: String,
    pub turn_id: String,
    pub step_index: u64,
    pub attempt_index: u32,
    pub outcome: ModelAttemptOutcome,
}

/// Native model-start data. Serialized copies are evidence, never an admission capability.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeModelStartSource {
    pub ordinal: u32,
    pub attempt_id: String,
    pub turn_id: String,
    pub step_index: u64,
    pub attempt_index: u32,
    pub model_id: String,
}

#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ModelAttemptOutcome {
    Completed,
    Failed,
    Abandoned,
}

#[derive(Clone)]
struct NativeOwner {
    step_id: String,
    attempt: u32,
    manual_compaction: bool,
}

#[derive(Default)]
struct Capture {
    observations: Vec<AttemptUsage>,
    snapshot: Option<UsageSnapshot>,
    projected_models: Vec<String>,
}

/// Opaque, native, attempt-local collection independent of per-call AppliedSession clearing.
/// Native owner persistence awaited before provider admission and after observed usage.
#[doc(hidden)]
pub type UsageCheckpointer = Arc<
    dyn Fn(UsageSnapshot) -> futures::future::BoxFuture<'static, HarnessResult<()>> + Send + Sync,
>;

#[derive(Clone)]
pub struct UsageHandoffCapture {
    session_id: String,
    native: Option<NativeOwner>,
    usage_window: Option<SessionUsageWindow>,
    compaction_opener: Option<OpenMemoryCompaction>,
    delivery_decision_sink: Option<Arc<dyn SessionDeliveryDecisionSink>>,
    prior_models: Arc<Vec<ModelAttemptFact>>,
    checkpointer: Option<UsageCheckpointer>,
    state: Arc<Mutex<Capture>>,
}

tokio::task_local! {
    static CURRENT: UsageHandoffCapture;
}

/// A provider task receives only permission to persist its observation. It does not inherit
/// ambient admission, observer claims, compaction openings or delivery authority.
#[derive(Clone)]
pub(crate) struct UsageCheckpointHandle {
    state: std::sync::Weak<Mutex<Capture>>,
    write: UsageCheckpointer,
}

impl UsageCheckpointHandle {
    pub(crate) async fn checkpoint(&self) -> HarnessResult<()> {
        let state = self
            .state
            .upgrade()
            .ok_or_else(|| HarnessError::message("The usage checkpoint owner has ended."))?;
        let snapshot = checkpoint_snapshot(&state.lock());
        (self.write)(snapshot).await
    }
}

pub(crate) fn current_checkpoint_handle() -> Option<UsageCheckpointHandle> {
    CURRENT
        .try_with(|capture| {
            Some(UsageCheckpointHandle {
                state: Arc::downgrade(&capture.state),
                write: capture.checkpointer.clone()?,
            })
        })
        .ok()
        .flatten()
}

fn checkpoint_snapshot(state: &Capture) -> UsageSnapshot {
    UsageSnapshot {
        reserved: state.observations.len() as u32,
        observations: state
            .observations
            .iter()
            .enumerate()
            .filter_map(|(ordinal, observation)| observation.checkpoint_value(ordinal as u32))
            .collect(),
        models: state
            .observations
            .iter()
            .filter_map(AttemptUsage::native_model_terminal_source)
            .collect(),
        projected_models: state.projected_models.clone(),
    }
}

pub(crate) async fn checkpoint_current() -> HarnessResult<()> {
    let capture = CURRENT.try_with(Clone::clone).ok();
    if let Some(capture) = capture {
        capture.checkpoint().await?;
    }
    Ok(())
}

/// Original pre-adoption baseline bound to this native Session attempt, never wire metadata.
/// A standalone Harness has no native hint. A native scope must have an exact matching hint.
#[doc(hidden)]
pub fn original_usage_window(session_id: &str) -> HarnessResult<Option<SessionUsageWindow>> {
    CURRENT
        .try_with(|capture| {
            if capture.session_id != session_id {
                return Err(unavailable());
            }
            if capture.native.is_none() {
                return Ok(None);
            }
            capture
                .usage_window
                .clone()
                .map(Some)
                .ok_or_else(unavailable)
        })
        .unwrap_or(Ok(None))
}

/// Opens one logical compaction under the current native Session owner before memory capture.
/// Without a native owner, preparation remains data-only; a memory callback requires its own
/// bound opening and cannot derive authority from public compaction event coordinates.
#[doc(hidden)]
pub async fn open_memory_compaction(
    input: MemoryCompactionOpeningInput,
) -> HarnessResult<Option<MemoryCompactionIdentity>> {
    let opener = CURRENT
        .try_with(|capture| {
            if capture.compaction_opener.is_some() && capture.session_id != input.session_id {
                return Err(HarnessError::message(
                    "The native compaction opening belongs to another Session.",
                ));
            }
            Ok(capture.compaction_opener.clone())
        })
        .unwrap_or(Ok(None))?;
    match opener {
        Some(opener) => opener(input)
            .await
            .map(Some)
            .map_err(HarnessError::from_box),
        None => Ok(None),
    }
}

/// Finds only the native opening marker, retaining real Rust causes across callback wrappers.
/// Public error text and provider metadata never establish this control flow.
pub(crate) fn find_compaction_opening_error(
    error: &(dyn std::error::Error + 'static),
) -> Option<adam_context::keys::MemoryCompactionOpeningError> {
    let mut pending = vec![error];
    let mut seen = std::collections::HashSet::new();
    while let Some(error) = pending.pop() {
        // A wrapper and its first-field cause can share a data address. Trait metadata
        // distinguishes those native types while still stopping an actual source cycle.
        if !seen.insert(error as *const dyn std::error::Error) {
            continue;
        }
        if let Some(opening) =
            error.downcast_ref::<adam_context::keys::MemoryCompactionOpeningError>()
        {
            return Some(opening.clone());
        }
        if let Some(harness) = error.downcast_ref::<HarnessError>() {
            for cause in harness.chain() {
                if let HarnessError::CompactionOpening(opening) = cause {
                    return Some(opening.clone());
                }
                if let Some(source) = std::error::Error::source(cause) {
                    pending.push(source);
                }
            }
        }
        if let Some(cause) = error.source() {
            pending.push(cause);
        }
    }
    None
}

pub(crate) fn throw_if_compaction_opening_refused(error: &HarnessError) -> HarnessResult<()> {
    match find_compaction_opening_error(error) {
        Some(opening) => Err(HarnessError::CompactionOpening(opening)),
        None => Ok(()),
    }
}

fn unavailable() -> HarnessError {
    HarnessError::message("The native Session usage handoff cannot admit another provider call.")
}

impl UsageHandoffCapture {
    pub fn new(session_id: &str) -> HarnessResult<Self> {
        if session_id.is_empty() || session_id.len() > MAX_OWNER_BYTES {
            return Err(unavailable());
        }
        Ok(Self {
            session_id: session_id.into(),
            native: None,
            usage_window: None,
            compaction_opener: None,
            delivery_decision_sink: None,
            prior_models: Arc::default(),
            checkpointer: None,
            state: Arc::default(),
        })
    }

    /// The Session owner supplies this only after validating its actual stored StepCtx/input.
    #[doc(hidden)]
    pub fn for_step(
        session_id: &str,
        step_id: &str,
        attempt: u32,
        prior_models: Vec<ModelAttemptFact>,
        projected_models: Vec<String>,
    ) -> HarnessResult<Self> {
        if step_id.is_empty() || step_id.len() > MAX_OWNER_BYTES || attempt == 0 {
            return Err(unavailable());
        }
        Ok(Self {
            native: Some(NativeOwner {
                step_id: step_id.into(),
                attempt,
                manual_compaction: false,
            }),
            prior_models: Arc::new(prior_models),
            state: Arc::new(Mutex::new(Capture {
                projected_models,
                ..Default::default()
            })),
            ..Self::new(session_id)?
        })
    }

    /// Only the native Session owner calls this after validating a stored Compact control.
    #[doc(hidden)]
    pub fn for_compaction_step(
        session_id: &str,
        step_id: &str,
        attempt: u32,
    ) -> HarnessResult<Self> {
        let mut capture = Self::for_step(session_id, step_id, attempt, Vec::new(), Vec::new())?;
        if let Some(owner) = &mut capture.native {
            owner.manual_compaction = true;
        }
        Ok(capture)
    }

    /// The native Session owner supplies the verified original checkpoint's next window.
    #[doc(hidden)]
    pub fn with_usage_window(mut self, window: SessionUsageWindow) -> Self {
        self.usage_window = Some(window);
        self
    }

    /// The Session owner binds this to its verified native step and immutable journal input.
    #[doc(hidden)]
    pub fn with_compaction_opener(mut self, opener: OpenMemoryCompaction) -> Self {
        self.compaction_opener = Some(opener);
        self
    }

    /// Binds source decision capture to this existing native attempt carrier.
    #[doc(hidden)]
    pub fn with_delivery_decision_sink(
        mut self,
        sink: Arc<dyn SessionDeliveryDecisionSink>,
    ) -> Self {
        self.delivery_decision_sink = Some(sink);
        self
    }

    /// The actual Session step owns this scope; detached observations retain only its old Arc.
    pub async fn scope<T>(&self, future: impl Future<Output = T>) -> T {
        CURRENT.scope(self.clone(), future).await
    }

    pub fn with_checkpointer(mut self, checkpointer: UsageCheckpointer) -> Self {
        self.checkpointer = Some(checkpointer);
        self
    }

    /// Does not seal observations: later Finish frames may still report additional usage.
    pub async fn checkpoint(&self) -> HarnessResult<()> {
        let Some(checkpointer) = &self.checkpointer else {
            return Ok(());
        };
        let snapshot = checkpoint_snapshot(&self.state.lock());
        checkpointer(snapshot).await
    }

    pub fn snapshot(&self) -> UsageSnapshot {
        let mut state = self.state.lock();
        if let Some(snapshot) = &state.snapshot {
            return snapshot.clone();
        }
        let snapshot = UsageSnapshot {
            reserved: state.observations.len() as u32,
            observations: state
                .observations
                .iter()
                .enumerate()
                .filter_map(|(ordinal, observation)| observation.handoff_value(ordinal as u32))
                .collect(),
            models: state
                .observations
                .iter()
                .enumerate()
                .filter_map(|(ordinal, observation)| observation.model_fact(ordinal as u32))
                .collect(),
            projected_models: state.projected_models.clone(),
        };
        state.snapshot = Some(snapshot.clone());
        snapshot
    }

    fn reserve(&self, observation: &AttemptUsage) -> HarnessResult<()> {
        let mut state = self.state.lock();
        if observation.session_id() != self.session_id
            || !observation.valid_turn_owner(MAX_OWNER_BYTES)
            || self
                .native
                .as_ref()
                .is_some_and(|owner| observation.is_manual_summary() != owner.manual_compaction)
            || state.snapshot.is_some()
            || state.observations.len() >= MAX_CONTRIBUTIONS
        {
            return Err(unavailable());
        }
        observation.bind_native_ordinal(state.observations.len() as u32)?;
        state.observations.push(observation.clone());
        Ok(())
    }
}

/// Unambiguous native identity; the legacy identity remains available outside native Session.
#[doc(hidden)]
pub fn model_attempt_id(
    session_id: &str,
    step_id: &str,
    durable_attempt: u32,
    turn_id: &str,
    step_index: u64,
    attempt_index: u32,
) -> String {
    let owner = serde_json::to_vec(&(
        session_id,
        step_id,
        durable_attempt,
        turn_id,
        step_index,
        attempt_index,
    ))
    .expect("native model identity serializes");
    format!("native:{:x}", Sha256::digest(owner))
}

#[doc(hidden)]
pub fn current_model_attempt_id(
    session_id: &str,
    turn_id: &str,
    step_index: u64,
    attempt_index: u32,
) -> Option<String> {
    CURRENT
        .try_with(|capture| {
            let owner = capture.native.as_ref()?;
            (capture.session_id == session_id).then(|| {
                model_attempt_id(
                    session_id,
                    &owner.step_id,
                    owner.attempt,
                    turn_id,
                    step_index,
                    attempt_index,
                )
            })
        })
        .ok()
        .flatten()
}

/// Only the native Session handoff installs prior facts, never instrumentation observers.
#[doc(hidden)]
pub fn prior_model_attempts() -> Vec<ModelAttemptFact> {
    CURRENT
        .try_with(|capture| {
            let state = capture.state.lock();
            capture
                .prior_models
                .iter()
                .filter(|fact| !state.projected_models.contains(&fact.attempt_id))
                .cloned()
                .collect()
        })
        .unwrap_or_default()
}

/// The typed dead-writer path may settle only its actual admitted native observation.
#[doc(hidden)]
pub fn cut_native_model_attempt(attempt_id: &str) -> Option<ModelAttemptFact> {
    CURRENT
        .try_with(|capture| {
            capture.native.as_ref()?;
            let state = capture.state.lock();
            if state.snapshot.is_some() {
                return None;
            }
            state
                .observations
                .iter()
                .enumerate()
                .find_map(|(ordinal, observation)| {
                    observation.cut_model_fact(attempt_id, ordinal as u32)
                })
        })
        .ok()
        .flatten()
}

/// Reads only the actual current native Failed observation; does not seal paid/model capture.
#[doc(hidden)]
pub fn failed_native_model_attempt(attempt_id: &str) -> Option<ModelAttemptFact> {
    CURRENT
        .try_with(|capture| {
            capture.native.as_ref()?;
            let state = capture.state.lock();
            if state.snapshot.is_some() {
                return None;
            }
            state
                .observations
                .iter()
                .enumerate()
                .find_map(|(ordinal, observation)| {
                    observation.terminal_model_fact(
                        attempt_id,
                        ModelAttemptOutcome::Failed,
                        ordinal as u32,
                    )
                })
        })
        .ok()
        .flatten()
}

/// Remembers a native projection's completion in this existing failure handoff, not a provider ACK.
#[doc(hidden)]
pub fn record_model_projection(attempt_id: &str) {
    let _ = CURRENT.try_with(|capture| {
        let mut state = capture.state.lock();
        if state.snapshot.is_none()
            && (capture
                .prior_models
                .iter()
                .any(|fact| fact.attempt_id == attempt_id)
                || state
                    .observations
                    .iter()
                    .any(|observation| observation.projected_terminal_model(attempt_id)))
            && !state.projected_models.iter().any(|id| id == attempt_id)
        {
            state.projected_models.push(attempt_id.to_string());
        }
    });
}

/// Opaque process-local start deduplication for callbacks on the emitter's separate task.
/// This handle cannot admit a provider or create a native model fact.
#[doc(hidden)]
#[derive(Clone)]
pub struct NativeModelStartClaims {
    state: Arc<Mutex<Capture>>,
}

impl NativeModelStartClaims {
    /// Claims only an existing observation's start; unknown ids have no native claim.
    pub fn claim(&self, attempt_id: &str) -> Option<bool> {
        claim_model_start(&self.state, attempt_id)
    }

    /// Read-only terminal admission/disposition guard for the pump. Deduplication belongs to
    /// each runtime publisher, not to this provider-usage observation or its other observers.
    pub fn allows_terminal(&self, attempt_id: &str, outcome: ModelAttemptOutcome) -> Option<bool> {
        model_terminal_projection_allowed(&self.state, attempt_id, outcome)
    }
}

/// Captured only inside the real native Session step, without propagating ambient context.
#[doc(hidden)]
pub fn current_native_model_start_claims() -> Option<NativeModelStartClaims> {
    CURRENT
        .try_with(|capture| {
            capture.native.as_ref().map(|_| NativeModelStartClaims {
                state: capture.state.clone(),
            })
        })
        .ok()
        .flatten()
}

fn claim_model_start(state: &Mutex<Capture>, attempt_id: &str) -> Option<bool> {
    state
        .lock()
        .observations
        .iter()
        .find_map(|observation| observation.claim_instrumentation_start(attempt_id))
}

fn model_terminal_projection_allowed(
    state: &Mutex<Capture>,
    attempt_id: &str,
    outcome: ModelAttemptOutcome,
) -> Option<bool> {
    state
        .lock()
        .observations
        .iter()
        .find_map(|observation| observation.terminal_projection_allowed(attempt_id, outcome))
}

/// Read-only native guard; it never consumes an observer's projection or paid receipt.
#[doc(hidden)]
pub fn native_model_terminal_projection_allowed(
    attempt_id: &str,
    outcome: ModelAttemptOutcome,
) -> Option<bool> {
    CURRENT
        .try_with(|capture| {
            capture.native.as_ref()?;
            model_terminal_projection_allowed(&capture.state, attempt_id, outcome)
        })
        .ok()
        .flatten()
}

/// Process-local callback deduplication only; native admission/fact ownership is separate.
#[doc(hidden)]
pub fn claim_native_model_start(attempt_id: &str) -> Option<bool> {
    CURRENT
        .try_with(|capture| claim_model_start(&capture.state, attempt_id))
        .ok()
        .flatten()
}

pub(crate) fn reserve(observation: &AttemptUsage) -> HarnessResult<()> {
    CURRENT
        .try_with(|capture| capture.reserve(observation))
        .unwrap_or(Ok(()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attempt_usage::{AttemptUsageOwner, AttemptUsagePurpose};
    use adam_model::ModelUsage;

    #[test]
    fn native_opening_refusal_survives_wrappers_without_claiming_a_physical_write() {
        use crate::error::ErrorShape;
        use adam_context::keys::MemoryCompactionOpeningError;
        use std::error::Error;

        #[derive(Debug)]
        struct CallbackFailure(MemoryCompactionOpeningError);
        impl std::fmt::Display for CallbackFailure {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("memory callback refused")
            }
        }
        impl Error for CallbackFailure {
            fn source(&self) -> Option<&(dyn Error + 'static)> {
                Some(&self.0)
            }
        }
        let error = HarnessError::from_box(Box::new(CallbackFailure(
            MemoryCompactionOpeningError::from_native(Box::new(std::io::Error::other(
                "actual descriptor mismatch",
            ))),
        )));
        assert!(matches!(error, HarnessError::CompactionOpening(_)));
        assert!(throw_if_compaction_opening_refused(&error).is_err());
        assert!(
            crate::session_stream_write_error::find_session_stream_write_error(&error).is_none()
        );
        let original = error.source().unwrap().source().unwrap();
        assert!(original.is::<std::io::Error>());
        let ordinary = HarnessError::message("ordinary provider callback failed");
        assert!(throw_if_compaction_opening_refused(&ordinary).is_ok());
        let cancellation = HarnessError::TurnCancelled {
            message: "cancelled".into(),
            session_limit_declined: false,
        };
        assert!(throw_if_compaction_opening_refused(&cancellation).is_ok());
        let spoofed = HarnessError::Shape(ErrorShape {
            name: Some("MemoryCompactionOpeningError".into()),
            message: error.to_string(),
            ..Default::default()
        });
        assert!(throw_if_compaction_opening_refused(&spoofed).is_ok());
    }

    #[tokio::test]
    async fn compaction_opening_requires_the_installed_session_owner() {
        use adam_context::keys::MemoryCompactionMode;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let input = MemoryCompactionOpeningInput {
            session_id: "session".into(),
            sequence: 0,
            step_index: 0,
            turn_id: String::new(),
            mode: MemoryCompactionMode::Manual,
            model_id: "test/model".into(),
            history: Vec::new(),
            principal: None,
        };
        assert!(
            open_memory_compaction(input.clone())
                .await
                .unwrap()
                .is_none()
        );
        let calls = Arc::new(AtomicUsize::new(0));
        let opener: OpenMemoryCompaction = {
            let calls = calls.clone();
            Arc::new(move |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Err("test native opening refusal".into()) })
            })
        };
        let capture = UsageHandoffCapture::for_step("session", "step", 1, vec![], vec![])
            .unwrap()
            .with_compaction_opener(opener);
        capture
            .scope(async {
                let mut foreign = input.clone();
                foreign.session_id = "foreign".into();
                assert!(open_memory_compaction(foreign).await.is_err());
                assert_eq!(calls.load(Ordering::SeqCst), 0);
                assert!(open_memory_compaction(input).await.is_err());
                assert_eq!(calls.load(Ordering::SeqCst), 1);
            })
            .await;
    }

    #[tokio::test]
    async fn write_ahead_usage_checkpoints_do_not_seal_later_observations() {
        let saved = Arc::new(Mutex::new(Vec::<UsageSnapshot>::new()));
        let sink = saved.clone();
        let capture = UsageHandoffCapture::new("session")
            .unwrap()
            .with_checkpointer(Arc::new(move |snapshot| {
                sink.lock().push(snapshot);
                Box::pin(async { Ok(()) })
            }));
        capture
            .scope(async {
                capture.checkpoint().await.unwrap();
                let observation = AttemptUsage::reserve(owner()).unwrap();
                observation.admit_provider().await.unwrap();
                assert_eq!(
                    saved.lock()[1].reserved,
                    1,
                    "reservation must be durable before provider admission"
                );
                assert!(
                    saved.lock()[1].observations.is_empty(),
                    "unknown usage is not zero usage"
                );
                observation.observe(
                    &ModelUsage {
                        input_tokens: 3,
                        ..Default::default()
                    },
                    None,
                );
                checkpoint_current().await.unwrap();
                observation.observe(
                    &ModelUsage {
                        input_tokens: 5,
                        ..Default::default()
                    },
                    None,
                );
                checkpoint_current().await.unwrap();
                assert_eq!(saved.lock()[2].observations[0].delta.input_tokens, Some(3));
                assert_eq!(saved.lock()[3].observations[0].delta.input_tokens, Some(5));
                assert_eq!(
                    capture.snapshot().observations[0].delta.input_tokens,
                    Some(5)
                );
            })
            .await;
    }

    #[tokio::test]
    async fn an_unconfirmed_usage_checkpoint_blocks_provider_admission() {
        let capture = UsageHandoffCapture::new("session")
            .unwrap()
            .with_checkpointer(Arc::new(|_| {
                Box::pin(async { Err(HarnessError::message("checkpoint unavailable")) })
            }));
        capture
            .scope(async {
                let observation = AttemptUsage::reserve(owner()).unwrap();
                assert!(observation.admit_provider().await.is_err());
            })
            .await;
    }

    #[tokio::test]
    async fn original_usage_window_is_native_owner_bound_and_preserves_failed_spend() {
        use crate::turn_tag_state::{
            TokenUsageTotals, TurnUsageState, approved_session_usage_window,
            set_session_usage_window, set_turn_usage_state,
        };
        use crate::types::HarnessSession;
        let original = set_turn_usage_state(
            &HarnessSession::default(),
            &TurnUsageState {
                session: TokenUsageTotals {
                    input_tokens: 10,
                    ..Default::default()
                },
                ..Default::default()
            },
        );
        let window = approved_session_usage_window(original.state.as_ref()).unwrap();
        let capture = UsageHandoffCapture::for_step("session", "step", 2, vec![], vec![])
            .unwrap()
            .with_usage_window(window.clone());
        capture
            .scope(async {
                assert_eq!(
                    original_usage_window("session").unwrap(),
                    Some(window.clone())
                );
                assert!(original_usage_window("foreign").is_err());
                let adopted = set_turn_usage_state(
                    &original,
                    &TurnUsageState {
                        session: TokenUsageTotals {
                            input_tokens: 20,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                );
                let granted = set_session_usage_window(
                    &adopted,
                    original_usage_window("session").unwrap().unwrap(),
                )
                .unwrap();
                let state = crate::turn_tag_state::try_get_turn_usage_state(granted.state.as_ref())
                    .unwrap();
                assert_eq!(state.session.input_tokens, 20);
                assert_eq!(state.usage_window.unwrap().start.input_tokens, 10);
            })
            .await;
        let missing = UsageHandoffCapture::for_step("session", "step", 1, vec![], vec![]).unwrap();
        missing
            .scope(async {
                assert!(original_usage_window("session").is_err());
            })
            .await;
        assert_eq!(original_usage_window("session").unwrap(), None);
    }

    fn owner() -> AttemptUsageOwner {
        AttemptUsageOwner {
            session_id: "session".into(),
            turn_id: "turn".into(),
            step_index: 1,
            attempt_index: 0,
            purpose: AttemptUsagePurpose::Model,
        }
    }

    #[tokio::test]
    async fn usage_handoff_reserves_before_admission_and_outlives_call_checkpoint_clearing() {
        let capture = UsageHandoffCapture::new("session").unwrap();
        capture
            .scope(async {
                for ordinal in 0..MAX_CONTRIBUTIONS {
                    let observation = AttemptUsage::reserve(owner()).unwrap();
                    observation.observe(
                        &ModelUsage {
                            input_tokens: ordinal as u64 + 1,
                            ..Default::default()
                        },
                        None,
                    );
                    assert!(observation.take_for_call().is_some());
                    assert!(observation.take_for_checkpoint().is_some());
                }
                assert!(AttemptUsage::reserve(owner()).is_err());
                let snapshot = capture.snapshot();
                assert_eq!(snapshot.reserved as usize, MAX_CONTRIBUTIONS);
                assert_eq!(snapshot.observations.len(), MAX_CONTRIBUTIONS);
                assert_eq!(snapshot.observations[0].delta.input_tokens, Some(1));
                assert_eq!(capture.snapshot().observations, snapshot.observations);
                assert!(AttemptUsage::reserve(owner()).is_err());
            })
            .await;
        assert!(
            AttemptUsage::reserve(owner()).is_ok(),
            "ordinary calls have no handoff policy"
        );
    }

    #[tokio::test]
    async fn usage_handoff_keeps_summary_ordinal_omission_zero_and_foreign_owner_separate() {
        let capture = UsageHandoffCapture::new("session").unwrap();
        capture
            .scope(async {
                let missing = AttemptUsage::reserve(owner()).unwrap();
                missing.observe(&ModelUsage::default(), None);
                let summary = AttemptUsage::reserve(AttemptUsageOwner {
                    purpose: AttemptUsagePurpose::CompactionSummary { ordinal: 2 },
                    ..owner()
                })
                .unwrap();
                summary.observe(
                    &ModelUsage::default(),
                    Some(
                        &serde_json::from_value(serde_json::json!({"gateway":{"cost":0.0}}))
                            .unwrap(),
                    ),
                );
                assert!(
                    AttemptUsage::reserve(AttemptUsageOwner {
                        session_id: "other".into(),
                        ..owner()
                    })
                    .is_err()
                );
                let snapshot = capture.snapshot();
                assert_eq!(snapshot.reserved, 2);
                assert_eq!(snapshot.observations.len(), 1);
                assert_eq!(snapshot.observations[0].summary_ordinal, Some(2));
                assert_eq!(snapshot.observations[0].delta.cost_usd, Some(0.0));
                assert_eq!(snapshot.observations[0].delta.input_tokens, None);
            })
            .await;
    }

    #[tokio::test]
    async fn manual_summary_requires_the_native_compact_permission_before_generate() {
        let ordinary = UsageHandoffCapture::for_step("session", "step", 1, vec![], vec![]).unwrap();
        ordinary
            .scope(async {
                assert!(
                    crate::attempt_usage::SummaryUsage::manual("session")
                        .begin()
                        .is_err()
                );
                assert_eq!(ordinary.snapshot().reserved, 0);
            })
            .await;
        let compact = UsageHandoffCapture::for_compaction_step("session", "step", 1).unwrap();
        compact
            .scope(async {
                assert!(AttemptUsage::reserve(owner()).is_err());
                let summaries = crate::attempt_usage::SummaryUsage::manual("session");
                let observation = summaries.begin().unwrap();
                summaries.complete(
                    observation,
                    &adam_model::GenerateResult {
                        usage: ModelUsage {
                            input_tokens: 2,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                );
                let snapshot = compact.snapshot();
                assert_eq!(snapshot.reserved, 1);
                assert_eq!(snapshot.observations[0].target, UsageTarget::Session);
                assert_eq!(snapshot.observations[0].summary_ordinal, Some(0));
                assert!(snapshot.models.is_empty());
            })
            .await;
    }
}

#[cfg(test)]
#[path = "usage_handoff/model_attempt_tests.rs"]
mod model_attempt_tests;
