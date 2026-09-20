//! The reducer contract consumed by [`crate::eve_agent_projection::EveAgentProjection`]
//! (`client/reducer.ts`).

use adam_protocol::input::InputResponse;
use adam_protocol::message::StreamEvent;

/// Client-side reducer event emitted before eve confirms a submitted user message with a
/// `message.received` stream event.
#[derive(Clone, Debug, PartialEq)]
pub struct ClientMessageSubmittedEvent {
    pub created_at: u64,
    pub message: String,
    pub submission_id: String,
}

/// Client-side reducer event emitted when a submitted user message fails before eve confirms it.
#[derive(Clone, Debug, PartialEq)]
pub struct ClientMessageFailedEvent {
    pub created_at: u64,
    pub error_message: String,
    pub message: String,
    pub submission_id: String,
}

/// Client-side reducer event emitted when the client submits HITL responses for pending
/// input requests.
#[derive(Clone, Debug, PartialEq)]
pub struct ClientInputRespondedEvent {
    pub created_at: u64,
    pub responses: Vec<InputResponse>,
}

/// Event consumed by eve agent reducers: authoritative server stream events, plus
/// projection-only client events for local UI state (optimistic user messages, submitted HITL
/// responses).
#[derive(Clone, Debug, PartialEq)]
pub enum EveAgentReducerEvent {
    Server(StreamEvent),
    ClientMessageSubmitted(ClientMessageSubmittedEvent),
    ClientMessageFailed(ClientMessageFailedEvent),
    ClientInputResponded(ClientInputRespondedEvent),
}

impl From<StreamEvent> for EveAgentReducerEvent {
    fn from(value: StreamEvent) -> Self {
        EveAgentReducerEvent::Server(value)
    }
}

/// Projects eve stream events into accumulated consumer data.
pub trait EveAgentReducer<TData> {
    /// Creates the initial projection state.
    fn initial(&self) -> TData;
    /// Applies one server or client projection event to the current projection.
    fn reduce(&self, data: TData, event: &EveAgentReducerEvent) -> TData;
}

impl<TData> EveAgentReducer<TData> for Box<dyn EveAgentReducer<TData> + Send + Sync> {
    fn initial(&self) -> TData {
        (**self).initial()
    }
    fn reduce(&self, data: TData, event: &EveAgentReducerEvent) -> TData {
        (**self).reduce(data, event)
    }
}
