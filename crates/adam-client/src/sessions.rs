//! Collection surface for explicitly creating or attaching ID-addressed sessions (`client/sessions.ts`).

use adam_protocol::user_content::UserContent;

use crate::client::SessionContext;
use crate::message_response::MessageResponse;
use crate::session::{ClientSession, SessionError};
use crate::types::{ClientSessionState, CreateSessionOptions, SendTurnOptions};

/// Result of explicitly creating an ID-addressed client session.
pub struct CreatedClientSession {
    pub response: MessageResponse,
    pub session: ClientSession,
}

/// Collection surface for explicitly creating or attaching ID-addressed sessions.
pub struct ClientSessions {
    context: SessionContext,
}

impl ClientSessions {
    pub(crate) fn new(context: SessionContext) -> Self {
        Self { context }
    }

    /// This client's [`SessionContext`] (host, auth/header resolution, transport, sleeper),
    /// for callers building something other than a [`ClientSession`] on top of it — e.g.
    /// `adam-web`'s `use_agent` hook, which drives an
    /// [`crate::eve_agent_store::AgentStore`] directly instead of going through
    /// [`ClientSessions::create`]/[`ClientSessions::attach`].
    pub fn context(&self) -> SessionContext {
        self.context.clone()
    }

    /// Creates a session and starts its first turn with a message.
    pub async fn create(
        &self,
        message: UserContent,
        options: SendTurnOptions,
    ) -> Result<CreatedClientSession, SessionError> {
        let (response, session) =
            ClientSession::create(self.context.clone(), message, options).await?;
        Ok(CreatedClientSession { response, session })
    }

    /// Creates a conversation session before its first turn.
    pub async fn prewarm(
        &self,
        options: CreateSessionOptions,
    ) -> Result<ClientSession, SessionError> {
        ClientSession::prewarm(self.context.clone(), options).await
    }

    /// Attaches a fixed handle to a known session ID without performing I/O.
    pub fn attach(
        &self,
        session_id: impl Into<String>,
        stream_index: Option<i64>,
    ) -> Result<ClientSession, SessionError> {
        let session_id = session_id.into();
        if session_id.is_empty() {
            return Err(SessionError::Invalid(
                "sessionId must be a non-empty string.".into(),
            ));
        }
        Ok(ClientSession::from_state(
            self.context.clone(),
            ClientSessionState {
                session_id,
                stream_index: stream_index.unwrap_or(0),
            },
        ))
    }
}
