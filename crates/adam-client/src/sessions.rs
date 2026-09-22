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

/// Ports of eve `client/sessions.test.ts` ("Client.sessions"). The "fetch instrumentation clones
/// the live stream" case exercises a JS `Response.clone()` tee and is not portable.
#[cfg(test)]
mod eve_ports {
    use std::sync::Arc;

    use futures::StreamExt;
    use serde_json::json;

    use crate::client::Client;
    use crate::clock::TokioSleeper;
    use crate::session_controls::ResetOptions;
    use crate::transport::{ScriptedResponse, ScriptedTransport, TransportRequest};
    use crate::types::{ClientOptions, ClientSessionState, CreateSessionOptions, SendTurnOptions};

    fn client(transport: Arc<ScriptedTransport>) -> Client {
        Client::with_transport(
            ClientOptions::new("https://eve.test"),
            transport,
            Arc::new(TokioSleeper),
        )
    }
    fn path(request: &TransportRequest) -> String {
        let url = request.url.split('?').next().unwrap();
        url.trim_start_matches("https://eve.test").to_string()
    }
    fn body(request: &TransportRequest) -> serde_json::Value {
        serde_json::from_slice(request.body.as_ref().unwrap()).unwrap()
    }

    #[tokio::test]
    async fn creates_a_session_without_starting_a_turn_or_opening_its_stream() {
        let transport = Arc::new(ScriptedTransport::with_handler(|_| {
            ScriptedResponse::json(
                202,
                json!({"ok": true, "sessionId": "wrun_prewarmer", "status": "accepted"}),
            )
        }));
        let session = client(transport.clone())
            .sessions
            .prewarm(CreateSessionOptions::default())
            .await
            .unwrap();

        let requests = transport.requests.lock().await;
        assert_eq!(requests.len(), 1);
        assert_eq!(path(&requests[0]), "/eve/v1/session");
        assert!(requests[0].body.is_none());
        assert_eq!(
            session.state(),
            ClientSessionState {
                session_id: "wrun_prewarmer".into(),
                stream_index: 0
            }
        );
    }

    #[tokio::test]
    async fn creates_explicitly_streams_by_id_and_keeps_the_fixed_session_state() {
        let transport = Arc::new(ScriptedTransport::new(vec![
            ScriptedResponse::json(
                202,
                json!({"ok": true, "sessionId": "wrun_A", "status": "accepted"}),
            ),
            ScriptedResponse::ndjson(
                200,
                vec![("x-eve-stream-version".into(), "25".into())],
                // eve's fixture adds `data: {reason}`, which no eve server emits; the typed decoder rejects it.
                vec![r#"{"type":"session.completed"}"#],
            ),
        ]));
        let created = client(transport.clone())
            .sessions
            .create("hello".into(), SendTurnOptions::default())
            .await
            .unwrap();
        let mut events = created.response.events();
        while let Some(event) = events.next().await {
            event.unwrap();
        }

        let requests = transport.requests.lock().await;
        assert_eq!(path(&requests[0]), "/eve/v1/session");
        assert_eq!(body(&requests[0]), json!({"message": "hello"}));
        assert_eq!(path(&requests[1]), "/eve/v1/session/wrun_A/stream");
        assert_eq!(
            created.session.state(),
            ClientSessionState {
                session_id: "wrun_A".into(),
                stream_index: 1
            }
        );
    }

    #[tokio::test]
    async fn attaches_without_i_o_and_sends_every_operation_through_id_only_routes() {
        let transport = Arc::new(ScriptedTransport::with_handler(|request| {
            let path = path(request);
            if path == "/eve/v1/session/wrun_A" {
                ScriptedResponse::json(
                    202,
                    json!({"ok": true, "sessionId": "wrun_A", "status": "accepted", "deliveryId": "delivery_1"}),
                )
            } else if path.ends_with("/cancel") {
                ScriptedResponse::json(
                    200,
                    json!({"ok": true, "sessionId": "wrun_A", "status": "accepted"}),
                )
            } else if path.ends_with("/compact") || path.ends_with("/clear") {
                ScriptedResponse::json(
                    202,
                    json!({"ok": true, "sessionId": "wrun_A", "status": "accepted"}),
                )
            } else {
                ScriptedResponse::json(
                    200,
                    json!({"ok": true, "previousSessionId": "wrun_A", "status": "reset"}),
                )
            }
        }));
        let client = client(transport.clone());

        let session = client.sessions.attach("wrun_A", None).unwrap();
        assert!(transport.requests.lock().await.is_empty());
        session
            .send("follow-up".into(), SendTurnOptions::default())
            .await
            .unwrap();
        session.cancel(None).await.unwrap();
        session.compact().await.unwrap();
        session.clear().await.unwrap();
        session
            .reset(Some(ResetOptions {
                reason: Some("fresh start".into()),
                signal: None,
            }))
            .await
            .unwrap();

        let requests = transport.requests.lock().await;
        assert_eq!(
            requests.iter().map(path).collect::<Vec<_>>(),
            vec![
                "/eve/v1/session/wrun_A",
                "/eve/v1/session/wrun_A/cancel",
                "/eve/v1/session/wrun_A/compact",
                "/eve/v1/session/wrun_A/clear",
                "/eve/v1/session/wrun_A/reset",
            ]
        );
        assert_eq!(body(&requests[0]), json!({"message": "follow-up"}));
        assert_eq!(body(&requests[4]), json!({"reason": "fresh start"}));
        assert_eq!(
            session.state(),
            ClientSessionState {
                session_id: "wrun_A".into(),
                stream_index: 0
            }
        );
    }
}
