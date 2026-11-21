//! Additive fixed-session facade for explicitly negotiated delivery outcomes.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use adam_protocol::delivery::{DeliveryReceipt, DeliverySessionState, SessionStreamVersion27};
use adam_protocol::json::{JsonObject, JsonValue};
use adam_protocol::message::{EVE_SESSION_ID_HEADER, EVE_STREAM_VERSION_HEADER};
use adam_protocol::routes::{
    EVE_SESSION_ROUTE_PATH, create_eve_session_cancel_route_path,
    create_eve_session_clear_route_path, create_eve_session_compact_route_path,
    create_eve_session_end_route_path, create_eve_session_route_path,
};
use adam_protocol::user_content::UserContent;
use futures::StreamExt;
use serde::{Deserialize, Serialize};

use crate::cancel::CancelSignal;
use crate::client::SessionContext;
use crate::client_error::ClientError;
use crate::delivery::Delivery;
use crate::delivery_stream::{
    DeliveryFactStream, DeliveryLineStream, DeliveryObservationError, DeliveryStreamOptions,
    follow_lines, profile_headers, require_active,
};
use crate::session_controls::send_session_json;
use crate::types::{ClientContext, SendTurnOptions};

/// A failed mutation may have committed even when its response was lost or incompatible.
#[derive(Clone, Debug, thiserror::Error)]
pub enum DeliveryDispatchError {
    #[error("{0}")]
    Invalid(String),
    #[error(transparent)]
    Rejected(#[from] ClientError),
    #[error("command may have committed but cannot be observed: {reason}")]
    PotentiallyCommitted {
        session_id: Option<String>,
        delivery_id: Option<String>,
        reason: String,
    },
    #[error("command was aborted before dispatch")]
    Aborted,
}

impl DeliveryDispatchError {
    pub fn known_session_id(&self) -> Option<&str> {
        match self {
            Self::PotentiallyCommitted { session_id, .. } => session_id.as_deref(),
            _ => None,
        }
    }
}

/// Transport and identity options shared by modern commands.
#[derive(Clone, Default)]
pub struct DeliveryCommandOptions {
    pub signal: Option<CancelSignal>,
    pub headers: Option<Vec<(String, String)>>,
    pub idempotency_key: Option<String>,
}

/// Message policy remains available only for actual messages.
#[derive(Clone, Default)]
pub struct DeliverySendOptions {
    pub options: SendTurnOptions,
    pub idempotency_key: Option<String>,
}

/// Answer options cannot mutate turn or task-delivery policy.
#[derive(Clone, Default)]
pub struct DeliveryRespondOptions {
    pub command: DeliveryCommandOptions,
    pub client_context: Option<ClientContext>,
    pub output_schema: Option<JsonObject>,
    pub stream_reconnect_policy: Option<crate::open_stream::StreamReconnectPolicy>,
}

/// A person's answer to an actual published interaction.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeliveryAnswer {
    pub interaction_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub option_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
}

/// Omission, an exact turn, and explicit null have different cancellation semantics.
#[derive(Clone, Debug, Default)]
pub enum DeliveryCancelTarget {
    #[default]
    Current,
    Turn(String),
    NoTurn,
}

/// A strict line cursor belonging to one fixed session; it never borrows legacy event offsets.
#[derive(Clone)]
pub struct DeliverySession {
    pub(crate) context: SessionContext,
    session_id: String,
    next_line: Arc<AtomicU64>,
}

impl DeliverySession {
    pub fn attach(
        context: SessionContext,
        state: DeliverySessionState,
    ) -> Result<Self, DeliveryDispatchError> {
        if !adam_protocol::delivery_receipt::is_receipt_identifier(&state.session_id)
            || state.next_line > 9_007_199_254_740_991
        {
            return Err(DeliveryDispatchError::Invalid(
                "invalid modern session identity or cursor".into(),
            ));
        }
        Ok(Self {
            context,
            session_id: state.session_id,
            next_line: Arc::new(AtomicU64::new(state.next_line)),
        })
    }

    pub fn id(&self) -> &str {
        &self.session_id
    }
    pub fn state(&self) -> DeliverySessionState {
        DeliverySessionState {
            stream_version: SessionStreamVersion27,
            session_id: self.session_id.clone(),
            next_line: self.next_line.load(Ordering::SeqCst),
        }
    }

    pub async fn create(
        context: SessionContext,
        message: UserContent,
        options: DeliverySendOptions,
    ) -> Result<(Delivery, Self), DeliveryDispatchError> {
        if options.idempotency_key.is_some() {
            return Err(DeliveryDispatchError::Invalid(
                "idempotencyKey requires an existing session; it is not a creation identity."
                    .into(),
            ));
        }
        let policy = options.options.stream_reconnect_policy.clone();
        let stream_headers = options.options.headers.clone();
        let (body, command) = message_body(message, options, true)?;
        let ack = dispatch(&context, EVE_SESSION_ROUTE_PATH, None, body, command, true).await?;
        let receipt = ack.receipt()?;
        let session = Self::attach(
            context,
            DeliverySessionState {
                stream_version: SessionStreamVersion27,
                session_id: receipt.session_id.clone(),
                next_line: 0,
            },
        )?;
        let delivery = session.delivery_with_policy(receipt, policy, stream_headers)?;
        Ok((delivery, session))
    }

    /// Creates an identity without claiming a delivery for message-free prewarm.
    pub async fn prewarm(
        context: SessionContext,
        options: DeliveryCommandOptions,
    ) -> Result<Self, DeliveryDispatchError> {
        if options.idempotency_key.is_some() {
            return Err(DeliveryDispatchError::Invalid(
                "idempotencyKey requires an existing session; it is not a creation identity."
                    .into(),
            ));
        }
        let ack = dispatch(
            &context,
            EVE_SESSION_ROUTE_PATH,
            None,
            JsonObject::new(),
            options,
            false,
        )
        .await?;
        Self::attach(
            context,
            DeliverySessionState {
                stream_version: SessionStreamVersion27,
                session_id: ack.session_id,
                next_line: 0,
            },
        )
    }

    pub async fn send(
        &self,
        message: UserContent,
        options: DeliverySendOptions,
    ) -> Result<Delivery, DeliveryDispatchError> {
        let policy = options.options.stream_reconnect_policy.clone();
        let (body, command) = message_body(message, options, false)?;
        self.command_with_policy(
            &create_eve_session_route_path(self.id()),
            body,
            command,
            policy,
        )
        .await
    }

    pub async fn respond(
        &self,
        answers: Vec<DeliveryAnswer>,
        options: DeliveryRespondOptions,
    ) -> Result<Delivery, DeliveryDispatchError> {
        if answers.is_empty()
            || answers
                .iter()
                .any(|answer| answer.interaction_id.is_empty())
        {
            return Err(DeliveryDispatchError::Invalid(
                "respond requires nonempty interaction answers".into(),
            ));
        }
        let mut body = JsonObject::new();
        body.insert(
            "answers".into(),
            serde_json::to_value(answers).expect("answers serialize"),
        );
        if let Some(value) = options.client_context {
            body.insert(
                "clientContext".into(),
                serde_json::to_value(value).expect("context serializes"),
            );
        }
        if let Some(value) = options.output_schema {
            body.insert("outputSchema".into(), JsonValue::Object(value));
        }
        self.command_with_policy(
            &create_eve_session_route_path(self.id()),
            body,
            options.command,
            options.stream_reconnect_policy,
        )
        .await
    }

    pub async fn cancel(
        &self,
        target: DeliveryCancelTarget,
        options: DeliveryCommandOptions,
    ) -> Result<Delivery, DeliveryDispatchError> {
        let mut body = JsonObject::new();
        match target {
            DeliveryCancelTarget::Current => {}
            DeliveryCancelTarget::Turn(id) if !id.is_empty() => {
                body.insert("turnId".into(), id.into());
            }
            DeliveryCancelTarget::Turn(_) => {
                return Err(DeliveryDispatchError::Invalid(
                    "turnId must not be empty".into(),
                ));
            }
            DeliveryCancelTarget::NoTurn => {
                body.insert("turnId".into(), JsonValue::Null);
            }
        }
        self.command(
            &create_eve_session_cancel_route_path(self.id()),
            body,
            options,
        )
        .await
    }

    pub async fn clear(
        &self,
        options: DeliveryCommandOptions,
    ) -> Result<Delivery, DeliveryDispatchError> {
        self.command(
            &create_eve_session_clear_route_path(self.id()),
            JsonObject::new(),
            options,
        )
        .await
    }
    pub async fn compact(
        &self,
        options: DeliveryCommandOptions,
    ) -> Result<Delivery, DeliveryDispatchError> {
        self.command(
            &create_eve_session_compact_route_path(self.id()),
            JsonObject::new(),
            options,
        )
        .await
    }
    pub async fn end(
        &self,
        reason: Option<String>,
        options: DeliveryCommandOptions,
    ) -> Result<Delivery, DeliveryDispatchError> {
        let mut body = JsonObject::new();
        if let Some(reason) = reason {
            body.insert("reason".into(), reason.into());
        }
        self.command(&create_eve_session_end_route_path(self.id()), body, options)
            .await
    }

    async fn command(
        &self,
        path: &str,
        body: JsonObject,
        options: DeliveryCommandOptions,
    ) -> Result<Delivery, DeliveryDispatchError> {
        self.command_with_policy(path, body, options, None).await
    }

    async fn command_with_policy(
        &self,
        path: &str,
        body: JsonObject,
        options: DeliveryCommandOptions,
        policy: Option<crate::open_stream::StreamReconnectPolicy>,
    ) -> Result<Delivery, DeliveryDispatchError> {
        let stream_headers = options.headers.clone();
        let receipt = dispatch(&self.context, path, Some(self.id()), body, options, true)
            .await?
            .receipt()?;
        self.delivery_with_policy(receipt, policy, stream_headers)
    }

    /// Reattaches a receipt without dispatching work or using this handle's run-ahead cursor.
    pub fn delivery(&self, receipt: DeliveryReceipt) -> Result<Delivery, DeliveryDispatchError> {
        self.delivery_with_policy(receipt, None, None)
    }

    fn delivery_with_policy(
        &self,
        receipt: DeliveryReceipt,
        policy: Option<crate::open_stream::StreamReconnectPolicy>,
        headers: Option<Vec<(String, String)>>,
    ) -> Result<Delivery, DeliveryDispatchError> {
        if !receipt.belongs_to(self.id()) {
            return Err(DeliveryDispatchError::Invalid(
                "receipt does not belong to this session".into(),
            ));
        }
        let session = self.clone();
        Delivery::new(
            receipt,
            Arc::new(move |read| {
                session.lines(
                    0,
                    DeliveryStreamOptions {
                        signal: read.signal,
                        stream_reconnect_policy: policy.clone(),
                        headers: headers.clone(),
                        ..Default::default()
                    },
                )
            }),
        )
        .map(|delivery| delivery.with_cursor(self.next_line.clone()))
        .map_err(|error| DeliveryDispatchError::Invalid(error.to_string()))
    }

    pub(crate) fn lines(&self, start: i64, options: DeliveryStreamOptions) -> DeliveryLineStream {
        follow_lines(
            self.context.clone(),
            self.session_id.clone(),
            start,
            options,
        )
    }

    /// Captures a finite prefix without advancing this handle, retaining empty-line coverage.
    pub async fn snapshot(
        &self,
        read: crate::delivery_stream::DeliveryReadOptions,
    ) -> Result<DeliverySessionSnapshot, DeliveryObservationError> {
        let mut source = self.lines(
            0,
            DeliveryStreamOptions {
                follow: false,
                signal: read.signal.clone(),
                ..Default::default()
            },
        );
        let mut facts = Vec::new();
        let mut state = self.state();
        state.next_line = 0;
        while let Some(line) = source.next().await {
            let line = line?;
            require_active(read.signal.as_ref())?;
            state.next_line = line.next_line;
            facts.extend(line.facts);
        }
        require_active(read.signal.as_ref())?;
        Ok(DeliverySessionSnapshot {
            facts,
            session: state,
        })
    }

    /// Advances only through complete handled lines, including unknown stored source slots.
    pub fn stream(&self, options: DeliveryStreamOptions) -> DeliveryFactStream {
        let start = options
            .start_index
            .unwrap_or_else(|| self.next_line.load(Ordering::SeqCst) as i64);
        let mut source = self.lines(start, options.clone());
        let next_line = self.next_line.clone();
        Box::pin(async_stream::try_stream! {
            while let Some(read) = source.next().await {
                let read = read?;
                require_active(options.signal.as_ref())?;
                if read.facts.is_empty() { next_line.fetch_max(read.next_line, Ordering::SeqCst); }
                for fact in read.facts {
                    require_active(options.signal.as_ref())?;
                    if fact.meta.end_of_line { next_line.fetch_max(read.next_line, Ordering::SeqCst); }
                    yield fact;
                }
            }
        })
    }
}

fn message_body(
    message: UserContent,
    options: DeliverySendOptions,
    creating: bool,
) -> Result<(JsonObject, DeliveryCommandOptions), DeliveryDispatchError> {
    if matches!(&message, UserContent::Text(text) if text.is_empty()) {
        return Err(DeliveryDispatchError::Invalid(
            "message must not be empty".into(),
        ));
    }
    let mut body = JsonObject::new();
    body.insert(
        "message".into(),
        serde_json::to_value(message).expect("message serializes"),
    );
    let send = options.options;
    if !creating && let Some(policy) = send.turn_policy {
        body.insert("turnPolicy".into(), policy.as_str().into());
    }
    if let Some(policy) = send.task_delivery_policy {
        body.insert(
            "taskDeliveryPolicy".into(),
            serde_json::to_value(policy).expect("policy serializes"),
        );
    }
    if let Some(context) = send.client_context {
        body.insert(
            "clientContext".into(),
            serde_json::to_value(context).expect("context serializes"),
        );
    }
    if let Some(schema) = send.output_schema {
        body.insert("outputSchema".into(), JsonValue::Object(schema));
    }
    Ok((
        body,
        DeliveryCommandOptions {
            signal: send.signal,
            headers: send.headers,
            idempotency_key: options.idempotency_key,
        },
    ))
}

struct Accepted {
    session_id: String,
    delivery_id: Option<String>,
}
impl Accepted {
    fn receipt(self) -> Result<DeliveryReceipt, DeliveryDispatchError> {
        let Some(delivery_id) = self.delivery_id else {
            return Err(DeliveryDispatchError::PotentiallyCommitted {
                session_id: Some(self.session_id),
                delivery_id: None,
                reason: "mandatory delivery identity missing".into(),
            });
        };
        Ok(DeliveryReceipt {
            session_id: self.session_id,
            delivery_id,
        })
    }
}

async fn dispatch(
    context: &SessionContext,
    path: &str,
    expected: Option<&str>,
    mut body: JsonObject,
    options: DeliveryCommandOptions,
    require_delivery: bool,
) -> Result<Accepted, DeliveryDispatchError> {
    if options
        .signal
        .as_ref()
        .is_some_and(CancelSignal::is_cancelled)
    {
        return Err(DeliveryDispatchError::Aborted);
    }
    if let Some(key) = options.idempotency_key {
        adam_protocol::session::validate_delivery_idempotency_key(Some(&key))
            .map_err(|error| DeliveryDispatchError::Invalid(error.to_string()))?;
        body.insert("idempotencyKey".into(), key.into());
    }
    let headers = profile_headers(options.headers.unwrap_or_default());
    let response = send_session_json(
        context,
        path,
        Some(JsonValue::Object(body)),
        Some(headers),
        options.signal,
    )
    .await
    .map_err(|error| match error {
        crate::session_controls::SessionJsonDispatchError::NotDispatched => {
            DeliveryDispatchError::Aborted
        }
        crate::session_controls::SessionJsonDispatchError::Attempted(error) => {
            DeliveryDispatchError::PotentiallyCommitted {
                session_id: expected.map(str::to_owned),
                delivery_id: None,
                reason: error.to_string(),
            }
        }
    })?;
    let status = response.status;
    let response_headers = response.headers.clone();
    let version_ok = response.header(EVE_STREAM_VERSION_HEADER) == Some("27");
    let header_session = response.header(EVE_SESSION_ID_HEADER).map(str::to_owned);
    let text =
        response
            .text()
            .await
            .map_err(|error| DeliveryDispatchError::PotentiallyCommitted {
                session_id: expected.map(str::to_owned).or(header_session.clone()),
                delivery_id: None,
                reason: error.to_string(),
            })?;
    let value: JsonValue = serde_json::from_str(&text).unwrap_or(JsonValue::Null);
    let body_session = value
        .get("sessionId")
        .and_then(JsonValue::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_owned);
    let session_id = body_session
        .clone()
        .or(header_session.clone())
        .or_else(|| expected.map(str::to_owned));
    let delivery_id = value
        .get("deliveryId")
        .and_then(JsonValue::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_owned);
    // Only a profile-aware refusal is a known pre-admission failure. Old peers and server
    // errors can have accepted the work before losing their ACK.
    let pre_admission_refusal = version_ok
        && value.get("ok").and_then(JsonValue::as_bool) == Some(false)
        && matches!(
            value.get("code").and_then(JsonValue::as_str),
            Some(
                "DELIVERY_PROFILE_UNSUPPORTED"
                    | "DELIVERY_SESSION_UNSUPPORTED"
                    | "DELIVERY_INVALID_INPUT"
                    | "DELIVERY_NOT_AUTHORIZED"
            )
        );
    if !(200..300).contains(&status) && pre_admission_refusal {
        return Err(ClientError::new(status, text, response_headers).into());
    }
    let valid = (200..300).contains(&status)
        && version_ok
        && value.get("ok").and_then(JsonValue::as_bool) == Some(true)
        && value.get("status").and_then(JsonValue::as_str) == Some("accepted")
        && body_session
            .as_deref()
            .is_some_and(adam_protocol::delivery_receipt::is_receipt_identifier)
        && header_session
            .as_deref()
            .is_none_or(|header| Some(header) == body_session.as_deref())
        && delivery_id
            .as_deref()
            .is_none_or(adam_protocol::delivery_receipt::is_receipt_identifier)
        && session_id
            .as_deref()
            .is_some_and(|id| expected.is_none_or(|expected| id == expected))
        && (!require_delivery || delivery_id.is_some());
    if !valid {
        return Err(DeliveryDispatchError::PotentiallyCommitted {
            session_id,
            delivery_id,
            reason: "missing or mismatched modern command acknowledgement".into(),
        });
    }
    Ok(Accepted {
        session_id: session_id.expect("validated session identity"),
        delivery_id,
    })
}

/// Explicit modern collection; selecting it never converts an existing legacy cursor.
#[derive(Clone)]
pub struct DeliverySessions {
    context: SessionContext,
}
impl DeliverySessions {
    pub(crate) fn new(context: SessionContext) -> Self {
        Self { context }
    }
    pub fn attach(
        &self,
        state: DeliverySessionState,
    ) -> Result<DeliverySession, DeliveryDispatchError> {
        DeliverySession::attach(self.context.clone(), state)
    }
    pub async fn create(
        &self,
        message: UserContent,
        options: DeliverySendOptions,
    ) -> Result<(Delivery, DeliverySession), DeliveryDispatchError> {
        DeliverySession::create(self.context.clone(), message, options).await
    }
    pub async fn prewarm(
        &self,
        options: DeliveryCommandOptions,
    ) -> Result<DeliverySession, DeliveryDispatchError> {
        DeliverySession::prewarm(self.context.clone(), options).await
    }
}

/// A bounded modern prefix with its consumed source coverage.
#[derive(Clone, Debug)]
pub struct DeliverySessionSnapshot {
    pub facts: Vec<adam_protocol::session_lines::SessionStreamFact>,
    pub session: DeliverySessionState,
}
