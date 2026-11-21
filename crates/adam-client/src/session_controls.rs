//! Cancel/clear/compact/end and compatibility reset calls against `/eve/v1/session/:id/*` (`client/session-controls.ts`).

use adam_protocol::command_results::{
    CancelTurnResponse, CancelTurnResult, ResetResponse, ResetSessionResult,
    SessionMaintenanceResponse, SessionMaintenanceResult,
};
use adam_protocol::routes::{
    create_eve_session_cancel_route_path, create_eve_session_clear_route_path,
    create_eve_session_compact_route_path, create_eve_session_end_route_path,
    create_eve_session_reset_route_path,
};
use bytes::Bytes;

use crate::cancel::CancelSignal;
use crate::client::SessionContext;
use crate::client_error::ClientError;
use crate::transport::TransportRequest;

#[derive(Debug, thiserror::Error)]
pub enum SessionControlError {
    #[error(transparent)]
    Client(#[from] ClientError),
    #[error(transparent)]
    Transport(#[from] crate::transport::TransportError),
    #[error("{0}")]
    Invalid(String),
}

pub struct CancelOptions {
    pub signal: Option<CancelSignal>,
    pub tasks: Option<bool>,
    pub turn_id: Option<String>,
}

pub async fn cancel_client_session(
    ctx: &SessionContext,
    session_id: &str,
    options: Option<CancelOptions>,
) -> Result<CancelTurnResult, SessionControlError> {
    let mut body = serde_json::Map::new();
    let signal = options.as_ref().and_then(|o| o.signal.clone());
    if let Some(options) = &options {
        if let Some(tasks) = options.tasks {
            body.insert("tasks".into(), serde_json::Value::Bool(tasks));
        }
        if let Some(turn_id) = &options.turn_id {
            body.insert("turnId".into(), serde_json::Value::String(turn_id.clone()));
        }
    }
    let payload = post_json(
        ctx,
        "Cancel",
        &create_eve_session_cancel_route_path(session_id),
        Some(body),
        signal,
    )
    .await?;
    let response: CancelTurnResponse = serde_json::from_value(payload).map_err(|_| {
        SessionControlError::Invalid("Cancel route returned an invalid response.".into())
    })?;
    if let CancelTurnResult::Accepted {
        session_id: returned,
    } = &response.result
        && returned != session_id
    {
        return Err(SessionControlError::Invalid(
            "Cancel route returned an invalid response.".into(),
        ));
    }
    Ok(response.result)
}

pub async fn clear_client_session(
    ctx: &SessionContext,
    session_id: &str,
) -> Result<SessionMaintenanceResult, SessionControlError> {
    clear_client_session_with_signal(ctx, session_id, None).await
}

pub(crate) async fn clear_client_session_with_signal(
    ctx: &SessionContext,
    session_id: &str,
    signal: Option<CancelSignal>,
) -> Result<SessionMaintenanceResult, SessionControlError> {
    let payload = post_json(
        ctx,
        "Clear",
        &create_eve_session_clear_route_path(session_id),
        None,
        signal,
    )
    .await?;
    let response: SessionMaintenanceResponse = serde_json::from_value(payload).map_err(|_| {
        SessionControlError::Invalid("Clear route returned an invalid response.".into())
    })?;
    validate_maintenance(&response.result, session_id, "Clear")?;
    Ok(response.result)
}

pub async fn compact_client_session(
    ctx: &SessionContext,
    session_id: &str,
) -> Result<SessionMaintenanceResult, SessionControlError> {
    compact_client_session_with_signal(ctx, session_id, None).await
}

pub(crate) async fn compact_client_session_with_signal(
    ctx: &SessionContext,
    session_id: &str,
    signal: Option<CancelSignal>,
) -> Result<SessionMaintenanceResult, SessionControlError> {
    let payload = post_json(
        ctx,
        "Compact",
        &create_eve_session_compact_route_path(session_id),
        None,
        signal,
    )
    .await?;
    let response: SessionMaintenanceResponse = serde_json::from_value(payload).map_err(|_| {
        SessionControlError::Invalid("Compact route returned an invalid response.".into())
    })?;
    validate_maintenance(&response.result, session_id, "Compact")?;
    Ok(response.result)
}

fn validate_maintenance(
    result: &SessionMaintenanceResult,
    session_id: &str,
    op: &str,
) -> Result<(), SessionControlError> {
    if let SessionMaintenanceResult::Accepted {
        session_id: returned,
    } = result
        && returned != session_id
    {
        return Err(SessionControlError::Invalid(format!(
            "{op} route returned an invalid response."
        )));
    }
    Ok(())
}

pub struct ResetOptions {
    pub reason: Option<String>,
    pub signal: Option<CancelSignal>,
}

/// End options retain the compatibility reset reason/cancellation shape.
pub type EndOptions = ResetOptions;

pub async fn end_client_session(
    ctx: &SessionContext,
    session_id: &str,
    options: Option<EndOptions>,
) -> Result<adam_protocol::EndSessionResult, SessionControlError> {
    retire_client_session(
        ctx,
        session_id,
        options,
        "End",
        &create_eve_session_end_route_path(session_id),
    )
    .await
}

pub async fn reset_client_session(
    ctx: &SessionContext,
    session_id: &str,
    options: Option<ResetOptions>,
) -> Result<ResetSessionResult, SessionControlError> {
    retire_client_session(
        ctx,
        session_id,
        options,
        "Reset",
        &create_eve_session_reset_route_path(session_id),
    )
    .await
}

async fn retire_client_session(
    ctx: &SessionContext,
    session_id: &str,
    options: Option<ResetOptions>,
    operation: &str,
    path: &str,
) -> Result<ResetSessionResult, SessionControlError> {
    let mut body = serde_json::Map::new();
    let signal = options.as_ref().and_then(|o| o.signal.clone());
    if let Some(reason) = options.and_then(|o| o.reason) {
        body.insert("reason".into(), serde_json::Value::String(reason));
    }
    let payload = post_json(ctx, operation, path, Some(body), signal).await?;
    let response: ResetResponse = serde_json::from_value(payload).map_err(|_| {
        SessionControlError::Invalid(format!("{operation} route returned an invalid response."))
    })?;
    if let ResetSessionResult::Reset {
        previous_session_id,
    } = &response.result
        && previous_session_id != session_id
    {
        return Err(SessionControlError::Invalid(format!(
            "{operation} route returned an invalid response."
        )));
    }
    Ok(response.result)
}

/// The transport boundary distinguishes local cancellation from an attempted mutation.
#[derive(Debug)]
pub(crate) enum SessionJsonDispatchError {
    NotDispatched,
    Attempted(crate::transport::TransportError),
}
impl SessionJsonDispatchError {
    pub(crate) fn into_transport(self) -> crate::transport::TransportError {
        match self {
            Self::NotDispatched => crate::transport::TransportError::Aborted,
            Self::Attempted(error) => error,
        }
    }
}
impl From<SessionJsonDispatchError> for SessionControlError {
    fn from(error: SessionJsonDispatchError) -> Self {
        Self::Transport(error.into_transport())
    }
}

/// Shared JSON transport for both stream profiles. It never retries a mutation.
pub(crate) async fn send_session_json(
    ctx: &SessionContext,
    path: &str,
    body: Option<serde_json::Value>,
    per_request: Option<Vec<(String, String)>>,
    signal: Option<CancelSignal>,
) -> Result<crate::transport::TransportResponse, SessionJsonDispatchError> {
    if signal.as_ref().is_some_and(CancelSignal::is_cancelled) {
        return Err(SessionJsonDispatchError::NotDispatched);
    }
    let mut headers = ctx.resolve_headers(per_request).await;
    if signal.as_ref().is_some_and(CancelSignal::is_cancelled) {
        return Err(SessionJsonDispatchError::NotDispatched);
    }
    headers.push(("content-type".into(), "application/json".into()));
    let mut request = TransportRequest::post(crate::url::create_client_url(&ctx.host, path, None))
        .headers(headers)
        .redirect(ctx.redirect);
    if let Some(body) = body {
        request = request.body(Bytes::from(
            serde_json::to_vec(&body).expect("JSON value serializes"),
        ));
    }
    if let Some(signal) = signal {
        request = request.signal(signal);
    }
    ctx.transport
        .send(request)
        .await
        .map_err(SessionJsonDispatchError::Attempted)
}

async fn post_json(
    ctx: &SessionContext,
    operation: &str,
    path: &str,
    body: Option<serde_json::Map<String, serde_json::Value>>,
    signal: Option<CancelSignal>,
) -> Result<serde_json::Value, SessionControlError> {
    let response =
        send_session_json(ctx, path, body.map(serde_json::Value::Object), None, signal).await?;
    let status = response.status;
    let response_headers = response.headers.clone();
    let text = response.text().await?;
    if !(200..300).contains(&status) {
        return Err(ClientError::new(status, text, response_headers).into());
    }
    serde_json::from_str(&text).map_err(|_| {
        SessionControlError::Invalid(format!(
            "{operation} route returned invalid JSON ({status})."
        ))
    })
}
