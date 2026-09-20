//! Subagent stream client: `GET /eve/v1/session/:pid/subagents/:callId/:cid/stream`.
//!
//! eve's TS client has no dedicated file for this route — `client/session-event-stream.ts`'s
//! `SessionEventStream` follows it over a plain `ClientSession` handle constructed with the
//! subagent's child session id, because the subagent stream is wire-identical to a normal
//! session stream once opened (same NDJSON/lease/resume contract), just addressed by a
//! different URL. adam exposes that URL construction explicitly here for callers (a subagent
//! pane in `adam-tui`/`adam-web`) that only know the parent session id, call id, and child
//! session id — not a session handle already attached to the child.

use std::sync::Arc;

use adam_protocol::message::StreamEvent;
use adam_protocol::routes::create_eve_subagent_stream_route_path;

use crate::cancel::CancelSignal;
use crate::client::SessionContext;
use crate::open_stream::{
    CaughtUpCallback, FollowStreamInput, HeaderResolver, OpenStreamError, StreamReconnectPolicy,
    follow_stream_iterable,
};

#[derive(Default)]
pub struct SubagentStreamOptions {
    pub start_index: Option<i64>,
    pub follow: Option<bool>,
    pub stream_reconnect_policy: Option<StreamReconnectPolicy>,
    pub signal: Option<CancelSignal>,
    pub on_caught_up: Option<CaughtUpCallback>,
    pub keep_alive: bool,
}

/// Follows one subagent's durable event stream, transparently reconnecting with the same policy
/// as [`crate::session::ClientSession::stream`].
pub fn follow_subagent_stream(
    context: &SessionContext,
    parent_session_id: &str,
    call_id: &str,
    child_session_id: &str,
    options: SubagentStreamOptions,
) -> Result<
    impl futures::Stream<Item = Result<StreamEvent, OpenStreamError>> + Send + 'static,
    OpenStreamError,
> {
    let start_index = options.start_index.unwrap_or(0);
    if options.follow == Some(false) && start_index < 0 {
        return Err(OpenStreamError::NegativeStartIndexWithoutFollow);
    }
    let route_path =
        create_eve_subagent_stream_route_path(parent_session_id, call_id, child_session_id);
    let context_for_headers = context.clone();
    let resolve_headers: HeaderResolver = Arc::new(move || {
        let context = context_for_headers.clone();
        Box::pin(async move { context.resolve_headers(None).await })
    });
    Ok(follow_stream_iterable(
        FollowStreamInput {
            host: context.host.clone(),
            route_path,
            start_index,
            follow: options.follow,
            keep_alive: options.keep_alive,
            resolve_headers,
            redirect: context.redirect,
            signal: options.signal,
            stream_reconnect_policy: options.stream_reconnect_policy,
            resolve_reconnect_policy: None,
            on_caught_up: options.on_caught_up,
            stream_read_idle_timeout_ms: None,
        },
        context.transport.clone(),
        context.sleeper.clone(),
    ))
}
