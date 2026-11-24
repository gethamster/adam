//! Exact-position local descendant observation after the route verifies root ownership.

use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::routes::RouteHandlerArgs;
use adam_channel::session::Session;
use adam_protocol::descendant_observation::{
    DescendantHop, EVE_OBSERVATION_KEY_HEADER, local_observation_key, parse_descendant_path,
    recorded_child,
};
use adam_protocol::routes::create_eve_session_stream_route_path;
use http::StatusCode;
use serde_json::json;
use std::collections::BTreeSet;
use std::time::Duration;

const RESOLUTION_TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) async fn descendant_stream_response(
    request: ChannelRequest,
    args: RouteHandlerArgs,
    root: Session,
) -> ChannelResponse {
    let raw = request.query("children");
    let path = match parse_descendant_path(raw.as_deref()) {
        Ok(path) => path,
        Err(_) => return unavailable("invalid_descendant_path", StatusCode::BAD_REQUEST),
    };
    let resolution = resolve(&request, &args, root, &path);
    tokio::select! {
        biased;
        _=request.abort.cancelled()=>unavailable("descendant_unavailable",StatusCode::NOT_FOUND),
        outcome=tokio::time::timeout(RESOLUTION_TIMEOUT,resolution)=>match outcome {
            Ok(Ok(response))=>response,
            Ok(Err(error))=>{
                let response=crate::request::session_history_error_response(error.as_ref());
                if response.status==StatusCode::GONE{response}else{unavailable("descendant_unavailable",StatusCode::NOT_FOUND)}
            }
            Err(_)=>unavailable("descendant_unavailable",StatusCode::NOT_FOUND),
        }
    }
}

async fn resolve(
    request: &ChannelRequest,
    args: &RouteHandlerArgs,
    root: Session,
    path: &[DescendantHop],
) -> Result<ChannelResponse, crate::BoxError> {
    let mut parent = root;
    let mut ancestry = BTreeSet::from([parent.id.clone()]);
    for hop in path {
        let Some(record) = parent.get_session_history_record(hop.position).await? else {
            return Ok(unavailable("descendant_unavailable", StatusCode::NOT_FOUND));
        };
        let Some(opened) = recorded_child(&record, &hop.session_id) else {
            return Ok(unavailable("descendant_unavailable", StatusCode::NOT_FOUND));
        };
        // A remote URL, proxy path, or caller-supplied stream cannot trigger credential lookup.
        // Its current remote binding/forwarding contract must be verified before enabling it.
        if opened.stream != create_eve_session_stream_route_path(&hop.session_id) {
            return Ok(unavailable("unsupported", StatusCode::UNPROCESSABLE_ENTITY));
        }
        if !ancestry.insert(hop.session_id.clone()) {
            return Ok(unavailable("cycle", StatusCode::UNPROCESSABLE_ENTITY));
        }
        parent = (args.attach_session)(&hop.session_id);
    }
    let response = crate::request::create_delivery_stream_response(request, &parent).await;
    Ok(if response.status.is_success() {
        response.with_header(
            EVE_OBSERVATION_KEY_HEADER,
            &local_observation_key(&parent.id),
        )
    } else {
        response
    })
}

pub(crate) fn unavailable(code: &str, status: StatusCode) -> ChannelResponse {
    ChannelResponse::json(
        status,
        &json!({"ok":false,"code":code,"error":"Descendant history is unavailable."}),
    )
    .with_header("cache-control", "no-store")
}
