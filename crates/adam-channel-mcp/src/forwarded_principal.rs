//! MCP's bounded header boundary; principal parsing and trust stay owned by the shared gate.
use adam_channel::forwarded_principal::{
    ResolveForwardedPrincipalInput, TrustedForwarders, resolve_forwarded_principal,
};
use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::mcp_forwarded_principal::{
    FORWARDED_PRINCIPAL_HEADER, decode_forwarded_principal_header,
};
use adam_protocol::{JsonObject, SessionAuthContext};
use http::StatusCode;

#[derive(Clone)]
pub(crate) struct McpRequestPrincipals {
    pub current: SessionAuthContext,
    pub initiator: SessionAuthContext,
}

pub(crate) async fn resolve_mcp_request_principals(
    request: &ChannelRequest,
    route: &SessionAuthContext,
    trusted: Option<&TrustedForwarders>,
) -> Result<McpRequestPrincipals, Box<ChannelResponse>> {
    let values = request.headers.get_all(FORWARDED_PRINCIPAL_HEADER);
    let mut values = values.iter();
    let Some(value) = values.next() else {
        return Ok(McpRequestPrincipals {
            current: route.clone(),
            initiator: route.clone(),
        });
    };
    let Some(trusted) = trusted else {
        return Err(failure(
            StatusCode::FORBIDDEN,
            "This deployment does not accept a forwarded principal.",
        ));
    };
    if route.principal_type == "anonymous" {
        return Err(failure(
            StatusCode::FORBIDDEN,
            "An anonymous caller cannot forward a principal. Authenticate it.",
        ));
    }
    if values.next().is_some() {
        return Err(failure(
            StatusCode::BAD_REQUEST,
            "The eve-forwarded-principal header must occur once.",
        ));
    }
    let encoded = value.to_str().map_err(|_| {
        failure(
            StatusCode::BAD_REQUEST,
            "The eve-forwarded-principal header must be unpadded base64url.",
        )
    })?;
    let decoded = decode_forwarded_principal_header(encoded)
        .map_err(|message| failure(StatusCode::BAD_REQUEST, &message))?;
    let mut payload = JsonObject::new();
    payload.insert("forwardedPrincipal".into(), decoded);
    let resolved = resolve_forwarded_principal(ResolveForwardedPrincipalInput {
        trusted_forwarders: Some(trusted),
        forwarder: route,
        payload: &payload,
    })
    .await?;
    Ok(McpRequestPrincipals {
        current: resolved.auth().clone(),
        initiator: resolved
            .initiator_auth()
            .cloned()
            .unwrap_or_else(|| route.clone()),
    })
}
fn failure(status: StatusCode, message: &str) -> Box<ChannelResponse> {
    Box::new(ChannelResponse::json(
        status,
        &serde_json::json!({"error":message,"ok":false}),
    ))
}
