//! Framework channel slots (`framework/sources/modules/{eve-channel,home-channel}.ts`).
//!
//! These are the real runtime channels, not descriptors: the compiled manifest's channel route
//! plan and the resolved runtime bundle both load them through the same
//! [`framework_channel_export`] hook, so `<bin> adam-compile` and `<bin> serve` can never
//! disagree about what `channels/eve` is.

use std::sync::atomic::{AtomicBool, Ordering};

use adam_channel::define_channel::{ChannelDefinition, define_channel};
use adam_channel::route_context::HomeRouteMetadata;
use adam_channel::routes::{get, head};
use adam_channel_auth::{AuthFn, local_dev, local_dev_session_auth_context, placeholder_auth};
use adam_channel_eve::channel::eve_channel;
use adam_channel_eve::types::EveChannelInput;
use adam_definitions::Export;

/// Set by `<bin> serve --dev` (and by `adam dev`) so the framework eve channel authenticates a
/// `local-dev` principal without the process having to mutate its own environment.
static DEVELOPMENT_MODE: AtomicBool = AtomicBool::new(false);

/// Marks this process as a development server for the framework auth defaults.
pub fn set_development_mode(enabled: bool) {
    DEVELOPMENT_MODE.store(enabled, Ordering::Relaxed);
}

/// Whether this process was started as a development server.
pub fn is_development_mode() -> bool {
    DEVELOPMENT_MODE.load(Ordering::Relaxed)
}

/// Authenticates the synthetic `local-dev` principal while this process runs as a development
/// server started by `<bin> serve --dev` / `adam dev`. The environment-driven half of the same
/// rule lives in [`adam_channel_auth::local_dev`], which this sits beside in the default list.
pub fn dev_server_auth() -> AuthFn {
    AuthFn::new(|_| async {
        Ok(if is_development_mode() {
            Some(local_dev_session_auth_context())
        } else {
            None
        })
    })
}

/// The auth walk the framework default `channels/eve` runs.
///
/// eve ships `[vercelOidc(), localDev(), placeholderAuth()]`. adam is not Vercel-hosted
/// (the plan drops every Vercel dependency), so the Vercel OIDC verifier is not a *default*
/// here — authors add it explicitly by writing their own `agent/channels/eve.rs`. What remains
/// is eve's behaviour verbatim: a local development server is trusted, and a production
/// deployment that never replaced the default refuses traffic with
/// `eve_production_auth_not_configured`.
pub fn default_eve_auth() -> Vec<AuthFn> {
    vec![local_dev(), dev_server_auth(), placeholder_auth()]
}

/// The framework default `channels/eve` module.
pub fn default_eve_channel() -> adam_channel::compiled_channel::Channel {
    eve_channel(EveChannelInput::new(default_eve_auth()))
}

/// The framework default `channels/home` module (`GET /` and `HEAD /`).
pub fn default_home_channel() -> adam_channel::compiled_channel::Channel {
    let respond = |request: adam_channel::http::ChannelRequest,
                   args: adam_channel::routes::RouteHandlerArgs| async move {
        let agent_name = args
            .extensions
            .get::<HomeRouteMetadata>()
            .map(|metadata| metadata.agent_name.clone())
            .unwrap_or_else(|| "eve".to_string());
        Ok(adam_host::home::build_home_page_response(
            &agent_name,
            &request,
        ))
    };
    define_channel(ChannelDefinition::<()>::new(vec![
        get("/", respond),
        head("/", respond),
    ]))
}

/// The export for a framework channel slot, shared by the compiler (route plan, descriptors)
/// and the runtime (real handlers).
pub fn framework_channel_export(slot: &str) -> Option<Export> {
    match slot {
        "channels/eve" => Some(default_eve_channel().into_export()),
        "channels/home" => Some(default_home_channel().into_export()),
        _ => None,
    }
}
