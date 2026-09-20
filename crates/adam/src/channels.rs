//! Framework channel slots (`channels/eve`, `channels/home`).
//!
//! The channel runtime lives in `adam-channel`; until it is linked, these descriptors carry the
//! route plans the compiler needs so the route composition and CORS derivation stay complete.

use std::any::Any;
use std::sync::Arc;

use adam_definitions::Export;
use adam_definitions::channel::{
    ChannelDescriptor, ChannelExport, ChannelRouteMethod, RouteDescriptor,
};
use adam_protocol::routes::*;

/// A descriptor-only channel export.
#[derive(Clone, Debug)]
pub struct FrameworkChannel {
    pub adapter_kind: String,
    pub routes: Vec<(ChannelRouteMethod, &'static str)>,
}

impl ChannelExport for FrameworkChannel {
    fn describe(&self) -> ChannelDescriptor {
        ChannelDescriptor {
            routes: self
                .routes
                .iter()
                .map(|(method, path)| RouteDescriptor {
                    method: *method,
                    path: (*path).to_string(),
                })
                .collect(),
            cors: None,
            adapter_kind: self.adapter_kind.clone(),
            has_receive: false,
            has_state: false,
            turn_policy: None,
            event_names: vec![],
        }
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
}

/// The eve HTTP channel's routes.
pub fn eve_channel_routes() -> Vec<(ChannelRouteMethod, &'static str)> {
    vec![
        (ChannelRouteMethod::Get, EVE_HEALTH_ROUTE_PATH),
        (ChannelRouteMethod::Get, EVE_INFO_ROUTE_PATH),
        (ChannelRouteMethod::Post, EVE_SESSION_ROUTE_PATH),
        (ChannelRouteMethod::Post, EVE_SESSION_ROUTE_PATTERN),
        (ChannelRouteMethod::Post, EVE_SESSION_CANCEL_ROUTE_PATTERN),
        (ChannelRouteMethod::Post, EVE_SESSION_COMPACT_ROUTE_PATTERN),
        (ChannelRouteMethod::Post, EVE_SESSION_CLEAR_ROUTE_PATTERN),
        (ChannelRouteMethod::Post, EVE_SESSION_RESET_ROUTE_PATTERN),
        (ChannelRouteMethod::Get, EVE_SESSION_STREAM_ROUTE_PATTERN),
        (ChannelRouteMethod::Get, EVE_SUBAGENT_STREAM_ROUTE_PATTERN),
        (ChannelRouteMethod::Post, EVE_CALLBACK_ROUTE_PATTERN),
        (ChannelRouteMethod::Post, EVE_TASK_INPUT_ROUTE_PATTERN),
    ]
}

/// The export for a framework channel slot.
pub fn framework_channel_export(slot: &str) -> Option<Export> {
    let (kind, routes) = match slot {
        "channels/eve" => ("eve", eve_channel_routes()),
        "channels/home" => (
            "home",
            vec![
                (ChannelRouteMethod::Get, "/"),
                (ChannelRouteMethod::Head, "/"),
            ],
        ),
        _ => return None,
    };
    Some(Export::Channel(Arc::new(FrameworkChannel {
        adapter_kind: kind.to_string(),
        routes,
    })))
}
