//! Reserved host HTTP routes channels may not shadow (`framework/host-inventory.ts`).

use adam_protocol::routes::{
    EVE_DEV_DISPATCH_SCHEDULE_ROUTE_PATTERN, EVE_DEV_RUNTIME_ARTIFACTS_REBUILD_ROUTE_PATH,
    EVE_DEV_RUNTIME_ARTIFACTS_RESUME_ROUTE_PATH, EVE_DEV_RUNTIME_ARTIFACTS_ROUTE_PATH,
    EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH, EVE_PRODUCTION_CRON_ROUTE_PATTERN,
};

/// Route the durable queue-triggered workflow function is served on.
pub const EVE_WORKFLOW_FLOW_ROUTE_PATH: &str = "/.well-known/workflow/v1/flow";
/// Development world RPC route served by the dev supervisor.
pub const DEVELOPMENT_WORKFLOW_WORLD_ROUTE: &str = "/eve/v1/dev/internal/workflow-world";
/// Development world stream route.
pub const DEVELOPMENT_WORKFLOW_STREAM_ROUTE: &str = "/eve/v1/dev/internal/workflow-world/stream";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostHttpMethod {
    All,
    Get,
    Post,
}

impl HostHttpMethod {
    pub fn as_str(self) -> &'static str {
        match self {
            HostHttpMethod::All => "ALL",
            HostHttpMethod::Get => "GET",
            HostHttpMethod::Post => "POST",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostCapability {
    Workflow,
    Development,
    Schedule,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HostHttpRegistration {
    pub capability: HostCapability,
    pub method: HostHttpMethod,
    pub path: &'static str,
    pub reservation_only: bool,
}

pub const HOST_HTTP_INVENTORY: &[HostHttpRegistration] = &[
    HostHttpRegistration {
        capability: HostCapability::Workflow,
        method: HostHttpMethod::All,
        path: EVE_WORKFLOW_FLOW_ROUTE_PATH,
        reservation_only: false,
    },
    HostHttpRegistration {
        capability: HostCapability::Development,
        method: HostHttpMethod::Get,
        path: EVE_DEV_RUNTIME_ARTIFACTS_ROUTE_PATH,
        reservation_only: false,
    },
    HostHttpRegistration {
        capability: HostCapability::Development,
        method: HostHttpMethod::Get,
        path: EVE_DEV_RUNTIME_ARTIFACTS_REBUILD_ROUTE_PATH,
        reservation_only: false,
    },
    HostHttpRegistration {
        capability: HostCapability::Development,
        method: HostHttpMethod::Post,
        path: EVE_DEV_RUNTIME_ARTIFACTS_REBUILD_ROUTE_PATH,
        reservation_only: false,
    },
    HostHttpRegistration {
        capability: HostCapability::Development,
        method: HostHttpMethod::Post,
        path: EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH,
        reservation_only: false,
    },
    HostHttpRegistration {
        capability: HostCapability::Development,
        method: HostHttpMethod::Post,
        path: EVE_DEV_RUNTIME_ARTIFACTS_RESUME_ROUTE_PATH,
        reservation_only: false,
    },
    HostHttpRegistration {
        capability: HostCapability::Development,
        method: HostHttpMethod::All,
        path: DEVELOPMENT_WORKFLOW_WORLD_ROUTE,
        reservation_only: false,
    },
    HostHttpRegistration {
        capability: HostCapability::Development,
        method: HostHttpMethod::All,
        path: DEVELOPMENT_WORKFLOW_STREAM_ROUTE,
        reservation_only: false,
    },
    HostHttpRegistration {
        capability: HostCapability::Schedule,
        method: HostHttpMethod::Post,
        path: EVE_DEV_DISPATCH_SCHEDULE_ROUTE_PATTERN,
        reservation_only: false,
    },
    HostHttpRegistration {
        capability: HostCapability::Schedule,
        method: HostHttpMethod::All,
        path: EVE_PRODUCTION_CRON_ROUTE_PATTERN,
        reservation_only: true,
    },
];
