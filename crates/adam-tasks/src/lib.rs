//! `adam-tasks`: eve's executor-neutral task kernel (`packages/eve/src/tasks/*`) plus the
//! workflow tool run registry it reads (`harness/workflow-tool-runs.ts`) and the pure outcome
//! helpers from `execution/tools/workflow/owner-inbox.ts`.
//!
//! The crate depends on `adam-protocol` only. It knows nothing about subagents, sandboxes or the
//! harness: tasks are identified by opaque metadata, their input requests are opaque JSON, and
//! the session state map is a plain JSON object. That boundary is enforced by
//! `cargo xtask check-deps`.

pub mod cohorts;
pub mod delivery_context;
pub mod delivery_policy;
pub mod empty_delivery;
pub mod error;
pub mod inbox_token;
pub mod json;
pub mod notification;
pub mod outcome;
pub mod task_id;
pub mod transitions;
pub mod workflow_tool_runs;

pub use cohorts::*;
pub use delivery_context::*;
pub use delivery_policy::*;
pub use empty_delivery::*;
pub use error::*;
pub use inbox_token::*;
pub use json::*;
pub use notification::*;
pub use outcome::*;
pub use task_id::*;
pub use transitions::*;
pub use workflow_tool_runs::*;
