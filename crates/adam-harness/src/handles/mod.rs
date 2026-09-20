//! Delegated agent handles (`subagents/handles/*`): the durable ownership records for children
//! dispatched by a session. They live in the harness because coordination settles them.

pub mod operation_id;
pub mod prompt;
pub mod query;
pub mod store;
pub mod transitions;

pub use operation_id::*;
pub use prompt::*;
pub use query::*;
pub use store::*;
pub use transitions::*;
