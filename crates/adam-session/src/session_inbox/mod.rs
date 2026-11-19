//! The session inbox (`execution/session-inbox/*`): hook-token addressing, the decode-or-fail
//! payload union, the ordered reader over every claimed address, and the ingress-side resume.

pub mod address;
pub mod inbox;
pub mod protocol;
pub mod release_step;
pub mod resume;

pub use address::*;
pub use inbox::{
    ReceivedSessionInboxPayload, SessionInbox, SessionInboxPayload, is_delivery, is_interrupt,
    is_workflow_message,
};
pub use protocol::*;
