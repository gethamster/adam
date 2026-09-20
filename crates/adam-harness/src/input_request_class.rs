//! `harness/input-request-class.ts`.

use adam_protocol::{InputRequest, InputRequestKind};

/// True when the request gates a tool call.
pub fn is_approval_request(request: &InputRequest) -> bool {
    request.kind == InputRequestKind::ToolApproval
}

/// Behavioral class of a pending input request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InputRequestClass {
    /// Must be explicitly answered before the turn can move on.
    Required,
    /// A plain follow-up message counts as the user moving on.
    Dismissable,
}

pub fn classify_input_request(request: &InputRequest) -> InputRequestClass {
    match request.kind {
        InputRequestKind::ToolApproval | InputRequestKind::SessionLimit => {
            InputRequestClass::Required
        }
        InputRequestKind::Question => InputRequestClass::Dismissable,
    }
}
