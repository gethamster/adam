//! Typed human answers do not end the held turn's sign-ins. Real steering does.
use crate::HarnessResult;
use crate::types::{HarnessEmitFn, HarnessSession, InputTextPolicy, StepInput};

pub(crate) async fn withdraw_for_steering(
    policy: InputTextPolicy,
    session: &HarnessSession,
    input: Option<&StepInput>,
    emit: Option<&HarnessEmitFn>,
) -> HarnessResult<HarnessSession> {
    let Some(input) =
        input.filter(|input| input.message.is_some() && policy.allows_turn_input(Some(input)))
    else {
        return Ok(session.clone());
    };
    let structured = input.input_responses.iter().flatten().next().is_some()
        || input
            .attributed_input_responses
            .iter()
            .flatten()
            .next()
            .is_some();
    if !structured
        && policy.allows_responses(Some(input))
        && let Some(text) = input.answer_text()
    {
        match crate::prompt_selection::next_prompt_head(session, &Default::default()) {
            // Unknown ordering cannot prove that this message ends an unrelated held turn.
            Err(_) => return Ok(session.clone()),
            Ok(Some(head))
                if adam_channel::resolve_text::resolve_text_to_response(text, head.request())
                    .is_some() =>
            {
                return Ok(session.clone());
            }
            _ => {}
        }
    }
    crate::clear_context::withdraw_held_authorizations(session, emit).await
}
