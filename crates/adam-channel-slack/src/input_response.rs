//! HITL response admission (`public/channels/slack/input-response.ts`).

use adam_protocol::{JsonObject, SessionAuthContext};

use crate::api::{SlackBindingInput, build_slack_binding};
use crate::auth::{SlackAuthContextInput, build_slack_auth_context};
use crate::interactions::InteractionHandlerDeps;
use crate::slack_channel::{
    SlackInputResponseAdmission, SlackInputResponseContext, SlackInputResponseSubmission,
};

/// Recipient association derived from this accepted signed response, including questions/modals.
pub(crate) fn slack_responder_state_patch(
    submission: &SlackInputResponseSubmission,
    auth: Option<&SessionAuthContext>,
) -> JsonObject {
    crate::auth::with_slack_principal(JsonObject::new(), auth, Some(&submission.user().id))
}

/// Runs the channel's HITL admission hook, returning `None` when the response is rejected.
///
/// A hook failure is logged and treated as rejection, exactly as eve does, so a throwing hook
/// keeps the request pending rather than resuming the session.
pub async fn authorize_input_response(
    channel_id: &str,
    deps: &InteractionHandlerDeps,
    installation_team_id: Option<String>,
    submission: &SlackInputResponseSubmission,
    team_id: Option<String>,
    thread_ts: &str,
) -> Option<SlackInputResponseAdmission> {
    let user = submission.user();
    let default_auth = build_slack_auth_context(SlackAuthContextInput {
        channel_id: channel_id.to_string(),
        installation_team_id: installation_team_id.clone(),
        team_id: team_id.clone(),
        thread_ts: thread_ts.to_string(),
        user_id: user.id.clone(),
        user_name: user.display_name(),
        ..Default::default()
    });
    let binding = build_slack_binding(SlackBindingInput {
        bot_token: deps.config.credentials.bot_token.clone(),
        channel_id: channel_id.to_string(),
        thread_ts: thread_ts.to_string(),
        installation_team_id,
        team_id,
        transport: deps.config.transport.clone(),
        ..Default::default()
    });
    let ctx = SlackInputResponseContext {
        default_auth,
        slack: binding.slack,
        thread: binding.thread,
    };

    match (deps.on_input_response)(ctx, submission.clone()).await {
        Ok(result) => result,
        Err(error) => {
            tracing::error!(error = %error, "HITL input response authorization failed");
            None
        }
    }
}
