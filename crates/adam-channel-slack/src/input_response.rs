//! HITL response admission (`public/channels/slack/input-response.ts`).

use adam_protocol::{JsonObject, JsonValue, SessionAuthContext};

use crate::api::{SlackBindingInput, build_slack_binding};
use crate::auth::{SlackAuthContextInput, build_slack_auth_context};
use crate::hitl::{SlackHitlAction, derive_hitl_response};
use crate::interactions::InteractionHandlerDeps;
use crate::slack_channel::{
    SlackInputResponseAdmission, SlackInputResponseContext, SlackInputResponseSubmission,
};

/// State patch recording which Slack user answered a tool approval, so later approval-candidate
/// feedback and the answered-card attribution can name them.
///
/// Returns `None` unless the submission is a block-actions click that settled a tool approval and
/// the admission hook returned an authenticated principal.
pub fn approval_responder_state_patch(
    submission: &SlackInputResponseSubmission,
    auth: Option<&SessionAuthContext>,
) -> Option<JsonObject> {
    let SlackInputResponseSubmission::BlockActions { actions, user, .. } = submission else {
        return None;
    };
    let principal_id = auth.map(|auth| auth.principal_id.clone())?;
    let settles_approval = actions.iter().any(|action| {
        derive_hitl_response(&SlackHitlAction {
            action_id: action.action_id.clone(),
            value: action.value.clone(),
            selected_option_value: action.selected_option_value.clone(),
        })
        .and_then(|derived| derived.kind)
        .is_some()
    });
    if !settles_approval {
        return None;
    }

    let mut responders = JsonObject::new();
    responders.insert(principal_id, JsonValue::String(user.id.clone()));
    let mut patch = JsonObject::new();
    patch.insert(
        "approvalResponderUsers".to_string(),
        JsonValue::Object(responders),
    );
    Some(patch)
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
