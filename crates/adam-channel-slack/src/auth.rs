//! Slack-derived session auth (`public/channels/slack/auth.ts`).

use std::collections::BTreeMap;

use adam_protocol::{AuthAttributeValue, AuthAttributes, JsonObject, SessionAuthContext};

use crate::slack_channel::SlackChannelState;

/// Resolves only the recipient recorded for the event's principal in this Slack thread.
pub fn slack_user_id_for_principal(
    state: &SlackChannelState,
    principal: Option<&str>,
) -> Option<String> {
    state
        .slack_users_by_principal
        .get(principal.filter(|principal| !principal.is_empty())?)
        .cloned()
        .filter(|user| !user.is_empty())
}

/// Only the bound verified platform user may stamp an admitted principal's recipient.
pub(crate) fn with_slack_principal(
    mut state: JsonObject,
    auth: Option<&SessionAuthContext>,
    user: Option<&str>,
) -> JsonObject {
    state.remove("slackUsersByPrincipal");
    let user = user.filter(|user| !user.is_empty());
    state.insert(
        "triggeringUserId".into(),
        user.map_or(adam_protocol::JsonValue::Null, |user| user.into()),
    );
    if let (Some(auth), Some(user)) = (auth.filter(|auth| !auth.principal_id.is_empty()), user) {
        let mut association = JsonObject::new();
        association.insert(auth.principal_id.clone(), user.into());
        state.insert("slackUsersByPrincipal".into(), association.into());
    }
    state
}

/// The authenticator name stamped on every Slack-derived auth context.
pub const SLACK_WEBHOOK_AUTHENTICATOR: &str = "slack-webhook";

/// Inputs for [`build_slack_auth_context`].
#[derive(Clone, Default, PartialEq, Eq)]
pub struct SlackAuthContextInput {
    /// Slack's per-message search capability; does not establish the actor's identity.
    pub action_token: Option<String>,
    /// Slack channel id.
    pub channel_id: String,
    /// Author display name.
    pub full_name: Option<String>,
    /// Whether the author is a bot.
    pub is_bot: bool,
    /// Workspace whose app installation received the event; takes precedence for identity.
    pub installation_team_id: Option<String>,
    /// Slack team id, when the inbound event carried one.
    pub team_id: Option<String>,
    /// Thread root ts.
    pub thread_ts: String,
    /// Slack user id.
    pub user_id: String,
    /// Slack user handle.
    pub user_name: Option<String>,
}

impl std::fmt::Debug for SlackAuthContextInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlackAuthContextInput")
            .field("action_token_present", &self.action_token.is_some())
            .field("channel_id", &self.channel_id)
            .field("full_name", &self.full_name)
            .field("is_bot", &self.is_bot)
            .field("installation_team_id", &self.installation_team_id)
            .field("team_id", &self.team_id)
            .field("thread_ts", &self.thread_ts)
            .field("user_id", &self.user_id)
            .field("user_name", &self.user_name)
            .finish()
    }
}

fn attribute(value: impl Into<String>) -> AuthAttributeValue {
    AuthAttributeValue::One(value.into())
}

/// Returns the Slack user id carried by a Slack-derived auth context.
pub fn slack_user_id_from_auth_context(auth: Option<&SessionAuthContext>) -> Option<String> {
    let auth = auth?;
    if auth.authenticator != SLACK_WEBHOOK_AUTHENTICATOR {
        return None;
    }
    match auth.attributes.get("user_id") {
        Some(AuthAttributeValue::One(value)) if !value.is_empty() => Some(value.clone()),
        _ => None,
    }
}

/// Builds the Slack-derived session auth context used by inbound messages and signed
/// interactivity callbacks.
pub fn build_slack_auth_context(input: SlackAuthContextInput) -> SessionAuthContext {
    let team_id = input.team_id.as_deref().filter(|team| !team.is_empty());
    // Slack Connect/Grid messages and clicks can report different event teams.
    // The receiving installation keeps the same actor identity across both.
    let identity_team_id = input
        .installation_team_id
        .as_deref()
        .filter(|team| !team.is_empty())
        .or(team_id);
    let principal_id = match (identity_team_id, input.is_bot) {
        (Some(team), true) => format!("slack:{team}:bot:{}", input.user_id),
        (Some(team), false) => format!("slack:{team}:{}", input.user_id),
        (None, true) => format!("slack:bot:{}", input.user_id),
        (None, false) => format!("slack:{}", input.user_id),
    };

    let mut attributes: AuthAttributes = BTreeMap::new();
    attributes.insert(
        "author_type".to_string(),
        attribute(if input.is_bot { "bot" } else { "user" }),
    );
    attributes.insert("channel_id".to_string(), attribute(input.channel_id));
    attributes.insert("thread_ts".to_string(), attribute(input.thread_ts));
    attributes.insert("user_id".to_string(), attribute(input.user_id));
    if let Some(user_name) = input.user_name.filter(|value| !value.is_empty()) {
        attributes.insert("user_name".to_string(), attribute(user_name));
    }
    if let Some(full_name) = input.full_name.filter(|value| !value.is_empty()) {
        attributes.insert("full_name".to_string(), attribute(full_name));
    }
    if let Some(team) = team_id {
        attributes.insert("team_id".to_string(), attribute(team));
    }
    if let Some(token) = input.action_token.filter(|token| !token.is_empty()) {
        attributes.insert("action_token".to_string(), attribute(token));
    }

    SessionAuthContext {
        attributes,
        authenticator: SLACK_WEBHOOK_AUTHENTICATOR.to_string(),
        issuer: Some(match identity_team_id {
            Some(team) => format!("slack:{team}"),
            None => "slack".to_string(),
        }),
        principal_id,
        principal_type: if input.is_bot { "service" } else { "user" }.to_string(),
        subject: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;

    #[test]
    fn installation_identity_precedes_event_team_without_rewriting_actor_attributes() {
        for (installation, event, identity) in [
            (Some("T_INSTALL"), Some("T_EVENT"), Some("T_INSTALL")),
            (Some("T_OTHER"), Some("T_EVENT"), Some("T_OTHER")),
            (None, Some("T_EVENT"), Some("T_EVENT")),
            (Some(""), Some("T_EVENT"), Some("T_EVENT")),
            (None, None, None),
            (Some(""), Some(""), None),
        ] {
            for is_bot in [false, true] {
                let auth = build_slack_auth_context(SlackAuthContextInput {
                    installation_team_id: installation.map(str::to_string),
                    team_id: event.map(str::to_string),
                    user_id: "U_SHARED".into(),
                    is_bot,
                    ..Default::default()
                });
                let prefix = identity.map_or("slack".into(), |team| format!("slack:{team}"));
                assert_eq!(auth.issuer.as_deref(), Some(prefix.as_str()));
                assert_eq!(
                    auth.principal_id,
                    format!("{prefix}:{}U_SHARED", if is_bot { "bot:" } else { "" })
                );
                assert_eq!(
                    auth.attributes.get("team_id"),
                    event
                        .filter(|team| !team.is_empty())
                        .map(attribute)
                        .as_ref()
                );
                assert_eq!(auth.principal_type, if is_bot { "service" } else { "user" });
            }
        }
    }

    #[test]
    fn action_token_is_an_opaque_attribute_without_identity_authority_or_debug_disclosure() {
        let mut input = SlackAuthContextInput {
            channel_id: "C01".into(),
            team_id: Some("T01".into()),
            user_id: "U01".into(),
            thread_ts: "1.0".into(),
            action_token: Some("opaque-action-capability".into()),
            ..Default::default()
        };
        assert!(!format!("{input:?}").contains("opaque-action-capability"));
        let mut with_token = build_slack_auth_context(input.clone());
        assert_eq!(
            with_token.attributes.remove("action_token"),
            Some(attribute("opaque-action-capability"))
        );
        input.action_token = None;
        assert_eq!(with_token, build_slack_auth_context(input));
    }

    #[test]
    fn builds_workspace_scoped_principals() {
        let auth = build_slack_auth_context(SlackAuthContextInput {
            channel_id: "C01".into(),
            team_id: Some("T01".into()),
            thread_ts: "1.0".into(),
            user_id: "U01".into(),
            user_name: Some("alice".into()),
            ..Default::default()
        });
        assert_eq!(auth.principal_id, "slack:T01:U01");
        assert_eq!(auth.principal_type, "user");
        assert_eq!(auth.issuer.as_deref(), Some("slack:T01"));
        assert_eq!(auth.attributes["author_type"], attribute("user"));
        assert_eq!(auth.attributes["user_name"], attribute("alice"));
        assert_eq!(
            slack_user_id_from_auth_context(Some(&auth)).as_deref(),
            Some("U01")
        );
    }

    #[test]
    fn marks_bot_authors_as_services() {
        let auth = build_slack_auth_context(SlackAuthContextInput {
            channel_id: "C01".into(),
            is_bot: true,
            thread_ts: "1.0".into(),
            user_id: "U02".into(),
            ..Default::default()
        });
        assert_eq!(auth.principal_id, "slack:bot:U02");
        assert_eq!(auth.principal_type, "service");
        assert_eq!(auth.issuer.as_deref(), Some("slack"));
        assert_eq!(auth.attributes["author_type"], attribute("bot"));
    }

    #[test]
    fn ignores_auth_contexts_from_other_authenticators() {
        let mut auth = build_slack_auth_context(SlackAuthContextInput {
            channel_id: "C01".into(),
            thread_ts: "1.0".into(),
            user_id: "U01".into(),
            ..Default::default()
        });
        auth.authenticator = "other".into();
        assert_eq!(slack_user_id_from_auth_context(Some(&auth)), None);
        assert_eq!(slack_user_id_from_auth_context(None), None);
    }
}
