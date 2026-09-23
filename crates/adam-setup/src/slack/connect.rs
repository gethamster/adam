//! Pure parsers for the Slack Web API payloads used by Slackbot provisioning
//! (eve `setup/slack-connect.ts`).
//!
//! eve's parsers validate Vercel Connect CLI/API shapes (a connector's
//! `uid`/`id` pair, `data.slackTeam`). adam provisions directly against Slack,
//! so the shapes here are Slack's own: the `apps.manifest.create` response,
//! and the `oauth.v2.access` response that lands once a user completes the
//! install. No subprocesses or I/O here — just shape validation — so the
//! provisioning orchestrator ([`crate::slack::slackbot`]) stays focused on
//! flow and these stay trivially testable, exactly as eve's split intends.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Identifier for a Slack app created from a manifest (eve
/// `SlackConnectorRef`, collapsed from Vercel Connect's `{uid, id}` pair to
/// the single id Slack itself uses). `created_at_ms` is populated from our
/// own local record, not from Slack (Slack's manifest API has no "list my
/// apps" endpoint), so [`pick_slack_app`] can still prefer the newest of
/// several locally-tracked attempts the way eve prefers the newest connector.
/// Serializable so [`crate::slack::connect_lifecycle`] can persist a list of
/// these as the local record backing that lookup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlackAppRef {
    pub app_id: String,
    pub created_at_ms: u64,
}

impl SlackAppRef {
    pub fn new(app_id: impl Into<String>, created_at_ms: u64) -> Self {
        Self {
            app_id: app_id.into(),
            created_at_ms,
        }
    }
}

/// Slack workspace metadata exposed once an app is installed (eve
/// `SlackWorkspaceConnection`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlackWorkspaceConnection {
    pub workspace_url: String,
    pub workspace_name: Option<String>,
}

/// Parsed Slack app state (eve `SlackConnectorDetails`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlackAppDetails {
    pub app: SlackAppRef,
    pub workspace: Option<SlackWorkspaceConnection>,
}

fn non_empty_str<'a>(value: &'a Value, field: &str) -> Option<&'a str> {
    value.get(field)?.as_str().filter(|s| !s.is_empty())
}

/// Builds the `app_redirect` URL Slack uses to open an app's About page (and,
/// with `tab=messages` via [`slack_message_deep_link`], a DM compose).
fn build_app_redirect_url(app_id: &str, team_id: &str) -> String {
    let mut url = url::Url::parse("https://slack.com/app_redirect").expect("static URL parses");
    url.query_pairs_mut()
        .append_pair("app", app_id)
        .append_pair("team", team_id);
    url.into()
}

/// Parses the `apps.manifest.create` response body. Returns `None` when the
/// call failed (`ok: false`) or the shape is not what Slack documents.
pub fn parse_created_slack_app(body: &Value, created_at_ms: u64) -> Option<SlackAppRef> {
    if !body.get("ok")?.as_bool()? {
        return None;
    }
    let app_id = non_empty_str(body, "app_id")?;
    Some(SlackAppRef::new(app_id, created_at_ms))
}

/// Parses an `oauth.v2.access` response, the payload Slack returns once a
/// user completes the install. Slack reports a completed workspace
/// installation in `team`; a response with an app id but no team (not
/// expected from `oauth.v2.access`, but tolerated the way eve tolerates a
/// connector with no `slackTeam` yet) parses to an app ref with no workspace.
pub fn parse_slack_app_details(body: &Value, created_at_ms: u64) -> Option<SlackAppDetails> {
    if !body.get("ok")?.as_bool()? {
        return None;
    }
    let app_id = non_empty_str(body, "app_id")?;
    let app = SlackAppRef::new(app_id, created_at_ms);
    let Some(team) = body.get("team").filter(|value| !value.is_null()) else {
        return Some(SlackAppDetails {
            app,
            workspace: None,
        });
    };
    let team_id = non_empty_str(team, "id")?;
    let team_name = non_empty_str(team, "name").map(str::to_string);
    Some(SlackAppDetails {
        app,
        workspace: Some(SlackWorkspaceConnection {
            workspace_url: build_app_redirect_url(app_id, team_id),
            workspace_name: team_name,
        }),
    })
}

/// Picks the expected app from locally-tracked candidates, or the
/// newest-created one otherwise (eve `pickSlackConnector`, adapted: Slack has
/// no "list my apps" endpoint scoped to a project the way Vercel Connect
/// lists connectors attached to one, so the candidates here come from our own
/// locally-tracked record of past attempts for this slug rather than a
/// server-side query).
pub fn pick_slack_app(
    candidates: &[SlackAppRef],
    expected_app_id: Option<&str>,
) -> Option<SlackAppRef> {
    if let Some(expected) = expected_app_id
        && let Some(found) = candidates.iter().find(|app| app.app_id == expected)
    {
        return Some(found.clone());
    }
    candidates
        .iter()
        .max_by_key(|app| app.created_at_ms)
        .cloned()
}

/// Turns a Slack `app_redirect` install URL into a deep link that opens the
/// Messages tab, a DM compose with the bot, instead of the app's about page.
/// Slack honors `tab=messages` only on `app_redirect` links, the ones
/// carrying `app` and `team` ids; any other URL is returned unchanged.
/// See <https://docs.slack.dev/interactivity/deep-linking/>.
pub fn slack_message_deep_link(raw_url: &str) -> String {
    let Ok(mut parsed) = url::Url::parse(raw_url) else {
        return raw_url.to_string();
    };
    let has_app = parsed.query_pairs().any(|(key, _)| key == "app");
    let has_team = parsed.query_pairs().any(|(key, _)| key == "team");
    if !parsed.path().ends_with("/app_redirect") || !has_app || !has_team {
        return raw_url.to_string();
    }
    let pairs: Vec<(String, String)> = parsed
        .query_pairs()
        .filter(|(key, _)| key != "tab")
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect();
    {
        let mut query = parsed.query_pairs_mut();
        query.clear();
        for (key, value) in &pairs {
            query.append_pair(key, value);
        }
        query.append_pair("tab", "messages");
    }
    parsed.into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn adds_tab_messages_to_an_app_redirect_install_url() {
        assert_eq!(
            slack_message_deep_link("https://slack.com/app_redirect?app=A0&team=T0"),
            "https://slack.com/app_redirect?app=A0&team=T0&tab=messages",
        );
    }

    #[test]
    fn overrides_an_existing_tab_so_it_always_lands_on_the_messages_tab() {
        assert_eq!(
            slack_message_deep_link("https://slack.com/app_redirect?app=A0&team=T0&tab=about"),
            "https://slack.com/app_redirect?app=A0&team=T0&tab=messages",
        );
    }

    #[test]
    fn leaves_a_non_app_redirect_url_untouched() {
        assert_eq!(
            slack_message_deep_link("https://acme.slack.com"),
            "https://acme.slack.com",
        );
    }

    #[test]
    fn leaves_an_app_redirect_url_missing_app_or_team_untouched() {
        assert_eq!(
            slack_message_deep_link("https://slack.com/app_redirect?app=A0"),
            "https://slack.com/app_redirect?app=A0",
        );
    }

    #[test]
    fn returns_an_unparseable_string_unchanged() {
        assert_eq!(slack_message_deep_link("not a url"), "not a url");
    }

    /// eve: "reads uid and id from `vercel connect create slack -F json` stdout".
    #[test]
    fn parses_a_created_app_response() {
        let body = json!({"ok": true, "app_id": "A0123", "credentials": {"client_id": "c"}});
        assert_eq!(
            parse_created_slack_app(&body, 10),
            Some(SlackAppRef::new("A0123", 10))
        );
    }

    #[test]
    fn refuses_a_failed_manifest_create_response() {
        let body = json!({"ok": false, "error": "invalid_auth"});
        assert_eq!(parse_created_slack_app(&body, 10), None);
    }

    /// eve: "returns undefined for empty, non-JSON, or shape-mismatched stdout".
    #[test]
    fn refuses_a_manifest_create_response_missing_the_app_id() {
        let body = json!({"ok": true});
        assert_eq!(parse_created_slack_app(&body, 10), None);
        assert_eq!(parse_created_slack_app(&Value::Null, 10), None);
        assert_eq!(parse_created_slack_app(&json!("adam 0.1"), 10), None);
    }

    /// eve: "derives workspace metadata from the live connector detail payload".
    #[test]
    fn parses_an_oauth_access_response_with_a_team() {
        let body = json!({
            "ok": true,
            "app_id": "A0123",
            "access_token": "xoxb-...",
            "team": {"id": "T0123", "name": "Acme"},
        });
        let details = parse_slack_app_details(&body, 10).expect("parsed");
        assert_eq!(details.app, SlackAppRef::new("A0123", 10));
        let workspace = details.workspace.expect("workspace");
        assert_eq!(
            workspace.workspace_url,
            "https://slack.com/app_redirect?app=A0123&team=T0123"
        );
        assert_eq!(workspace.workspace_name.as_deref(), Some("Acme"));
    }

    #[test]
    fn parses_an_oauth_access_response_with_a_nameless_team() {
        let body = json!({
            "ok": true,
            "app_id": "A0123",
            "team": {"id": "T0123"},
        });
        let details = parse_slack_app_details(&body, 10).expect("parsed");
        let workspace = details.workspace.expect("workspace");
        assert_eq!(workspace.workspace_name, None);
    }

    /// eve: "keeps a valid connector ref while workspace metadata is incomplete".
    #[test]
    fn parses_an_oauth_access_response_without_a_team_yet() {
        let body = json!({"ok": true, "app_id": "A0123"});
        let details = parse_slack_app_details(&body, 10).expect("parsed");
        assert_eq!(details.workspace, None);
        let body = json!({"ok": true, "app_id": "A0123", "team": null});
        let details = parse_slack_app_details(&body, 10).expect("parsed");
        assert_eq!(details.app, SlackAppRef::new("A0123", 10));
        assert_eq!(details.workspace, None);
    }

    /// eve: "rejects malformed connector references".
    #[test]
    fn refuses_a_failed_oauth_access_response() {
        let body = json!({"ok": false, "error": "invalid_code"});
        assert_eq!(parse_slack_app_details(&body, 10), None);
        assert_eq!(parse_slack_app_details(&json!({"ok": true}), 10), None);
        assert_eq!(parse_slack_app_details(&Value::Null, 10), None);
    }

    /// eve: "prefers the expected Slack connector UID attached to the project".
    #[test]
    fn picks_the_app_matching_the_expected_id() {
        let candidates = vec![SlackAppRef::new("A1", 1), SlackAppRef::new("A2", 2)];
        assert_eq!(
            pick_slack_app(&candidates, Some("A1")),
            Some(SlackAppRef::new("A1", 1))
        );
    }

    /// eve: "returns the newest Slack connector attached to the project".
    #[test]
    fn falls_back_to_the_newest_candidate_without_a_match() {
        let candidates = vec![SlackAppRef::new("A1", 1), SlackAppRef::new("A2", 5)];
        assert_eq!(
            pick_slack_app(&candidates, Some("A3")),
            Some(SlackAppRef::new("A2", 5))
        );
        assert_eq!(
            pick_slack_app(&candidates, None),
            Some(SlackAppRef::new("A2", 5))
        );
    }

    #[test]
    fn picks_nothing_from_an_empty_candidate_list() {
        assert_eq!(pick_slack_app(&[], Some("A1")), None);
    }
}
