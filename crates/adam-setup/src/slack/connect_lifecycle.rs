//! Finds, attaches, detaches and cleans up locally-tracked Slack apps (eve
//! `setup/slack-connect-lifecycle.ts`).
//!
//! eve inventories Slack connectors through `vercel connect list`, an
//! account-wide, project-scoped API. Slack's manifest API has no equivalent
//! "list the apps I created" call, so adam keeps its own record of the app
//! (or abandoned apps) created for one channel slug, sealed in the
//! `adam-oauth` token vault the same way the brief asks Slack bot/app tokens
//! to be stored — scope `"slack-app"`, principal key the slug, value a JSON
//! list of [`SlackAppRef`]s (there is no secret in that list; it is stored
//! there anyway so one vault owns every piece of this attempt's state,
//! encrypted at rest like the tokens next to it).
//!
//! "Attach" no longer means pointing a Vercel Connect trigger at this
//! project (`crate::connect_provisioning` already made that call for every
//! channel/connection: adam has no proxy layer, so what eve's attach step
//! produced — the webhook URL a third party should be told to call — is
//! computed directly by [`crate::connect_provisioning::webhook_trigger_url`]).
//! For Slack specifically, that URL still has to be told to Slack itself, via
//! `apps.manifest.update`; detach clears it first so a half-configured app
//! never sits with a stale destination, matching eve's ordering.

use async_trait::async_trait;
use serde_json::Value;

use crate::SetupResult;
use crate::connect_provisioning::webhook_trigger_url;
use crate::deploy::DeployResolution;
use crate::slack::connect::SlackAppRef;

use adam_oauth::{StoredToken, TokenVault};

/// Default route eve/adam channels register their inbound webhook at
/// (mirrors `adam_channel_slack::SLACK_CHANNEL_DEFAULT_ROUTE`; not imported
/// directly because `adam-setup` does not depend on `adam-channel-slack`).
pub const SLACK_CHANNEL_DEFAULT_ROUTE: &str = "/eve/v1/slack";

/// The vault scope under which locally-tracked Slack app records are stored.
pub const SLACK_APP_RECORD_SCOPE: &str = "slack-app";

fn record_principal_key(slug: &str) -> String {
    format!("slack/{slug}")
}

/// Reads the locally-tracked Slack apps for one channel slug.
pub async fn list_local_slack_apps(
    vault: &TokenVault,
    slug: &str,
) -> SetupResult<Vec<SlackAppRef>> {
    let stored = vault
        .get(SLACK_APP_RECORD_SCOPE, &record_principal_key(slug))
        .await
        .map_err(|error| crate::SetupError::message(error.to_string()))?;
    let Some(stored) = stored else {
        return Ok(Vec::new());
    };
    Ok(serde_json::from_str(&stored.access_token).unwrap_or_default())
}

async fn write_local_slack_apps(
    vault: &TokenVault,
    slug: &str,
    apps: &[SlackAppRef],
    now_ms: u64,
) -> SetupResult<()> {
    let encoded = serde_json::to_string(apps)
        .map_err(|error| crate::SetupError::message(error.to_string()))?;
    vault
        .put(
            SLACK_APP_RECORD_SCOPE,
            &record_principal_key(slug),
            &StoredToken {
                access_token: encoded,
                ..StoredToken::default()
            },
            now_ms,
        )
        .await
        .map_err(|error| crate::SetupError::message(error.to_string()))
}

/// Adds (or replaces) one app in the local record for `slug` (eve has no
/// analogue: Vercel Connect's inventory is authoritative on its own).
pub async fn remember_local_slack_app(
    vault: &TokenVault,
    slug: &str,
    app: &SlackAppRef,
    now_ms: u64,
) -> SetupResult<()> {
    let mut apps = list_local_slack_apps(vault, slug).await?;
    apps.retain(|existing| existing.app_id != app.app_id);
    apps.push(app.clone());
    write_local_slack_apps(vault, slug, &apps, now_ms).await
}

/// Removes one app from the local record for `slug`.
pub async fn forget_local_slack_app(
    vault: &TokenVault,
    slug: &str,
    app_id: &str,
    now_ms: u64,
) -> SetupResult<()> {
    let mut apps = list_local_slack_apps(vault, slug).await?;
    apps.retain(|existing| existing.app_id != app_id);
    write_local_slack_apps(vault, slug, &apps, now_ms).await
}

/// Result of inventorying the locally-tracked apps for a slug (eve
/// `SlackConnectorInventory`, minus the account-wide `body`/`connectors`
/// split: adam has only ever one local record to read).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlackAppLookup {
    Found {
        apps: Vec<SlackAppRef>,
        preferred: Option<SlackAppRef>,
    },
    NotFound,
}

/// Finds locally-tracked Slack apps for `slug` and identifies the expected
/// one, if present (eve `findSlackConnector`).
pub async fn find_slack_app(
    vault: &TokenVault,
    slug: &str,
    expected_app_id: Option<&str>,
) -> SetupResult<SlackAppLookup> {
    let apps = list_local_slack_apps(vault, slug).await?;
    if apps.is_empty() {
        return Ok(SlackAppLookup::NotFound);
    }
    let preferred = expected_app_id
        .and_then(|expected| apps.iter().find(|app| app.app_id == expected))
        .cloned();
    Ok(SlackAppLookup::Found { apps, preferred })
}

/// Outcome of pointing a Slack app's request URLs at this agent (eve
/// `SlackConnectorAttachmentResult`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlackAppAttachmentResult {
    Attached,
    DetachFailed,
    AttachFailed,
}

/// I/O this module needs to update a Slack app's manifest (eve
/// `SlackConnectLifecycleDeps`, narrowed to the one Slack call attach/detach
/// need: `apps.manifest.update`, given the caller's full current manifest
/// since Slack requires the whole document on every update).
#[async_trait]
pub trait SlackManifestUpdateDeps: Send + Sync {
    async fn update_manifest(
        &self,
        app_id: &str,
        manifest: &Value,
        config_token: &str,
    ) -> SetupResult<Value>;
}

fn manifest_update_ok(body: &Value) -> bool {
    body.get("ok").and_then(Value::as_bool).unwrap_or(false)
}

/// Points `manifest`'s event-subscriptions and interactivity request URLs at
/// `request_url` (or clears them when `None`), in place.
fn set_manifest_request_url(manifest: &mut Value, request_url: Option<&str>) {
    let settings = manifest.as_object_mut().and_then(|root| {
        root.entry("settings")
            .or_insert_with(|| Value::Object(Default::default()))
            .as_object_mut()
    });
    let Some(settings) = settings else { return };
    match request_url {
        Some(url) => {
            settings
                .entry("event_subscriptions")
                .or_insert_with(|| Value::Object(Default::default()));
            if let Some(events) = settings
                .get_mut("event_subscriptions")
                .and_then(Value::as_object_mut)
            {
                events.insert("request_url".to_string(), Value::String(url.to_string()));
            }
            settings
                .entry("interactivity")
                .or_insert_with(|| Value::Object(Default::default()));
            if let Some(interactivity) = settings
                .get_mut("interactivity")
                .and_then(Value::as_object_mut)
            {
                interactivity.insert("request_url".to_string(), Value::String(url.to_string()));
                interactivity.insert("is_enabled".to_string(), Value::Bool(true));
            }
        }
        None => {
            settings.remove("event_subscriptions");
            settings.remove("interactivity");
        }
    }
}

/// Clears the app's request URLs before re-attaching (eve's detach half of
/// `replaceConnectTrigger`: never leave a stale destination while attach
/// might also fail).
pub async fn detach_slack_app(
    deps: &dyn SlackManifestUpdateDeps,
    app_id: &str,
    current_manifest: &Value,
    config_token: &str,
) -> SetupResult<SlackAppAttachmentResult> {
    let mut manifest = current_manifest.clone();
    set_manifest_request_url(&mut manifest, None);
    let body = deps
        .update_manifest(app_id, &manifest, config_token)
        .await?;
    Ok(if manifest_update_ok(&body) {
        SlackAppAttachmentResult::Attached
    } else {
        SlackAppAttachmentResult::DetachFailed
    })
}

/// Points the app's request URLs at this agent's webhook route once it is
/// deployed (eve `attachSlackConnector`). Returns `AttachFailed` both when
/// the agent is not deployed yet (no URL to give Slack) and when Slack
/// refuses the update.
pub async fn attach_slack_app(
    deps: &dyn SlackManifestUpdateDeps,
    app_id: &str,
    current_manifest: &Value,
    config_token: &str,
    resolution: &DeployResolution,
) -> SetupResult<SlackAppAttachmentResult> {
    let Some(url) = webhook_trigger_url(resolution, SLACK_CHANNEL_DEFAULT_ROUTE) else {
        return Ok(SlackAppAttachmentResult::AttachFailed);
    };
    let mut manifest = current_manifest.clone();
    set_manifest_request_url(&mut manifest, Some(&url));
    let body = deps
        .update_manifest(app_id, &manifest, config_token)
        .await?;
    Ok(if manifest_update_ok(&body) {
        SlackAppAttachmentResult::Attached
    } else {
        SlackAppAttachmentResult::AttachFailed
    })
}

/// I/O this module needs to permanently remove an abandoned app (eve's
/// `connect remove --disconnect-all`, replaced by `apps.manifest.delete`).
#[async_trait]
pub trait SlackAppDeleteDeps: Send + Sync {
    async fn delete_app(&self, app_id: &str, config_token: &str) -> SetupResult<Value>;
}

/// Result of removing one or more abandoned apps (eve `SlackConnectorCleanupResult`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlackAppCleanupResult {
    Clean,
    Failed { app_ids: Vec<String> },
}

async fn cleanup_app_id(
    log: &dyn crate::prompter::PrompterLog,
    deps: &dyn SlackAppDeleteDeps,
    app_id: &str,
    config_token: &str,
) -> bool {
    match deps.delete_app(app_id, config_token).await {
        Ok(body) if manifest_update_ok(&body) => true,
        _ => {
            // A failed delete fails closed: the caller must surface it rather
            // than assume the app is gone (eve `cleanupConnectorUid`).
            log.warning(&format!(
                "Could not remove the abandoned Slack app `{app_id}`. Delete it from https://api.slack.com/apps/{app_id}/general."
            ));
            false
        }
    }
}

/// Removes the exact app this attempt created, or reports it for the caller
/// to stop rather than guess (eve `cleanupCreatedAttempt`).
pub async fn cleanup_created_attempt(
    log: &dyn crate::prompter::PrompterLog,
    deps: &dyn SlackAppDeleteDeps,
    vault: &TokenVault,
    slug: &str,
    config_token: &str,
    created: Option<&SlackAppRef>,
    now_ms: u64,
) -> SetupResult<SlackAppCleanupResult> {
    let Some(created) = created else {
        // No app id proves this attempt made anything, so nothing is removed
        // (eve: "eve cannot prove that request was cancelled").
        log.warning(
            "Slack returned no app id for the abandoned request, so adam cannot prove that request was cancelled. No app was removed.",
        );
        return Ok(SlackAppCleanupResult::Clean);
    };
    if cleanup_app_id(log, deps, &created.app_id, config_token).await {
        forget_local_slack_app(vault, slug, &created.app_id, now_ms).await?;
        Ok(SlackAppCleanupResult::Clean)
    } else {
        Ok(SlackAppCleanupResult::Failed {
            app_ids: vec![created.app_id.clone()],
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deploy::DeployTargetKind;
    use crate::prompter::PrompterLog;
    use adam_oauth::VaultKey;
    use serde_json::json;
    use std::sync::Mutex;

    async fn vault() -> TokenVault {
        TokenVault::new(
            adam_oauth::open_in_memory().await.expect("db"),
            VaultKey::derive("test-secret"),
        )
    }

    #[tokio::test]
    async fn round_trips_local_records() {
        let vault = vault().await;
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("A1", 1), 0)
            .await
            .expect("stored");
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("A2", 2), 0)
            .await
            .expect("stored");
        let apps = list_local_slack_apps(&vault, "support")
            .await
            .expect("read");
        assert_eq!(apps.len(), 2);
    }

    #[tokio::test]
    async fn remembering_the_same_app_id_replaces_it() {
        let vault = vault().await;
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("A1", 1), 0)
            .await
            .expect("stored");
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("A1", 9), 0)
            .await
            .expect("stored");
        let apps = list_local_slack_apps(&vault, "support")
            .await
            .expect("read");
        assert_eq!(apps, vec![SlackAppRef::new("A1", 9)]);
    }

    #[tokio::test]
    async fn forgetting_removes_only_the_named_app() {
        let vault = vault().await;
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("A1", 1), 0)
            .await
            .expect("stored");
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("A2", 2), 0)
            .await
            .expect("stored");
        forget_local_slack_app(&vault, "support", "A1", 0)
            .await
            .expect("forgotten");
        let apps = list_local_slack_apps(&vault, "support")
            .await
            .expect("read");
        assert_eq!(apps, vec![SlackAppRef::new("A2", 2)]);
    }

    #[tokio::test]
    async fn find_reports_not_found_for_an_empty_record() {
        let vault = vault().await;
        assert_eq!(
            find_slack_app(&vault, "support", None)
                .await
                .expect("lookup"),
            SlackAppLookup::NotFound
        );
    }

    #[tokio::test]
    async fn find_prefers_the_expected_app_id() {
        let vault = vault().await;
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("A1", 1), 0)
            .await
            .expect("stored");
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("A2", 2), 0)
            .await
            .expect("stored");
        let lookup = find_slack_app(&vault, "support", Some("A2"))
            .await
            .expect("lookup");
        assert_eq!(
            lookup,
            SlackAppLookup::Found {
                apps: vec![SlackAppRef::new("A1", 1), SlackAppRef::new("A2", 2)],
                preferred: Some(SlackAppRef::new("A2", 2)),
            }
        );
    }

    struct StubManifestDeps {
        ok: bool,
        last_manifest: Mutex<Option<Value>>,
    }

    #[async_trait]
    impl SlackManifestUpdateDeps for StubManifestDeps {
        async fn update_manifest(
            &self,
            _app_id: &str,
            manifest: &Value,
            _config_token: &str,
        ) -> SetupResult<Value> {
            *self.last_manifest.lock().unwrap() = Some(manifest.clone());
            Ok(json!({ "ok": self.ok }))
        }
    }

    fn deployed(url: &str) -> DeployResolution {
        DeployResolution::Deployed {
            target: DeployTargetKind::Docker,
            name: "agent".to_string(),
            production_url: url.to_string(),
        }
    }

    #[tokio::test]
    async fn attaches_a_deployed_app_to_its_webhook_route() {
        let deps = StubManifestDeps {
            ok: true,
            last_manifest: Mutex::new(None),
        };
        let result = attach_slack_app(
            &deps,
            "A1",
            &json!({"settings": {}}),
            "xoxe-config",
            &deployed("https://agent.example"),
        )
        .await
        .expect("attach");
        assert_eq!(result, SlackAppAttachmentResult::Attached);
        let manifest = deps.last_manifest.lock().unwrap().clone().unwrap();
        assert_eq!(
            manifest["settings"]["event_subscriptions"]["request_url"],
            json!("https://agent.example/eve/v1/slack")
        );
        assert_eq!(
            manifest["settings"]["interactivity"]["request_url"],
            json!("https://agent.example/eve/v1/slack")
        );
    }

    #[tokio::test]
    async fn refuses_to_attach_before_the_agent_is_deployed() {
        let deps = StubManifestDeps {
            ok: true,
            last_manifest: Mutex::new(None),
        };
        let result = attach_slack_app(
            &deps,
            "A1",
            &json!({"settings": {}}),
            "xoxe-config",
            &DeployResolution::Unresolved,
        )
        .await
        .expect("attach");
        assert_eq!(result, SlackAppAttachmentResult::AttachFailed);
        assert!(deps.last_manifest.lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn reports_attach_failed_when_slack_refuses_the_update() {
        let deps = StubManifestDeps {
            ok: false,
            last_manifest: Mutex::new(None),
        };
        let result = attach_slack_app(
            &deps,
            "A1",
            &json!({"settings": {}}),
            "xoxe-config",
            &deployed("https://agent.example"),
        )
        .await
        .expect("attach");
        assert_eq!(result, SlackAppAttachmentResult::AttachFailed);
    }

    #[tokio::test]
    async fn detach_clears_the_request_urls() {
        let deps = StubManifestDeps {
            ok: true,
            last_manifest: Mutex::new(None),
        };
        let result = detach_slack_app(
            &deps,
            "A1",
            &json!({"settings": {"event_subscriptions": {"request_url": "https://old.example/x"}}}),
            "xoxe-config",
        )
        .await
        .expect("detach");
        assert_eq!(result, SlackAppAttachmentResult::Attached);
        let manifest = deps.last_manifest.lock().unwrap().clone().unwrap();
        assert!(manifest["settings"].get("event_subscriptions").is_none());
    }

    struct RecordingLog(Mutex<Vec<String>>);
    impl PrompterLog for RecordingLog {
        fn message(&self, _text: &str) {}
        fn info(&self, _text: &str) {}
        fn success(&self, _text: &str) {}
        fn warning(&self, text: &str) {
            self.0.lock().unwrap().push(text.to_string());
        }
        fn error(&self, _text: &str) {}
        fn command_output(&self, _text: &str) {}
    }

    struct StubDeleteDeps(bool);
    #[async_trait]
    impl SlackAppDeleteDeps for StubDeleteDeps {
        async fn delete_app(&self, _app_id: &str, _config_token: &str) -> SetupResult<Value> {
            Ok(json!({ "ok": self.0 }))
        }
    }

    #[tokio::test]
    async fn cleanup_removes_the_created_app_and_forgets_it_locally() {
        let vault = vault().await;
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("A1", 1), 0)
            .await
            .expect("stored");
        let log = RecordingLog(Mutex::new(Vec::new()));
        let deps = StubDeleteDeps(true);
        let result = cleanup_created_attempt(
            &log,
            &deps,
            &vault,
            "support",
            "xoxe-config",
            Some(&SlackAppRef::new("A1", 1)),
            0,
        )
        .await
        .expect("cleanup");
        assert_eq!(result, SlackAppCleanupResult::Clean);
        assert!(
            list_local_slack_apps(&vault, "support")
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn cleanup_fails_closed_when_delete_fails() {
        let vault = vault().await;
        let log = RecordingLog(Mutex::new(Vec::new()));
        let deps = StubDeleteDeps(false);
        let result = cleanup_created_attempt(
            &log,
            &deps,
            &vault,
            "support",
            "xoxe-config",
            Some(&SlackAppRef::new("A1", 1)),
            0,
        )
        .await
        .expect("cleanup");
        assert_eq!(
            result,
            SlackAppCleanupResult::Failed {
                app_ids: vec!["A1".to_string()]
            }
        );
        assert!(!log.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cleanup_removes_nothing_without_a_created_app_id() {
        let vault = vault().await;
        let log = RecordingLog(Mutex::new(Vec::new()));
        let deps = StubDeleteDeps(true);
        let result =
            cleanup_created_attempt(&log, &deps, &vault, "support", "xoxe-config", None, 0)
                .await
                .expect("cleanup");
        assert_eq!(result, SlackAppCleanupResult::Clean);
        assert!(!log.0.lock().unwrap().is_empty());
    }
}
