//! GitLab's portable catalog setup: collect credentials, seal them in the shared vault,
//! and render the same module shipped by the offline registry. No provider calls are needed.
use crate::ask::{Question, SelectOption, ask_as};
use crate::codegen::{ensure_channel_feature, write_rendered_file};
use crate::integrations::shared::channel_credentials::{
    ChannelCredentialStore, VaultChannelCredentialStore, store_channel_credentials,
};
use crate::integrations::types::{
    SetupApplyContext, SetupIntegration, SetupPrepareContext, define_setup_integration,
};
use crate::registry_setup::protocol::RegistrySetupCompletion;
use crate::{SetupError, SetupResult};
use std::collections::BTreeMap;

pub const GITLAB_CHANNEL_RELATIVE_PATH: &str = "agent/channels/gitlab.rs";
pub const GITLAB_CHANNEL_FEATURE: &str = "channel-gitlab";
const TEMPLATE: &str = include_str!("../../../../adam-registry/registry/channels/gitlab.rs");

/// Credentials stay in the vault or environment, never in authored Rust source.
pub fn render_gitlab_channel() -> String {
    TEMPLATE.into()
}

pub struct GitLabSetupPlan {
    credentials: BTreeMap<String, String>,
}
async fn optional(context: &SetupPrepareContext, key: &str, label: &str) -> SetupResult<String> {
    match ask_as::<String>(
        context.asker.as_ref(),
        &Question::text(key, label).detected("").required(false),
    )
    .await
    {
        Ok(value) => Ok(value),
        Err(SetupError::Skipped(_)) => Ok(String::new()),
        Err(error) => Err(error),
    }
}
pub async fn prepare_gitlab_setup(context: &SetupPrepareContext) -> SetupResult<GitLabSetupPlan> {
    let token = ask_as::<String>(
        context.asker.as_ref(),
        &Question::secret("gitlab.token", "GitLab access token", "GITLAB_TOKEN").required(true),
    )
    .await?;
    let mode = ask_as::<String>(
        context.asker.as_ref(),
        &Question::select(
            "gitlab.verification",
            "Webhook verification",
            vec![
                SelectOption::id_valued("signing", "Signing token"),
                SelectOption::id_valued("secret", "Secret token"),
            ],
        )
        .recommended(serde_json::json!("signing"))
        .required(true),
    )
    .await?;
    let (key, question) = match mode.as_str() {
        "signing" => (
            "GITLAB_WEBHOOK_SIGNING_TOKEN",
            Question::secret(
                "gitlab.signing-token",
                "Webhook signing token",
                "GITLAB_WEBHOOK_SIGNING_TOKEN",
            )
            .required(true),
        ),
        "secret" => (
            "GITLAB_WEBHOOK_SECRET",
            Question::secret(
                "gitlab.webhook-secret",
                "Webhook secret token",
                "GITLAB_WEBHOOK_SECRET",
            )
            .required(true),
        ),
        _ => {
            return Err(SetupError::message(
                "Choose signing or secret token verification.",
            ));
        }
    };
    let verifier = ask_as::<String>(context.asker.as_ref(), &question).await?;
    if token.trim().is_empty() || token.contains(['\r', '\n']) || verifier.trim().is_empty() {
        return Err(SetupError::message(
            "GitLab access and webhook tokens are required.",
        ));
    }
    let api = optional(
        context,
        "gitlab.api-url",
        "GitLab API URL (blank for GitLab.com)",
    )
    .await?;
    let name = optional(
        context,
        "gitlab.bot-username",
        "Bot username (blank to detect)",
    )
    .await?;
    let id = optional(
        context,
        "gitlab.bot-user-id",
        "Bot user ID (blank to detect)",
    )
    .await?;
    if !id.is_empty()
        && (id
            .parse::<u64>()
            .ok()
            .is_none_or(|id| id == 0 || id > 9_007_199_254_740_991)
            || !id.bytes().all(|b| b.is_ascii_digit()))
    {
        return Err(SetupError::message(
            "GitLab bot user ID must be a positive numeric ID.",
        ));
    }
    validate_endpoint(&api)?;
    if mode == "signing" {
        use base64::Engine;
        let token = verifier.strip_prefix("whsec_").unwrap_or(&verifier);
        if base64::engine::general_purpose::STANDARD
            .decode(token)
            .ok()
            .is_none_or(|key| key.len() != 32)
        {
            return Err(SetupError::message(
                "GitLab signing token must encode a 32-byte key.",
            ));
        }
    }
    let credentials = [
        ("GITLAB_TOKEN", token),
        (key, verifier),
        ("GITLAB_API_URL", api),
        ("GITLAB_BOT_USERNAME", name),
        ("GITLAB_BOT_USER_ID", id),
    ]
    .into_iter()
    .filter(|(_, v)| !v.is_empty())
    .map(|(k, v)| (k.into(), v))
    .collect();
    Ok(GitLabSetupPlan { credentials })
}
fn validate_endpoint(api: &str) -> SetupResult<()> {
    if api.is_empty() {
        return Ok(());
    }
    let url =
        url::Url::parse(api).map_err(|_| SetupError::message("GitLab API URL is invalid."))?;
    let loopback = url.host_str().is_some_and(|host| {
        host == "localhost"
            || host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    });
    if url.host().is_none()
        || !(url.scheme() == "https" || url.scheme() == "http" && loopback)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(SetupError::message(
            "GitLab API URL requires HTTPS without embedded credentials or query parameters.",
        ));
    }
    Ok(())
}
pub async fn apply_gitlab_setup(
    plan: GitLabSetupPlan,
    context: &SetupApplyContext,
    store: &dyn ChannelCredentialStore,
) -> SetupResult<RegistrySetupCompletion> {
    context.signal.throw_if_aborted()?;
    store_channel_credentials(
        store,
        context.presenter.as_ref(),
        &context.app_root,
        "gitlab",
        "GitLab",
        &plan.credentials,
    )
    .await?;
    context.signal.throw_if_aborted()?;
    write_rendered_file(
        &context.app_root,
        GITLAB_CHANNEL_RELATIVE_PATH,
        &render_gitlab_channel(),
        context.force,
    )?;
    ensure_channel_feature(&context.app_root, GITLAB_CHANNEL_FEATURE)?;
    context
        .presenter
        .log()
        .success("Scaffolded channel: gitlab");
    context.presenter.next_steps(&["Set the GitLab webhook URL to https://<your-host>/eve/v1/gitlab and enable Comments and Emoji events.".into()]);
    Ok(RegistrySetupCompletion {
        facts: Vec::new(),
        deployment_required: true,
    })
}
pub fn gitlab_setup() -> SetupIntegration {
    define_setup_integration(
        "gitlab",
        "GitLab",
        Some("Merge request and issue discussions"),
        None,
        |context| async move { prepare_gitlab_setup(&context).await },
        |plan, context| async move {
            apply_gitlab_setup(plan, &context, &VaultChannelCredentialStore::default()).await
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::MapEnv;
    use crate::integrations::shared::channel_credentials::{
        MemoryChannelCredentialStore, test_contexts,
    };
    use crate::integrations::shared::environment::IntegrationSetupEnvironment;
    #[tokio::test]
    async fn portable_gitlab_setup_stores_secrets_and_writes_the_same_offline_registry_module() {
        let values = vec![
            ("gitlab.token", serde_json::json!("api-token")),
            ("gitlab.verification", serde_json::json!("secret")),
            ("gitlab.webhook-secret", serde_json::json!("hook-secret")),
        ];
        let (contexts, out) = test_contexts(
            &values,
            MapEnv::new(),
            IntegrationSetupEnvironment::available(crate::deploy::DeployResolution::Unresolved),
        );
        let plan = prepare_gitlab_setup(&contexts.prepare).await.unwrap();
        let store = MemoryChannelCredentialStore::default();
        let result = apply_gitlab_setup(plan, &contexts.apply, &store)
            .await
            .unwrap();
        assert!(result.deployment_required);
        let writes = store.writes();
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0].0, "gitlab");
        assert_eq!(
            writes[0].1.get("GITLAB_TOKEN").map(String::as_str),
            Some("api-token")
        );
        assert_eq!(
            writes[0].1.get("GITLAB_WEBHOOK_SECRET").map(String::as_str),
            Some("hook-secret")
        );
        let written =
            std::fs::read_to_string(contexts.apply.app_root.join(GITLAB_CHANNEL_RELATIVE_PATH))
                .unwrap();
        assert_eq!(written, render_gitlab_channel());
        assert!(!written.contains("api-token"));
        assert!(!written.contains("hook-secret"));
        assert!(written.contains("adam::channels::gitlab::gitlab_channel"));
        assert!(out.contents().contains("/eve/v1/gitlab"));
    }
    #[tokio::test]
    async fn signing_setup_preserves_all_optional_environment_values_without_serializing_secrets_into_source()
     {
        let values = vec![
            ("gitlab.token", serde_json::json!("api-token")),
            ("gitlab.verification", serde_json::json!("signing")),
            (
                "gitlab.signing-token",
                serde_json::json!("whsec_AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE="),
            ),
            (
                "gitlab.api-url",
                serde_json::json!("https://gitlab.example.test/api/v4"),
            ),
            ("gitlab.bot-username", serde_json::json!("helper")),
            ("gitlab.bot-user-id", serde_json::json!("7")),
        ];
        let (contexts, _out) = test_contexts(
            &values,
            MapEnv::new(),
            IntegrationSetupEnvironment::available(crate::deploy::DeployResolution::Unresolved),
        );
        let plan = prepare_gitlab_setup(&contexts.prepare).await.unwrap();
        let store = MemoryChannelCredentialStore::default();
        apply_gitlab_setup(plan, &contexts.apply, &store)
            .await
            .unwrap();
        let writes = store.writes();
        for key in [
            "GITLAB_WEBHOOK_SIGNING_TOKEN",
            "GITLAB_API_URL",
            "GITLAB_BOT_USERNAME",
            "GITLAB_BOT_USER_ID",
        ] {
            assert!(writes[0].1.contains_key(key));
        }
    }
    #[test]
    fn setup_registry_and_every_scaffold_include_gitlab() {
        assert_eq!(
            crate::integrations::setup_integration("gitlab")
                .unwrap()
                .label,
            "GitLab"
        );
        let scaffold = crate::integrations::scaffolded_channels::scaffolded_channels().unwrap();
        let entry = scaffold.iter().find(|x| x.kind == "gitlab").unwrap();
        assert_eq!(entry.channel_feature, Some("channel-gitlab"));
        assert_eq!(entry.source, render_gitlab_channel());
    }
}
