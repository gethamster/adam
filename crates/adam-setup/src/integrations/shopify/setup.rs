//! Shopify integration setup (eve `setup/integrations/shopify/setup.ts`).
//!
//! The only integration with no connector at all: it asks for the storefront
//! domain, writes it to `.env.local`, and scaffolds the UCP channel. adam's
//! port keeps that exactly, emitting **`agent/channels/ucp.rs`**.

use async_trait::async_trait;

use crate::SetupResult;
use crate::ask::{Question, ask_as};
use crate::codegen::{WriteOutcome, write_rendered_file};
use crate::env_file::{AppendEnvOptions, append_env};
use crate::integrations::shared::scaffold::report_overwritten_files;
use crate::integrations::types::{
    SetupApplyContext, SetupIntegration, SetupPrepareContext, define_setup_integration,
};
use crate::registry_setup::protocol::{
    RegistrySetupCompletion, RegistrySetupFact, RegistrySetupFactKind,
};

use super::templates::{SHOPIFY_STORE_DOMAIN_ENV, SHOPIFY_UCP_CHANNEL_TEMPLATE};

/// The generated module's path inside the agent crate.
pub const SHOPIFY_UCP_CHANNEL_RELATIVE_PATH: &str = "agent/channels/ucp.rs";

/// eve `normalizeStoreDomain`.
pub fn normalize_store_domain(value: &str) -> String {
    let trimmed = value.trim();
    let without_scheme = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .or_else(|| trimmed.strip_prefix("HTTPS://"))
        .or_else(|| trimmed.strip_prefix("HTTP://"))
        .unwrap_or(trimmed);
    without_scheme
        .split(['/', '?', '#'])
        .next()
        .unwrap_or_default()
        .to_string()
}

/// eve `validateStoreDomain`.
pub fn validate_store_domain(value: &str) -> Option<String> {
    let invalid = || Some("Enter a valid Shopify storefront domain.".to_string());
    let domain = normalize_store_domain(value);
    if domain.is_empty() {
        return invalid();
    }
    let Ok(url) = url::Url::parse(&format!("https://{domain}")) else {
        return invalid();
    };
    let host = url.host_str().unwrap_or_default();
    if !host.contains('.')
        || !url.username().is_empty()
        || url.password().is_some()
        || url.port().is_some()
    {
        return invalid();
    }
    None
}

/// The storefront-domain question.
pub fn shopify_store_domain_question() -> Question {
    Question::text("shopify.store-domain", "Shopify storefront domain")
        .placeholder("your-store.myshopify.com")
        .required(true)
        .validate(validate_store_domain)
}

/// Effects the setup depends on (eve `ShopifySetupDeps`).
#[async_trait]
pub trait ShopifySetupDeps: Send + Sync {
    async fn write_store_domain(
        &self,
        project_root: &std::path::Path,
        domain: &str,
    ) -> SetupResult<()>;
}

/// The default effects.
pub struct DefaultShopifySetupDeps;

#[async_trait]
impl ShopifySetupDeps for DefaultShopifySetupDeps {
    async fn write_store_domain(
        &self,
        project_root: &std::path::Path,
        domain: &str,
    ) -> SetupResult<()> {
        append_env(
            &project_root.join(".env.local"),
            &[(SHOPIFY_STORE_DOMAIN_ENV.to_string(), domain.to_string())],
            AppendEnvOptions::default(),
        )
        .await
        .map(|_| ())
    }
}

/// eve `ShopifySetupPlan`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShopifySetupPlan {
    pub store_domain: String,
}

/// eve `prepareShopifySetup`.
pub async fn prepare_shopify_setup(context: &SetupPrepareContext) -> SetupResult<ShopifySetupPlan> {
    let raw = ask_as::<String>(context.asker.as_ref(), &shopify_store_domain_question()).await?;
    Ok(ShopifySetupPlan {
        store_domain: normalize_store_domain(&raw),
    })
}

/// eve `applyShopifySetup`.
pub async fn apply_shopify_setup(
    plan: ShopifySetupPlan,
    context: &SetupApplyContext,
    deps: &dyn ShopifySetupDeps,
) -> SetupResult<RegistrySetupCompletion> {
    context
        .presenter
        .log()
        .message("Scaffolding Shopify UCP channel and storefront environment...");
    deps.write_store_domain(&context.project_root, &plan.store_domain)
        .await?;
    let written = write_rendered_file(
        &context.app_root,
        SHOPIFY_UCP_CHANNEL_RELATIVE_PATH,
        SHOPIFY_UCP_CHANNEL_TEMPLATE,
        context.force,
    )?;
    if written.action == WriteOutcome::Overwritten {
        report_overwritten_files(
            context.presenter.log(),
            &[written.path.display().to_string()],
        );
    }
    context.presenter.log().success("Scaffolded channel: ucp");
    context.presenter.next_steps(&[
        format!("Set {SHOPIFY_STORE_DOMAIN_ENV} in .env.local."),
        "Shopify cannot reach localhost, so `adam dev` uses Shopify's example agent profile automatically. To test your own profile locally, expose the /.well-known/ucp route with a tool like ngrok.".to_string(),
    ]);
    Ok(RegistrySetupCompletion {
        facts: vec![RegistrySetupFact {
            label: "Store domain".to_string(),
            value: plan.store_domain,
            kind: Some(RegistrySetupFactKind::Text),
        }],
        deployment_required: true,
    })
}

/// eve `SHOPIFY_SETUP`.
pub fn shopify_setup() -> SetupIntegration {
    define_setup_integration::<ShopifySetupPlan, _, _, _, _>(
        "shopify",
        "Shopify",
        None,
        None,
        |context| async move { prepare_shopify_setup(&context).await },
        |plan, context| async move {
            apply_shopify_setup(plan, &context, &DefaultShopifySetupDeps).await
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_a_pasted_storefront_url() {
        assert_eq!(
            normalize_store_domain("https://your-store.myshopify.com/products?a=1"),
            "your-store.myshopify.com"
        );
        assert_eq!(
            normalize_store_domain("  your-store.myshopify.com  "),
            "your-store.myshopify.com"
        );
        assert_eq!(normalize_store_domain("http://a.example#frag"), "a.example");
    }

    #[test]
    fn accepts_a_real_storefront_domain() {
        assert_eq!(validate_store_domain("your-store.myshopify.com"), None);
        assert_eq!(validate_store_domain("https://a.example/x"), None);
    }

    #[test]
    fn refuses_a_domain_without_a_dot_credentials_or_a_port() {
        assert!(validate_store_domain("").is_some());
        assert!(validate_store_domain("localhost").is_some());
        assert!(validate_store_domain("user@a.example").is_some());
        assert!(validate_store_domain("a.example:8080").is_some());
    }

    #[tokio::test]
    async fn the_store_domain_lands_in_the_local_dotenv() {
        let dir = tempfile::tempdir().expect("tempdir");
        DefaultShopifySetupDeps
            .write_store_domain(dir.path(), "your-store.myshopify.com")
            .await
            .expect("write");
        let text = std::fs::read_to_string(dir.path().join(".env.local")).expect("read");
        assert!(text.contains("SHOPIFY_STORE_DOMAIN=your-store.myshopify.com"));
    }

    #[test]
    fn the_integration_registers_under_eves_kind_and_label() {
        let integration = shopify_setup();
        assert_eq!(integration.kind, "shopify");
        assert_eq!(integration.label, "Shopify");
        assert_eq!(integration.hint, None);
    }
}
