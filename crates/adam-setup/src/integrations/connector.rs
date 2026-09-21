//! The connector handle an integration setup writes into a generated module.
//!
//! eve's integration setups each provision a **Vercel Connect connector** and
//! write its `uid` into the scaffolded channel/connection module
//! (`connectGitHubCredentials("<uid>")`). adam has no connector directory: a
//! credential is held by the `adam-oauth` broker under a **scope**, and the
//! scope is the integration's slug. So the "uid" eve threads through
//! provisioning collapses onto that slug here, and the shared credential step
//! is [`crate::connection_connector::setup_connection_connector`].
//!
//! The broker-backed [`ConnectionConnectorDeps`] implementations live with
//! each provider in its own `connect` module; this module owns the handle they
//! all return and the explicit "nothing wired yet" deps, which fail loudly
//! rather than reporting a credential that does not exist.

use std::sync::Arc;

use async_trait::async_trait;

use crate::connection_connector::{
    ConnectPrincipalType, ConnectionConnectorDeps, SetupConnectionConnectorOptions,
    SetupConnectionConnectorResult, setup_connection_connector,
};
use crate::integrations::types::SetupPresenter;
use crate::step::Signal;
use crate::{SetupError, SetupResult};

/// A provisioned connector, as the generated module refers to it
/// (eve's `{ uid, ... }` connector ref).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectorRef {
    /// The broker scope the credential is stored under; adam's stand-in for
    /// eve's Connect connector uid.
    pub uid: String,
    /// Human-readable provider name, for prompts and next steps.
    pub service: String,
    /// Whether this run authorized a fresh credential or reused one.
    pub created: bool,
}

/// Everything one provisioning call needs.
pub struct ProvisionConnectorInput {
    pub presenter: Arc<dyn SetupPresenter>,
    pub project_root: std::path::PathBuf,
    pub slug: String,
    pub service: String,
    pub principal_type: ConnectPrincipalType,
    pub signal: Signal,
}

/// Runs the shared credential step and returns the handle the generated
/// module references.
pub async fn provision_connector(
    input: ProvisionConnectorInput,
    deps: &dyn ConnectionConnectorDeps,
) -> SetupResult<ConnectorRef> {
    let options = SetupConnectionConnectorOptions {
        presenter: Arc::clone(&input.presenter),
        project_root: input.project_root,
        slug: input.slug.clone(),
        service: input.service.clone(),
        principal_type: input.principal_type,
        signal: input.signal,
    };
    let outcome = setup_connection_connector(&options, deps).await?;
    Ok(ConnectorRef {
        uid: input.slug,
        service: input.service,
        created: outcome == SetupConnectionConnectorResult::Created,
    })
}

/// Connector deps for a caller that has not wired a broker-backed
/// implementation yet: reads report "no credential" honestly, and authorizing
/// fails loudly rather than pretending to have succeeded.
///
/// Each provider's `connect` module supplies the real implementation; this is
/// what the setups fall back to so a missing wiring is a visible error at the
/// exact step that needed it, never a silently unauthorized integration.
pub struct UnconfiguredConnectorDeps {
    service: String,
}

impl UnconfiguredConnectorDeps {
    pub fn new(service: impl Into<String>) -> Self {
        Self {
            service: service.into(),
        }
    }
}

#[async_trait]
impl ConnectionConnectorDeps for UnconfiguredConnectorDeps {
    async fn existing_credential(
        &self,
        _options: &SetupConnectionConnectorOptions,
    ) -> SetupResult<bool> {
        Ok(false)
    }

    async fn authorize(&self, _options: &SetupConnectionConnectorOptions) -> SetupResult<()> {
        Err(SetupError::message(format!(
            "{} setup needs a broker-backed connection connector; none was configured for this run.",
            self.service
        )))
    }

    async fn evict(&self, _options: &SetupConnectionConnectorOptions) -> SetupResult<()> {
        Ok(())
    }
}

/// The fallback deps for `service`.
pub fn unconfigured_connector_deps(service: &str) -> Arc<dyn ConnectionConnectorDeps> {
    Arc::new(UnconfiguredConnectorDeps::new(service))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::integrations::shared::ui::SetupPresenterImpl;
    use crate::prompter::PlainPrompter;

    fn presenter() -> Arc<dyn SetupPresenter> {
        let (plain, _out) = PlainPrompter::scripted::<_, String>([]);
        Arc::new(SetupPresenterImpl::new(Arc::new(plain), None))
    }

    fn input(slug: &str) -> ProvisionConnectorInput {
        ProvisionConnectorInput {
            presenter: presenter(),
            project_root: std::path::PathBuf::from("."),
            slug: slug.to_string(),
            service: "GitHub".to_string(),
            principal_type: ConnectPrincipalType::App,
            signal: Signal::none(),
        }
    }

    struct ExistingDeps;

    #[async_trait]
    impl ConnectionConnectorDeps for ExistingDeps {
        async fn existing_credential(
            &self,
            _options: &SetupConnectionConnectorOptions,
        ) -> SetupResult<bool> {
            Ok(true)
        }
        async fn authorize(&self, _options: &SetupConnectionConnectorOptions) -> SetupResult<()> {
            panic!("authorize must not run when a credential already exists")
        }
        async fn evict(&self, _options: &SetupConnectionConnectorOptions) -> SetupResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn the_uid_is_the_broker_scope_slug() {
        let connector = provision_connector(input("github"), &ExistingDeps)
            .await
            .expect("provision");
        assert_eq!(connector.uid, "github");
        assert_eq!(connector.service, "GitHub");
        assert!(!connector.created);
    }

    #[tokio::test]
    async fn an_unwired_broker_fails_loudly_instead_of_reporting_a_credential() {
        let deps = unconfigured_connector_deps("GitHub");
        let error = provision_connector(input("github"), deps.as_ref())
            .await
            .expect_err("unconfigured");
        assert!(error.to_string().contains("broker-backed"));
        assert!(error.to_string().contains("GitHub"));
    }
}
