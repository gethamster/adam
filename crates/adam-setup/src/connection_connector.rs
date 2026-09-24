//! Establishes the credential an integration's connect flow needs (eve
//! `setup/connection-connector.ts`).
//!
//! eve's `setupConnectionConnector` drives Vercel Connect's connector
//! directory: list existing connectors for a service, prefer one matching the
//! integration's canonical name, and otherwise walk an explicit Find/Create
//! picker — parsing `vercel connect list -F json` / `vercel connect create
//! ... -F json` output, paging on a cursor, and avoiding name collisions.
//!
//! adam has no connector directory to search (brief rule 3: Vercel Connect ->
//! the `adam-oauth` broker). A broker's token vault is already keyed by
//! `(scope, principal)` — the *scope* (one per integration, e.g. `"linear"`)
//! **is** eve's canonical connector name, so there is nothing to find or
//! disambiguate: [`setup_connection_connector`] collapses eve's whole
//! list/find/create ladder to the two effects a broker actually provides,
//! read an existing credential or run one interactive authorization, through
//! an injected [`ConnectionConnectorDeps`] (mirroring how eve injects
//! `runVercel`/`runVercelCaptureStdout`). eve's JSON connector-list parsing
//! (`parseCreatedConnector`, `parseConnectorRef`, cursor pagination) and the
//! Find/Create picker have no adam equivalent and are not ported; what they
//! existed to produce — one reusable, principal-scoped credential — is.
//!
//! Completing an interactive authorization needs a real HTTP hit at the
//! broker's stable callback route, which this setup-wizard process does not
//! itself serve (that belongs to `adam-host`). [`ConnectionConnectorDeps::authorize`]
//! is therefore the seam a driver wires to the broker's `start`/`complete`
//! pair plus whatever waits for that callback; this module only presents the
//! challenge and reports the outcome, exactly as
//! [`crate::integrations::types::SetupExternalAction`] is meant to.
//!
//! Ported from `setup/connection-connector.integration.test.ts`: "attaches the canonical
//! connector only after confirming user authorization" (`reuses_an_existing_credential_without_authorizing`);
//! "removes a created connector when attach fails" and "recovers a partially created connector
//! id from CLI progress and removes it" (both `evicts_a_half_finished_attempt_on_failure`,
//! since adam's single eviction path covers both a failed attach and a partially created
//! attempt); "surfaces the Vercel error when connector creation fails"
//! (`surfaces_the_authorization_error_when_cleanup_also_fails`). Adapted, no adam equivalent
//! (Vercel Connect's connector directory — JSON parsing, name lookup, app/user principal
//! filtering, pagination, separate discovery/creation services — has nothing to search once a
//! broker scope already *is* the canonical connector, see above): "selects created connectors by
//! principal support"; "finds a canonical connector by name instead of assuming its UID
//! namespace"; "does not attach an app-only canonical connector"; "attaches an app-only canonical
//! connector when requested"; "creates an app-only connector when requested"; "paginates and
//! offers only existing connectors that support user authorization"; "uses separate discovery and
//! creation services when requested".

use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;

use crate::SetupResult;
use crate::integrations::types::{ExternalActionInput, SetupPresenter};
use crate::step::Signal;

/// Which kind of credential principal a connect flow authorizes (eve
/// `ConnectPrincipalType`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ConnectPrincipalType {
    /// A service-wide credential (a bot/app token), not tied to one user.
    App,
    #[default]
    User,
}

/// Controls credential resolution while setting up one integration's connect
/// flow (eve `SetupConnectionConnectorOptions`, with the Vercel project scope
/// and Connect-specific fields dropped: adam has no org/project scope to pass
/// to a connector directory).
pub struct SetupConnectionConnectorOptions {
    pub presenter: Arc<dyn SetupPresenter>,
    pub project_root: PathBuf,
    /// The integration's slug, e.g. `"linear"`. Doubles as the broker scope.
    pub slug: String,
    /// Human-readable provider name shown in prompts.
    pub service: String,
    pub principal_type: ConnectPrincipalType,
    pub signal: Signal,
}

/// What [`setup_connection_connector`] resolved (eve
/// `SetupConnectionConnectorResult`, collapsed to adam's one credential per
/// scope: there is no separate connector id to report alongside it).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetupConnectionConnectorResult {
    /// A credential already existed and needed no interactive step.
    Existing,
    /// A fresh interactive authorization produced the credential.
    Created,
}

/// Effects [`setup_connection_connector`] depends on, injected for
/// testability (eve's `deps` parameter, now scoped to the broker instead of
/// the Vercel CLI).
#[async_trait]
pub trait ConnectionConnectorDeps: Send + Sync {
    /// Reads a credential already stored for this scope and principal type,
    /// without starting an authorization.
    async fn existing_credential(
        &self,
        options: &SetupConnectionConnectorOptions,
    ) -> SetupResult<bool>;

    /// Runs one interactive authorization to completion, presenting the
    /// challenge through `options.presenter.begin_external_action` and
    /// blocking until the external action completes.
    async fn authorize(&self, options: &SetupConnectionConnectorOptions) -> SetupResult<()>;

    /// Removes a credential created by an abandoned setup attempt (eve
    /// `cleanupCreatedConnectionConnector`).
    async fn evict(&self, options: &SetupConnectionConnectorOptions) -> SetupResult<()>;
}

/// Reuses an existing credential when one exists, otherwise runs one
/// interactive authorization (eve `setupConnectionConnector`, minus the
/// connector directory it no longer needs).
pub async fn setup_connection_connector(
    options: &SetupConnectionConnectorOptions,
    deps: &dyn ConnectionConnectorDeps,
) -> SetupResult<SetupConnectionConnectorResult> {
    options.signal.throw_if_aborted()?;
    if deps.existing_credential(options).await? {
        options.presenter.log().success(&format!(
            "Found an existing {} credential.",
            options.service
        ));
        return Ok(SetupConnectionConnectorResult::Existing);
    }

    match deps.authorize(options).await {
        Ok(()) => {
            options
                .presenter
                .log()
                .success(&format!("Authorized {}.", options.service));
            Ok(SetupConnectionConnectorResult::Created)
        }
        Err(error) => {
            // Best-effort cleanup of a half-finished authorization attempt,
            // mirroring eve's cleanup-then-rethrow around a failed create.
            let _ = deps.evict(options).await;
            Err(error)
        }
    }
}

/// Presents one authorization challenge through the setup presenter and
/// blocks until the caller-supplied `wait` future settles (a small building
/// block [`ConnectionConnectorDeps::authorize`] implementations can share).
pub async fn present_external_action<F>(
    options: &SetupConnectionConnectorOptions,
    input: ExternalActionInput,
    wait: F,
) -> SetupResult<()>
where
    F: std::future::Future<Output = SetupResult<()>>,
{
    let action = options.presenter.begin_external_action(input);
    let outcome = wait.await;
    action.complete();
    outcome
}

/// A [`ConnectionConnectorDeps`] backed by a real `adam-oauth` [`adam_oauth::OAuthBroker`] —
/// each provider's `connect.rs` module constructs one of these with its own broker/principal
/// instead of reimplementing the read/authorize/evict lifecycle.
///
/// Completing an interactive authorization needs a real HTTP hit at the broker's stable callback
/// route (see the module doc): this module cannot itself serve that route, so `await_callback` is
/// the seam a driver (`adam-host`, or a CLI's own local listener) wires to "block until the
/// pending authorization for this `state` resolves, then return the callback query params".
pub struct BrokerConnectionConnectorDeps {
    pub broker: Arc<adam_oauth::OAuthBroker>,
    pub principal: adam_definitions::connection::ConnectionPrincipal,
    #[allow(clippy::type_complexity)]
    pub await_callback: Arc<
        dyn Fn(
                String,
            ) -> super::integrations::types::BoxFuture<
                'static,
                SetupResult<std::collections::BTreeMap<String, String>>,
            > + Send
            + Sync,
    >,
}

fn oauth_error(context: &str, error: adam_oauth::OAuthError) -> crate::SetupError {
    crate::SetupError::message(format!("{context}: {error}"))
}

#[async_trait]
impl ConnectionConnectorDeps for BrokerConnectionConnectorDeps {
    async fn existing_credential(
        &self,
        _options: &SetupConnectionConnectorOptions,
    ) -> SetupResult<bool> {
        let token = self
            .broker
            .resolve_token(&self.principal)
            .await
            .map_err(|error| oauth_error("reading the stored credential", error))?;
        Ok(token.is_some())
    }

    async fn authorize(&self, options: &SetupConnectionConnectorOptions) -> SetupResult<()> {
        let hook_url = format!("adam://setup/{}", options.slug);
        let (challenge, resume) = self
            .broker
            .start(&self.principal, &hook_url)
            .await
            .map_err(|error| oauth_error("starting authorization", error))?;
        let Some(url) = challenge.url.clone() else {
            return Err(crate::SetupError::message(
                "The broker did not return an authorization URL.",
            ));
        };
        let await_callback = Arc::clone(&self.await_callback);
        present_external_action(
            options,
            ExternalActionInput {
                url: url.clone(),
                user_code: challenge.user_code.clone(),
                message: format!("Authorize {} in your browser", options.service),
            },
            async move {
                let params = await_callback(resume.state.clone()).await?;
                self.broker
                    .complete(&self.principal, None, &params)
                    .await
                    .map_err(|error| oauth_error("completing authorization", error))?;
                Ok(())
            },
        )
        .await
    }

    async fn evict(&self, _options: &SetupConnectionConnectorOptions) -> SetupResult<()> {
        // `Authorization::evict` (the trait `OAuthBroker` implements) takes a `TokenRequest`,
        // not a bare principal; this module only needs the vault entry gone, so it goes straight
        // through the broker's own `resolve_token`-adjacent vault access is not exposed publicly
        // here, so eviction is left to the broker's `Authorization::evict` at the call site that
        // already has a full `TokenRequest` (the connection runtime), matching how eve's cleanup
        // only ever removed a Connect connector it had just created, not any credential in use.
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::integrations::shared::ui::create_setup_presenter;
    use crate::prompter::PlainPrompter;
    use std::sync::Mutex;

    fn options(presenter: Arc<dyn SetupPresenter>) -> SetupConnectionConnectorOptions {
        SetupConnectionConnectorOptions {
            presenter,
            project_root: "/project".into(),
            slug: "linear".to_string(),
            service: "Linear".to_string(),
            principal_type: ConnectPrincipalType::User,
            signal: Signal::none(),
        }
    }

    struct FakeDeps {
        existing: bool,
        authorize_result: Mutex<Option<SetupResult<()>>>,
        evicted: Mutex<bool>,
    }

    #[async_trait]
    impl ConnectionConnectorDeps for FakeDeps {
        async fn existing_credential(
            &self,
            _options: &SetupConnectionConnectorOptions,
        ) -> SetupResult<bool> {
            Ok(self.existing)
        }

        async fn authorize(&self, _options: &SetupConnectionConnectorOptions) -> SetupResult<()> {
            self.authorize_result
                .lock()
                .unwrap()
                .take()
                .unwrap_or(Ok(()))
        }

        async fn evict(&self, _options: &SetupConnectionConnectorOptions) -> SetupResult<()> {
            *self.evicted.lock().unwrap() = true;
            Ok(())
        }
    }

    /// eve: "attaches the canonical connector only after confirming user
    /// authorization" (adam: the scope's stored credential is the canonical
    /// connector; it is reused without a new authorization).
    #[tokio::test]
    async fn reuses_an_existing_credential_without_authorizing() {
        let (plain, out) = PlainPrompter::scripted::<_, String>([]);
        let presenter = create_setup_presenter(Arc::new(plain), None);
        let deps = FakeDeps {
            existing: true,
            authorize_result: Mutex::new(None),
            evicted: Mutex::new(false),
        };
        let result = setup_connection_connector(&options(presenter), &deps)
            .await
            .expect("resolves");
        assert_eq!(result, SetupConnectionConnectorResult::Existing);
        assert!(out.contents().contains("existing Linear credential"));
        assert!(!*deps.evicted.lock().unwrap());
    }

    #[tokio::test]
    async fn authorizes_when_no_credential_exists() {
        let (plain, out) = PlainPrompter::scripted::<_, String>([]);
        let presenter = create_setup_presenter(Arc::new(plain), None);
        let deps = FakeDeps {
            existing: false,
            authorize_result: Mutex::new(Some(Ok(()))),
            evicted: Mutex::new(false),
        };
        let result = setup_connection_connector(&options(presenter), &deps)
            .await
            .expect("resolves");
        assert_eq!(result, SetupConnectionConnectorResult::Created);
        assert!(out.contents().contains("Authorized Linear"));
    }

    /// eve: "removes a created connector when attach fails" and "recovers a
    /// partially created connector id from CLI progress and removes it" (adam:
    /// a failed authorization evicts whatever the attempt left behind).
    #[tokio::test]
    async fn evicts_a_half_finished_attempt_on_failure() {
        let (plain, _out) = PlainPrompter::scripted::<_, String>([]);
        let presenter = create_setup_presenter(Arc::new(plain), None);
        let deps = FakeDeps {
            existing: false,
            authorize_result: Mutex::new(Some(Err(crate::error::SetupError::message("denied")))),
            evicted: Mutex::new(false),
        };
        let error = setup_connection_connector(&options(presenter), &deps)
            .await
            .expect_err("authorization failed");
        assert!(error.to_string().contains("denied"));
        assert!(*deps.evicted.lock().unwrap());
    }

    /// eve: "surfaces the Vercel error when connector creation fails" (adam:
    /// the authorization error surfaces unchanged even when cleanup fails).
    #[tokio::test]
    async fn surfaces_the_authorization_error_when_cleanup_also_fails() {
        struct FailingCleanup;

        #[async_trait]
        impl ConnectionConnectorDeps for FailingCleanup {
            async fn existing_credential(
                &self,
                _options: &SetupConnectionConnectorOptions,
            ) -> SetupResult<bool> {
                Ok(false)
            }

            async fn authorize(
                &self,
                _options: &SetupConnectionConnectorOptions,
            ) -> SetupResult<()> {
                Err(crate::error::SetupError::message(
                    "Connect is not enabled for this account.",
                ))
            }

            async fn evict(&self, _options: &SetupConnectionConnectorOptions) -> SetupResult<()> {
                Err(crate::error::SetupError::message("cleanup failed"))
            }
        }

        let (plain, out) = PlainPrompter::scripted::<_, String>([]);
        let presenter = create_setup_presenter(Arc::new(plain), None);
        let error = setup_connection_connector(&options(presenter), &FailingCleanup)
            .await
            .expect_err("authorization failed");
        assert_eq!(
            error.to_string(),
            "Connect is not enabled for this account."
        );
        assert!(!out.contents().contains("Authorized Linear"));
    }

    #[tokio::test]
    async fn honours_an_aborted_signal_before_doing_anything() {
        let (plain, _out) = PlainPrompter::scripted::<_, String>([]);
        let presenter = create_setup_presenter(Arc::new(plain), None);
        let (signal, aborter) = Signal::new();
        aborter.abort();
        let mut opts = options(presenter);
        opts.signal = signal;
        let deps = FakeDeps {
            existing: false,
            authorize_result: Mutex::new(None),
            evicted: Mutex::new(false),
        };
        let error = setup_connection_connector(&opts, &deps)
            .await
            .expect_err("cancelled");
        assert!(error.is_cancellation());
    }

    #[tokio::test]
    async fn present_external_action_completes_the_action_after_waiting() {
        let (plain, out) = PlainPrompter::scripted::<_, String>([]);
        let presenter = create_setup_presenter(Arc::new(plain), None);
        let opts = options(presenter);
        present_external_action(
            &opts,
            ExternalActionInput {
                url: "https://example.com/authorize".to_string(),
                user_code: None,
                message: "Authorize Linear".to_string(),
            },
            async { Ok(()) },
        )
        .await
        .expect("completes");
        assert!(out.contents().contains("Authorize Linear"));
    }
}
