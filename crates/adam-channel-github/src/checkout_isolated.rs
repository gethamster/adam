//! Native event-owned checkout. The default handler does not activate this path yet.
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use adam_context::{SharedContext, channel_completion::channel_event_completion};
use adam_definitions::sandbox::{SandboxCredentialCommandSession, SandboxSession};
use futures::FutureExt;
use serde::Deserialize;

use super::operation::{CheckoutOperation, CheckoutTransaction};
use super::private::{FetchInput, FetchTarget, PrivateCheckout};
use super::{
    BoxError, GitHubCheckout, GitHubCheckoutInput, GitHubCheckoutMode, checkout_boundary_error,
    checkout_identity, credentials, is_full_git_sha, normalize_checkout_depth,
    resolve_checkout_descriptor, resolve_checkout_ref,
};

struct ActorGuard(Arc<CheckoutOperation>);
impl Drop for ActorGuard {
    fn drop(&mut self) {
        self.0.hand_to_recovery();
    }
}

#[allow(clippy::disallowed_methods)]
pub(super) async fn checkout_with_native_boundary(
    context: &SharedContext,
    session_id: &str,
    input: GitHubCheckoutInput,
) -> Result<GitHubCheckout, BoxError> {
    super::operation::recover_session(session_id).await?;
    let (owner, repo, _) = checkout_identity(&input).map_err(|_| checkout_boundary_error())?;
    super::private::validate_remote(&owner, &repo, "HEAD")
        .map_err(|_| checkout_boundary_error())?;
    // A raw direct caller, cold/terminal event, or another poll scope cannot borrow this
    // capability. No isolated worker is opened until its exact native begin is durable.
    let completion = channel_event_completion(context).ok_or_else(checkout_boundary_error)?;
    let reservation = CheckoutOperation::reserve(completion.clone(), session_id)?;
    let source = super::noop::clean_source(context, session_id).await?;
    let completion = completion
        .begin()
        .await
        .map_err(|_| checkout_boundary_error())?;
    let operation = CheckoutOperation::register(completion, reservation)?;
    let worker = operation.clone();
    retain_actor(context.clone(), operation, async move {
        checkout_owned(&worker, source, input).await
    })
    .await
}

#[allow(clippy::disallowed_methods)]
pub(super) async fn retain_actor(
    context: SharedContext,
    operation: Arc<CheckoutOperation>,
    body: impl std::future::Future<Output = Result<GitHubCheckout, BoxError>> + Send + 'static,
) -> Result<GitHubCheckout, BoxError> {
    let actor_guard = ActorGuard(operation.clone());
    tokio::spawn(adam_context::scoped(context, async move {
        let _actor_guard = actor_guard;
        let outcome = std::panic::AssertUnwindSafe(body)
            .catch_unwind()
            .await
            .unwrap_or_else(|_| Err(checkout_boundary_error()));
        operation.hand_to_recovery();
        operation.close().await?;
        outcome.map_err(|_| checkout_boundary_error())
    }))
    .await
    .map_err(|_| checkout_boundary_error())?
}

async fn checkout_owned(
    operation: &Arc<CheckoutOperation>,
    source: Arc<dyn SandboxSession>,
    input: GitHubCheckoutInput,
) -> Result<GitHubCheckout, BoxError> {
    let handle = operation.open(source.as_ref()).await?;
    let sandbox = handle.session();
    credentials::require_checkout_sandbox(sandbox.as_ref()).await?;
    let directory = PrivateCheckout::directory(handle.control_path())?;
    operation.set_directory(directory.clone());
    let staging = Arc::new(PrivateCheckout::prepare(sandbox.as_ref(), directory).await?);
    let descriptor = resolve_checkout_descriptor(&input).await?;
    let target = resolve_checkout_ref(input.r#ref.as_deref(), &descriptor)?;
    super::private::validate_remote(&descriptor.owner, &descriptor.repo, &target)?;
    let expected = if is_full_git_sha(&target) {
        Some(target.clone())
    } else {
        descriptor.head_sha.clone()
    };
    let depth = if input.mode == GitHubCheckoutMode::Full {
        None
    } else {
        Some(normalize_checkout_depth(input.depth)?)
    };
    let base_ref = descriptor.base_ref.clone();
    let token =
        super::resolve_github_installation_token(super::ResolveGitHubInstallationTokenInput {
            api: input.api,
            credentials: input.credentials,
            installation_id: Some(descriptor.installation_id),
        })
        .await
        .map_err(|_| checkout_boundary_error())?;
    let fetch_staging = staging.clone();
    let fetch_sandbox = sandbox.clone();
    let fetch_target = target.clone();
    credentials::with_checkout_credentials(
        &sandbox,
        handle.control_path(),
        &token,
        move |commands| async move {
            fetch_staging
                .fetch(
                    fetch_sandbox.as_ref(),
                    &commands,
                    FetchInput {
                        owner: &descriptor.owner,
                        repo: &descriptor.repo,
                        target: &fetch_target,
                        depth,
                        destination: FetchTarget::Head,
                    },
                )
                .await?;
            if input.include_base
                && let Some(base) = &descriptor.base_sha
            {
                fetch_staging
                    .fetch(
                        fetch_sandbox.as_ref(),
                        &commands,
                        FetchInput {
                            owner: &descriptor.owner,
                            repo: &descriptor.repo,
                            target: base,
                            depth,
                            destination: FetchTarget::Base,
                        },
                    )
                    .await?;
            }
            Ok(())
        },
    )
    .await?;
    drop(token);
    // Positive overlay revocation precedes tree preparation and provider quiescence. No
    // credential-bearing command ever consults shared metadata, filters, hooks or helpers.
    let manifest = staging.stage(sandbox.as_ref(), expected.as_deref()).await?;
    let sha = manifest.sha.clone();
    apply_owned(operation, handle, staging, manifest).await?;
    Ok(GitHubCheckout {
        path: "/workspace".into(),
        sha,
        r#ref: target,
        base_ref,
    })
}

async fn apply_owned(
    operation: &CheckoutOperation,
    handle: Arc<dyn SandboxCredentialCommandSession>,
    staging: Arc<PrivateCheckout>,
    manifest: super::private::TreeManifest,
) -> Result<(), BoxError> {
    let mutation = handle
        .acquire_workspace_mutation_lease()
        .await
        .map_err(|_| checkout_boundary_error())?
        .ok_or_else(checkout_boundary_error)?;
    let transaction = Arc::new(CheckoutTransaction {
        staging,
        manifest,
        previous: operation.previous(handle.as_ref()),
        refused_before_write: AtomicBool::new(false),
    });
    operation.set_transaction(Arc::from(mutation), transaction.clone())?;
    let request = operation.transaction_request(handle.as_ref(), "apply", &transaction)?;
    let output = handle
        .session()
        .run(transaction.staging.transaction_options(request)?)
        .await
        .map_err(|_| checkout_boundary_error())?;
    if output.exit_code != 0 || output.stdout.len() > 1024 {
        return Err(checkout_boundary_error());
    }
    let outcome: Applied =
        serde_json::from_str(&output.stdout).map_err(|_| checkout_boundary_error())?;
    match outcome {
        Applied::Committed { sha } if sha == transaction.manifest.sha => Ok(()),
        Applied::RefusedBeforeWrite => {
            transaction
                .refused_before_write
                .store(true, Ordering::SeqCst);
            Err(checkout_boundary_error())
        }
        _ => Err(checkout_boundary_error()),
    }
}

#[derive(Deserialize)]
#[serde(tag = "state", deny_unknown_fields)]
enum Applied {
    #[serde(rename = "committed")]
    Committed { sha: String },
    #[serde(rename = "refusedBeforeWrite")]
    RefusedBeforeWrite,
}
