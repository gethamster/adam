//! Token-free continuation only after exact guarded access and a current clean-base snapshot.
use adam_context::{SharedContext, credential_restore::guarded_sandbox_access};
use adam_definitions::sandbox::{SandboxCredentialRestoreRequirement, SandboxSession};
use std::sync::Arc;

use super::{
    BoxError, DEFAULT_CHECKOUT_PATH, GitHubCheckout, GitHubCheckoutInput, checkout_boundary_error,
    checkout_identity, is_full_git_sha, non_empty, read_checkout_head,
};

pub(crate) async fn checkout_current_if_clean(
    context: &SharedContext,
    session_id: &str,
    input: GitHubCheckoutInput,
) -> Result<GitHubCheckout, BoxError> {
    checkout_identity(&input).map_err(|_| checkout_boundary_error())?;
    let target = non_empty(input.r#ref.as_deref())
        .or_else(|| input.head_sha.clone())
        .filter(|target| is_full_git_sha(target))
        .ok_or_else(checkout_boundary_error)?;
    let sandbox = clean_source(context, session_id).await?;
    let path = sandbox.resolve_path(DEFAULT_CHECKOUT_PATH);
    let current = read_checkout_head(&sandbox, &path)
        .await
        .ok_or_else(checkout_boundary_error)?;
    if !current.eq_ignore_ascii_case(&target) {
        return Err(checkout_boundary_error());
    }
    Ok(GitHubCheckout {
        base_ref: input.base_ref,
        path,
        r#ref: target,
        sha: current,
    })
}

pub(super) async fn clean_source(
    context: &SharedContext,
    session_id: &str,
) -> Result<Arc<dyn SandboxSession>, BoxError> {
    // The binding retains the access that was paired with the strict backend. Never fall back
    // to an erased SessionContext lookup, and never treat a serialized marker as this pointer.
    let access =
        guarded_sandbox_access(&*context.lock(), session_id).ok_or_else(checkout_boundary_error)?;
    let sandbox = access
        .get()
        .await
        .map_err(|_| checkout_boundary_error())?
        .ok_or_else(checkout_boundary_error)?;
    let base = sandbox
        .current_base_network_policy()
        .await
        .map_err(|_| checkout_boundary_error())?
        .ok_or_else(checkout_boundary_error)?;
    SandboxCredentialRestoreRequirement::NoBaseHeaderTransforms
        .ensure_policy(&base)
        .map_err(|_| checkout_boundary_error())?;
    Ok(sandbox)
}
