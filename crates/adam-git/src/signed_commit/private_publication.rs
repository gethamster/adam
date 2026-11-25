//! Once-only remote publication from the original private snapshot.
use super::*;

/// Publishes an immutable private snapshot with one intent covering branch creation and commit.
/// The caller persists its operation-specific dispatch intent before allowing the mutation.
pub(crate) async fn publish_private_snapshot<F, Fut>(
    sandbox: &dyn SandboxSession,
    options: &SignedCommitOptions,
    before_publish: F,
) -> Result<String, BoxError>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<(), BoxError>>,
{
    validate_input(&options.input)?;
    let changes = staged_changes(sandbox, options, &options.working_directory).await?;
    let api = Api::new(options)?;
    let (owner, repo) = repository_parts(&options.input.repository)?;
    let remote = api.head(owner, repo, &options.input.branch).await?;
    let (head, create_branch) =
        match (remote, options.input.base.as_deref()) {
            (Some(head), None) => (head, false),
            (None, Some(base)) => (
                api.head(owner, repo, base)
                    .await?
                    .ok_or("The signed-commit base branch does not exist.")?,
                true,
            ),
            (None, None) => {
                return Err("Creating a signed-commit branch requires an explicit --base.".into());
            }
            (Some(_), Some(_)) => return Err(
                "The explicitly new signed-commit branch already exists; no commit was published."
                    .into(),
            ),
        };
    // Comparing remote HEAD with the snapshotted local HEAD prevents applying an unrelated index.
    let local = git(
        sandbox,
        options,
        &options.working_directory,
        &arguments(&["rev-parse", "HEAD"]),
    )
    .await?;
    if local.exit_code != 0 || local.stdout.trim() != head {
        return Err(
            "The remote branch changed from the snapshotted local HEAD; no commit was published."
                .into(),
        );
    }
    let mut message = json!({"headline":options.input.headline});
    if let Some(body) = &options.input.body {
        message["body"] = Value::String(body.clone());
    }
    let payload = json!({"query":"mutation CreateCommitOnBranch($input: CreateCommitOnBranchInput!) { createCommitOnBranch(input: $input) { commit { oid } } }",
        "variables":{"input":{"branch":{"repositoryNameWithOwner":options.input.repository,"branchName":options.input.branch},
        "expectedHeadOid":head,"message":message,"fileChanges":changes}}});
    // The same immutable dispatch owns both effects. A lost create-ref acknowledgment
    // cannot permit redispatch, and a concurrent creator must never receive our commit.
    before_publish().await?;
    if create_branch {
        let reference = format!("refs/heads/{}", options.input.branch);
        let created = api
            .request(
                Method::POST,
                &["repos", owner, repo, "git", "refs"],
                Some(json!({"ref":reference,"sha":head})),
                false,
            )
            .await?
            .ok_or(PUBLISHED_WARNING)?;
        if created["ref"].as_str() != Some(reference.as_str())
            || created["object"]["type"] != "commit"
            || created["object"]["sha"].as_str() != Some(head.as_str())
        {
            return Err(PUBLISHED_WARNING.into());
        }
    }
    let response = api
        .request(Method::POST, &["graphql"], Some(payload), false)
        .await?
        .ok_or(PUBLISHED_WARNING)?;
    if response
        .get("errors")
        .and_then(Value::as_array)
        .is_some_and(|errors| !errors.is_empty())
    {
        return Err(PUBLISHED_WARNING.into());
    }
    response
        .pointer("/data/createCommitOnBranch/commit/oid")
        .and_then(Value::as_str)
        .filter(|sha| oid(sha))
        .map(str::to_ascii_lowercase)
        .ok_or_else(|| PUBLISHED_WARNING.into())
}
