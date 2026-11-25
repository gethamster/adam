//! Tools rebuilt from the owning mount's current typed configuration.
use crate::{Config, GitHubConfig, GitHubShellInput};
use adam_definitions::{
    approval::{Approval, ApprovalStatus},
    connection::CredentialOwner,
    dynamic::{DynamicDefinition, DynamicResolver},
    tool::{DynamicToolResult, ToolContext, ToolDefinition, ToolError, ToolLabel, ToolOutcome},
};
use adam_protocol::{JsonObject, JsonValue};
use futures::FutureExt;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;

#[cfg(test)]
#[path = "tool_tests.rs"]
mod tests;

pub fn dynamic_tools() -> DynamicDefinition<DynamicToolResult> {
    let resolver: DynamicResolver<DynamicToolResult> = Arc::new(|_| {
        Box::pin(async {
            let config = Config::current()?;
            config.validate()?;
            if config.github.is_none() {
                return Ok(DynamicToolResult::None);
            }
            let mut tools = BTreeMap::from([("gh".into(), Arc::new(gh_tool(config.clone())))]);
            if matches!(config.github, Some(GitHubConfig::User(_))) {
                tools.insert("sign_in".into(), Arc::new(sign_in_tool(config)));
            }
            Ok(DynamicToolResult::Map(tools))
        })
    });
    DynamicDefinition::new(resolver)
        .with_key_prefix("adam.git.tools")
        .with_callback_rebind()
}

fn object(value: JsonValue) -> JsonObject {
    value.as_object().expect("authoredobjectschema").clone()
}
fn gh_tool(config: Arc<Config>) -> ToolDefinition {
    let mut tool = ToolDefinition::new(
        "Run one caller-authorized gh api, explicit gh pr or gh issue list/view/create/edit/comment/close/reopen, gh pr diff/checks/merge, git ls-remote, explicit git fetch, git pull --ff-only, or gh-signed-commit --repo owner/name --branch branch -m headline against GitHub from an isolated credential session. Signed commits publish the staged index of the workspace root or selected workingDirectory checkout. To create a missing remote branch, include --base base-branch; the explicit base head must equal the snapshotted local HEAD, and an existing target refuses. The source must be an ordinary clean Git checkout on the target branch. Without --base the remote target must already exist and match local HEAD. Put a literal API endpoint immediately after gh api, then method, header, field, pagination, slurp, silent, or include options. PR and issue commands require --repo owner/name; list/view require --json fields and view requires a numeric item number. Create requires literal --title and --body. PR create also requires explicit --head and --base with optional --draft; issue create accepts no branch or draft options. Edit/comment/close/reopen require one explicit numeric item ID and --repo. Edit accepts nonempty literal --title and/or --body; comment requires literal --body. Close/reopen accept no extra options. PR diff/checks require one numeric PR and --repo. Diff accepts --patch or --name-only and forces --color=never; checks accepts optional --required and retains textual output and CLI exit code. No watch, browser or formatting programs. PR merge requires one numeric PR, exact --repo, full nonzero 40-digit --match-head-commit SHA and exactly one --merge, --squash or --rebase. No admin, delete-branch, author, file or explicit auto-merge options. GitHub repository queue rules may defer the merge; command acceptance is not proof of completed merge. Each mutation uses the retained once-only private dispatch guard. Git ls-remote requires https://github.com/owner/name.git and accepts --heads, --tags, --refs, --symref, --exit-code, --quiet, and at most one literal full ref. The ls-remote query never opens workspace Git metadata or changes the index. Fetch accepts exactly git fetch https://github.com/owner/name.git refs/heads/branch at the workspace root or an explicit workingDirectory checkout beneath it. API, PR, issue, and ls-remote commands require the workspace root. Fetch imports a bounded validated full object graph and FETCH_HEAD only, preserving HEAD, branches, index and files; source drift refuses the import. Pull accepts exactly git pull --ff-only https://github.com/owner/name.git refs/heads/branch at the root or selected clean ordinary checkout on that branch. It applies a verified fast-forward to regular non-executable files, index and branch under one recoverable exclusive-writer lease after credential revocation. Dirty state, divergent history, untracked collisions, attributes, unsupported layouts/modes and file/directory transitions refuse before writes. Unknown write ownership stays pending; the same call never refetches. No discovery, arbitrary local files, push/fork, templates, or editors. Declare the repository and concrete GitHub-side result. Use simple argument quoting. App credentials are scoped to the declared owner/repository; user credentials retain their own permissions. After a failed command check remote effects before retrying.",
        object(
            json!({"type":"object","properties":{"command":{"type":"string","minLength":1,"maxLength":20000},"description":{"type":"string","minLength":1,"maxLength":500},"repository":{"type":"string"},"workingDirectory":{"type":"string","minLength":1,"maxLength":1000,"description":"Optional source checkout for explicit git fetch, git pull --ff-only or gh-signed-commit, relative to the native workspace or an absolute path inside it. API, PR, issue, and ls-remote commands require the workspace root."}},"required":["command","description"],"additionalProperties":false}),
        ),
        Arc::new(move |input, ctx| {
            let config = config.clone();
            Box::pin(async move {
                let input: GitHubShellInput = serde_json::from_value(input).map_err(|_| {
                    ToolError::InvalidInput("Invalid GitHub command arguments.".into())
                })?;
                match std::panic::AssertUnwindSafe(crate::execution::execute(input, config, ctx))
                    .catch_unwind()
                    .await
                {
                    Ok(result) => result,
                    // A dropped operation guard retains exact cleanup ownership. Never turn
                    // an unexpected waiter/authorizer failure into an ordinary auto-ACK.
                    Err(_) => Err(ToolError::Other(crate::credential_boundary::cleanup_error())),
                }
            })
        }),
    );
    tool.behavior = Some(adam_definitions::tool::CompiledToolBehavior {
        handling: Some(adam_definitions::tool::CompiledToolHandling::Inline {
            completion_on_abort_ms: 60_000,
        }),
        ..Default::default()
    });
    tool.output_schema = Some(object(
        json!({"type":"object","properties":{"exitCode":{"type":"integer"},"stderr":{"type":"string"},"stdout":{"type":"string"},"truncated":{"type":"boolean"}},"required":["exitCode","stderr","stdout","truncated"]}),
    ));
    tool.approval = Some(Approval::Policy(Arc::new(|ctx| {
        Box::pin(async move {
            let Some(input) = ctx.tool_input else {
                return Ok(ApprovalStatus::NotApplicable);
            };
            let valid = serde_json::from_value::<GitHubShellInput>(input)
                .map_err(|_| "Invalid GitHub command arguments.".to_string())
                .and_then(|input| {
                    crate::execution::validate_command(&input)
                        .map(|_| ())
                        .map_err(|error| error.to_string())
                });
            Ok(match valid {
                Ok(()) => ApprovalStatus::NotApplicable,
                Err(reason) => ApprovalStatus::Denied {
                    reason: Some(reason),
                },
            })
        })
    })));
    tool.label = Some(ToolLabel {
        start: Some(Arc::new(|input| {
            input
                .get("description")
                .and_then(JsonValue::as_str)
                .unwrap_or("GitHub command")
                .into()
        })),
        ..Default::default()
    });
    tool
}

fn sign_in_tool(config: Arc<Config>) -> ToolDefinition {
    ToolDefinition::new(
        "Sign in to GitHub without running a GitHub command. After a command rejected its credential, sign in here, check any remote effects, then decide whether to retry that command.",
        object(json!({"type":"object","properties":{},"additionalProperties":false})),
        Arc::new(move |_, ctx| {
            let config = config.clone();
            Box::pin(async move { sign_in(&config, ctx).await })
        }),
    )
}
async fn sign_in(config: &Config, ctx: Arc<dyn ToolContext>) -> Result<ToolOutcome, ToolError> {
    let Some(GitHubConfig::User(config)) = &config.github else {
        return Err(ToolError::message(
            "This Git integration does not use caller sign-in.",
        ));
    };
    if ctx.session().auth.current.is_none()
        || config.authorization.credential_owner() != CredentialOwner::User
    {
        return Err(ToolError::message(
            "GitHub sign-in requires an authenticated caller.",
        ));
    }
    ctx.get_token(
        config.authorization.clone(),
        Some(crate::config::user_auth_options(
            config,
            &ctx.session().id,
            ctx.tool_name(),
        )),
    )
    .await?;
    Ok(ToolOutcome::Value(json!({"signedIn":true})))
}
