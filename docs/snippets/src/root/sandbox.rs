//! Snippets for `docs/sandbox.md`.

use adam::prelude::*;

/// The default: no `agent/sandbox.rs` at all. Nothing to author; shown here only as a
/// documentation anchor (there is no macro invocation to compile-check for "absence of a file").
pub const DEFAULT_SANDBOX_NOTE: &str =
    "omit agent/sandbox.rs entirely to get the availability-aware default backend chain";

/// `agent/tools/run_analysis.rs`: a tool that writes a script into the sandbox, runs it, and
/// checks the exit code before reporting success. Mirrors eve's `ctx.getSandbox()` example.
#[derive(Debug, Deserialize, JsonSchema)]
pub struct RunAnalysisInput {
    /// Python script to run.
    pub script: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct RunAnalysisOutput {
    pub stdout: String,
}

/// Run a Python analysis script and return its output.
#[adam::tool]
pub async fn run_analysis(
    input: RunAnalysisInput,
    ctx: &dyn ToolContext,
) -> Result<RunAnalysisOutput, anyhow::Error> {
    let sandbox = ctx
        .get_sandbox()
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    sandbox
        .write_text_file("analysis/run.py", input.script)
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    let result = sandbox
        .run(adam::SandboxRunOptions {
            cmd: "python".to_string(),
            args: vec!["analysis/run.py".to_string()],
            ..Default::default()
        })
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    if result.exit_code != 0 {
        anyhow::bail!(
            "Analysis failed (exit {}): {}",
            result.exit_code,
            if result.stderr.is_empty() {
                &result.stdout
            } else {
                &result.stderr
            }
        );
    }
    Ok(RunAnalysisOutput {
        stdout: result.stdout,
    })
}

/// Overriding the sandbox: `agent/sandbox.rs`, wrapping `adam_sandbox::define_sandbox`.
/// Mirrors eve's `defineSandbox({ backend, onSession, bootstrap, revalidationKey })`; `on_session`
/// calls `ctx.use_session(opts)` the same way eve's hook calls `await use({ networkPolicy })`.
pub mod deny_all_by_default {
    adam::sandbox!(
        adam_sandbox::define_sandbox(adam_sandbox::DefineSandboxInput {
            description: Some("deny-all by default".to_string()),
            on_session: Some(::std::sync::Arc::new(|ctx: adam::SandboxSessionContext| {
                Box::pin(async move {
                    (ctx.use_session)(Some(adam::serde_json::json!({
                        "networkPolicy": "deny-all",
                    })))
                    .await?;
                    Ok(())
                })
            })),
            ..Default::default()
        })
        .expect("valid sandbox definition")
    );
}

/// Opting a declared subagent into sharing its parent's live sandbox instead of owning one.
pub mod inherit_parent_sandbox {
    adam::sandbox!(adam_sandbox::define_inherited_sandbox(
        ::std::sync::Arc::new(|ctx: adam::SandboxParentDefinitionContext| {
            Box::pin(async move {
                ctx.parent
                    .map(|reference| reference.sandbox)
                    .ok_or_else(|| "reviewer must run as a child".into())
            })
        })
    ));
}

/// A per-domain credential-brokering allow-list: the header is injected at the firewall, so the
/// secret never enters the sandbox process.
pub fn github_allow_list() -> adam::SandboxNetworkPolicy {
    adam::SandboxNetworkPolicy::Allow {
        allow: ::std::collections::BTreeMap::from([
            (
                "github.com".to_string(),
                vec![adam::DomainRule {
                    match_: None,
                    transform: Some(vec![adam::HeaderTransform {
                        headers: ::std::collections::BTreeMap::from([(
                            "authorization".to_string(),
                            "Basic your_base64_credentials_here".to_string(),
                        )]),
                    }]),
                }],
            ),
            ("*".to_string(), vec![adam::DomainRule::default()]),
        ]),
    }
}

#[cfg(test)]
mod tests {
    use adam::Export;

    #[test]
    fn sandbox_sample_builds() {
        assert!(matches!(
            super::deny_all_by_default::__adam_default(),
            Export::Sandbox(_)
        ));
    }

    #[test]
    fn inherited_sandbox_sample_builds() {
        assert!(matches!(
            super::inherit_parent_sandbox::__adam_default(),
            Export::Sandbox(_)
        ));
    }

    #[test]
    fn allow_list_has_a_catch_all() {
        let adam::SandboxNetworkPolicy::Allow { allow } = super::github_allow_list() else {
            panic!("expected an allow-list policy");
        };
        assert!(allow.contains_key("*"));
    }
}
