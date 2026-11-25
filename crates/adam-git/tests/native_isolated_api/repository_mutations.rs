//! Real mounted single-item mutations with synthetic credentials and zero remote writes.
use super::*;
use adam_context::SharedContext;
use adam_definitions::approval::{Approval, ApprovalStatus};
use adam_harness::{
    background_tools::create_background_tool_call_batch,
    tools::{build_tool_set_from_definitions, resolve_tool_approval},
};
use adam_runtime::runtime_context_keys::CompiledBundle;
use journey::{options, prepare_tools};

impl journey::Journey {
    pub async fn run_repository_mutations(&self, context: SharedContext, bundle: CompiledBundle) {
        prepare_tools(&context, &bundle).await;
        let definition = build_dynamic_tools(&*context.lock())
            .unwrap()
            .into_iter()
            .find(|tool| tool.name == "gh")
            .unwrap();
        let guarded = adam_harness::agent_approval::with_agent_approval_on_tool(
            definition.clone(),
            Some(Approval::always().request_policy()),
        );
        let set = build_tool_set_from_definitions(
            &Default::default(),
            &create_background_tool_call_batch(),
            None,
            None,
            &[guarded],
        )
        .unwrap();
        let mut inputs: Vec<_> = ["issue", "pr"]
            .into_iter()
            .flat_map(|resource| {
                ["edit", "comment", "close", "reopen"].into_iter().map(move |action| {
                let text = match action {
                    "edit" => " --title 'Synthetic fixture title' --body 'Synthetic fixture body'",
                    "comment" => " --body 'Synthetic fixture body'",
                    _ => "",
                };
                (format!("{resource}-{action}"), json!({
                    "command":format!("gh {resource} {action} 1 --repo acme/widgets{text}"),
                    "description":"Apply one explicit repository mutation",
                    "repository":"acme/widgets"
                }))
            })
            })
            .collect();
        inputs.extend(
            [
                ("diff", ""),
                ("diff-patch", " --patch"),
                ("diff-names", " --name-only"),
                ("checks", " --required"),
            ]
            .into_iter()
            .map(|(id, options)| {
                let action = if id == "checks" { "checks" } else { "diff" };
                (
                    format!("pr-{id}"),
                    json!({
                        "command":format!("gh pr {action} 1 --repo acme/widgets{options}"),
                        "description":"Read one explicit pull request", "repository":"acme/widgets"
                    }),
                )
            }),
        );
        inputs.extend(["--merge", "--squash", "--rebase"].into_iter().map(|method| {
            (format!("pr-merge-{method}"), json!({
                "command":format!("gh pr merge 1 --repo acme/widgets --match-head-commit {} {method}", "1".repeat(40)),
                "description":"Merge one explicit approved PR head", "repository":"acme/widgets"
            }))
        }));
        for (_, input) in &inputs {
            assert_eq!(
                resolve_tool_approval(&set, "gh", "mutation-policy", input, None)
                    .await
                    .unwrap(),
                Some(ApprovalStatus::UserApproval)
            );
        }
        let mut wrong = inputs[0].1.clone();
        wrong["repository"] = json!("foreign/private");
        assert!(matches!(
            resolve_tool_approval(&set, "gh", "wrong-repo", &wrong, None)
                .await
                .unwrap(),
            Some(ApprovalStatus::Denied { .. })
        ));
        assert_eq!(self.tokens.load(Ordering::SeqCst), 0);
        assert_eq!(self.counts.gets.load(Ordering::SeqCst), 0);
        let gh = definition.execute.unwrap();
        let journal = current_journal().unwrap();
        let denied = journal
            .begin(InlineCompletionCall {
                tool_name: "gh".into(),
                tool_call_id: "mutation-denied".into(),
            })
            .await
            .unwrap();
        let error = gh(
            inputs[0].1.clone(),
            options("mutation-denied", Some(denied), CancelToken::new()),
        )
        .await
        .err()
        .expect("the authorizer must refuse before effects");
        assert!(error.to_string().contains("not authorized"));
        journal.check_admission().await.unwrap();
        assert_eq!(self.counts.installs.load(Ordering::SeqCst), 0);
        assert_eq!(self.counts.commands.load(Ordering::SeqCst), 0);
        self.allowed.store(true, Ordering::SeqCst);
        for (id, input) in &inputs {
            let lease = journal
                .begin(InlineCompletionCall {
                    tool_name: "gh".into(),
                    tool_call_id: id.clone(),
                })
                .await
                .unwrap();
            let error = match gh(input.clone(), options(id, Some(lease), CancelToken::new())).await
            {
                Err(error) => error,
                Ok(adam_definitions::tool::ToolOutcome::Value(value)) => panic!("{id}: {value}"),
                Ok(_) => panic!("{id}: unexpected non-value outcome"),
            };
            assert!(!error.to_string().contains(TOKEN));
            assert!(error.to_string().contains("some effects"), "{id}: {error}");
            journal.check_admission().await.unwrap();
        }
        let before = (
            self.tokens.load(Ordering::SeqCst),
            self.requests.lock().len(),
            self.counts.installs.load(Ordering::SeqCst),
            self.counts.commands.load(Ordering::SeqCst),
            self.counts.closes.load(Ordering::SeqCst),
        );
        let Err(error) = journal
            .begin(InlineCompletionCall {
                tool_name: "gh".into(),
                tool_call_id: inputs[0].0.clone(),
            })
            .await
        else {
            panic!("the acknowledged mutation must not be admitted twice")
        };
        assert!(error.to_string().contains("cannot be executed again"));
        let Err(error) = journal
            .begin(InlineCompletionCall {
                tool_name: "gh".into(),
                tool_call_id: inputs.last().unwrap().0.clone(),
            })
            .await
        else {
            panic!("the exact merge call cannot be admitted twice")
        };
        assert!(error.to_string().contains("cannot be executed again"));
        assert_eq!(
            before,
            (
                self.tokens.load(Ordering::SeqCst),
                self.requests.lock().len(),
                self.counts.installs.load(Ordering::SeqCst),
                self.counts.commands.load(Ordering::SeqCst),
                self.counts.closes.load(Ordering::SeqCst)
            )
        );
        // The first allowed call reuses the valid caller token from the denial; each actual
        // credential rejection then evicts it. Policy still sees all sixteen actual commands.
        assert_eq!(before, (15, 16, 15, 15, 16));
        for (request, _, _) in self.requests.lock().iter() {
            assert_eq!(request.auth.as_ref().unwrap().principal_id, "native-caller");
            assert_eq!(request.token, TOKEN);
            assert_eq!(request.scope, GitHubCredentialScope::User);
            assert!(request.argv.contains(&"--repo=acme/widgets".into()));
            assert_eq!(request.argv[3], "1");
            if request.argv[2] == "merge" {
                assert!(
                    request
                        .argv
                        .contains(&format!("--match-head-commit={}", "1".repeat(40)))
                );
                assert_eq!(
                    request
                        .argv
                        .iter()
                        .filter(|value| matches!(
                            value.as_str(),
                            "--merge" | "--squash" | "--rebase"
                        ))
                        .count(),
                    1
                );
            }
        }
        assert!(
            !serde_json::to_string(&adam_context::serialize_context(&context.lock()).unwrap())
                .unwrap()
                .contains(TOKEN)
        );
    }
}
