//! Real mounted issue and PR CLI refusal and policy evaluation through the harness tool projection.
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
    pub async fn run_pull_requests(&self, context: SharedContext, bundle: CompiledBundle) {
        prepare_tools(&context, &bundle).await;
        let tools = build_dynamic_tools(&*context.lock()).unwrap();
        let definition = tools.iter().find(|tool| tool.name == "gh").unwrap().clone();
        let resource = if self.issues.load(Ordering::SeqCst) {
            "issue"
        } else {
            "pr"
        };
        let branches = if resource == "pr" {
            " --head source-proof --base main"
        } else {
            ""
        };
        let create = json!({"command":format!("gh {resource} create --repo acme/widgets{branches} --title 'Native fixture' --body 'Synthetic token must refuse'"), "description":"Open an explicitly targeted repository item", "repository":"acme/widgets"});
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
        for input in [
            create.clone(),
            json!({"command":format!("gh {resource} list --repo acme/widgets --json number,title"), "description":"List PRs"}),
            json!({"command":format!("gh {resource} view 1 --repo acme/widgets --json number"), "description":"View PR"}),
        ] {
            assert_eq!(
                resolve_tool_approval(&set, "gh", "pr-policy", &input, None)
                    .await
                    .unwrap(),
                Some(ApprovalStatus::UserApproval)
            );
        }
        assert_eq!(self.tokens.load(Ordering::SeqCst), 0);
        assert_eq!(self.counts.gets.load(Ordering::SeqCst), 0);
        let gh = definition.execute.unwrap();
        let journal = current_journal().unwrap();
        self.require_sign_in.store(true, Ordering::SeqCst);
        let lease = journal
            .begin(InlineCompletionCall {
                tool_name: "gh".into(),
                tool_call_id: "requires-sign-in".into(),
            })
            .await
            .unwrap();
        let required = gh(
            create.clone(),
            options("requires-sign-in", Some(lease), CancelToken::new()),
        )
        .await
        .err()
        .expect("pre-dispatch sign-in pause");
        assert!(matches!(
            required,
            ToolError::Authorization(adam_definitions::connection::ConnectionAuthError::Required(
                _
            ))
        ));
        assert!(self.requests.lock().is_empty());
        assert_eq!(self.counts.commands.load(Ordering::SeqCst), 0);
        journal.check_admission().await.unwrap();
        self.require_sign_in.store(false, Ordering::SeqCst);
        for (id, input, allowed) in [
            ("create-denied", create.clone(), false),
            ("pr-create", create.clone(), true),
            (
                "pr-list",
                json!({"command":format!("gh {resource} list --repo acme/widgets --json number,title --limit 5"), "description":"Inspect explicit PRs"}),
                true,
            ),
            (
                "pr-view",
                json!({"command":format!("gh {resource} view 1 --repo acme/widgets --json number,url"), "description":"Inspect one explicit PR"}),
                true,
            ),
        ] {
            self.allowed.store(allowed, Ordering::SeqCst);
            let lease = journal
                .begin(InlineCompletionCall {
                    tool_name: "gh".into(),
                    tool_call_id: id.into(),
                })
                .await
                .unwrap();
            let error = gh(input, options(id, Some(lease), CancelToken::new()))
                .await
                .err()
                .expect("synthetic token must not publish");
            assert!(!error.to_string().contains(TOKEN));
            assert!(
                error.to_string().contains(if allowed {
                    "some effects"
                } else {
                    "not authorized"
                }),
                "{id}: {error}"
            );
            journal
                .check_admission()
                .await
                .expect("exact close acknowledges real journal");
        }
        let before = (
            self.tokens.load(Ordering::SeqCst),
            self.requests.lock().len(),
            self.counts.installs.load(Ordering::SeqCst),
            self.counts.commands.load(Ordering::SeqCst),
        );
        let Err(error) = journal
            .begin(InlineCompletionCall {
                tool_name: "gh".into(),
                tool_call_id: "pr-create".into(),
            })
            .await
        else {
            panic!("the acknowledged create call must not be admitted again");
        };
        assert!(
            error.to_string().contains("cannot be executed again"),
            "{error}"
        );
        assert_eq!(
            before,
            (
                self.tokens.load(Ordering::SeqCst),
                self.requests.lock().len(),
                self.counts.installs.load(Ordering::SeqCst),
                self.counts.commands.load(Ordering::SeqCst)
            )
        );
        journal.check_admission().await.unwrap();
        let requests = self.requests.lock();
        assert_eq!(requests.len(), 4);
        for (request, _, _) in requests.iter() {
            assert_eq!(request.auth.as_ref().unwrap().principal_id, "native-caller");
            assert_eq!(request.token, TOKEN);
            assert_eq!(request.scope, GitHubCredentialScope::User);
            assert_eq!(request.repository(), None);
            assert!(request.argv.contains(&"--repo=acme/widgets".into()));
            assert_eq!(request.argv[1], resource);
        }
        assert_eq!(requests[0].1, 0);
        assert_eq!(requests[0].2, 0);
        assert_eq!(self.counts.installs.load(Ordering::SeqCst), 3);
        assert_eq!(self.counts.commands.load(Ordering::SeqCst), 3);
        assert_eq!(self.counts.closes.load(Ordering::SeqCst), 5);
        assert!(
            !serde_json::to_string(&adam_context::serialize_context(&context.lock()).unwrap())
                .unwrap()
                .contains(TOKEN)
        );
    }
}
