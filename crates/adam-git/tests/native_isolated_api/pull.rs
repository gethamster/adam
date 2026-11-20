//! Actual mounted pull authorization and private durable cleanup; fixed-host refusal only.
use super::*;
use adam_context::{ContextReaderExt, SharedContext};
use adam_runtime::runtime_context_keys::CompiledBundle;

pub(super) fn input() -> serde_json::Value {
    json!({"command":"git pull --ff-only https://github.com/acme/widgets.git refs/heads/main",
        "repository":"acme/widgets", "description":"Fast-forward the selected clean checkout", "workingDirectory":"repos/selected"})
}

impl journey::Journey {
    pub async fn run_pull(&self, context: SharedContext, bundle: CompiledBundle) {
        let access = context.lock().get(&SANDBOX_KEY).unwrap().clone();
        let source = access.get().await.unwrap().unwrap();
        super::fetch::seed_nested_checkouts(source.as_ref()).await;
        let before = super::fetch::snapshot(source.as_ref()).await;
        journey::prepare_tools(&context, &bundle).await;
        let tools = build_dynamic_tools(&*context.lock()).unwrap();
        let gh = tools
            .iter()
            .find(|tool| tool.name == "gh")
            .unwrap()
            .execute
            .clone()
            .unwrap();
        let sign_in = tools
            .iter()
            .find(|tool| tool.name == "sign_in")
            .unwrap()
            .execute
            .clone()
            .unwrap();
        let journal = current_journal().unwrap();
        let mut wrong = input();
        wrong["repository"] = json!("acme/other");
        assert!(
            gh(
                wrong,
                journey::options("pull-wrong-repository", None, CancelToken::new())
            )
            .await
            .is_err()
        );
        assert_eq!(self.tokens.load(Ordering::SeqCst), 0);
        assert_eq!(self.counts.opens.load(Ordering::SeqCst), 0);

        // A dirty selected checkout refuses during the actual owner's snapshot, before tokens.
        let changed = source
            .run(adam_definitions::sandbox::SandboxRunOptions::shell(
                "printf dirty >> /workspace/repos/selected/README",
            ))
            .await
            .unwrap();
        assert_eq!(changed.exit_code, 0);
        let lease = journal
            .begin(InlineCompletionCall {
                tool_name: "gh".into(),
                tool_call_id: "pull-dirty".into(),
            })
            .await
            .unwrap();
        assert!(
            gh(
                input(),
                journey::options("pull-dirty", Some(lease), CancelToken::new())
            )
            .await
            .is_err()
        );
        assert_eq!(self.tokens.load(Ordering::SeqCst), 0);
        assert_eq!(self.counts.installs.load(Ordering::SeqCst), 0);
        journal.check_admission().await.unwrap();
        let restored = source
            .run(adam_definitions::sandbox::SandboxRunOptions::shell(
                "cp /workspace/README /workspace/repos/selected/README",
            ))
            .await
            .unwrap();
        assert_eq!(restored.exit_code, 0);

        let lease = journal
            .begin(InlineCompletionCall {
                tool_name: "gh".into(),
                tool_call_id: "pull-denied".into(),
            })
            .await
            .unwrap();
        let error = gh(
            input(),
            journey::options("pull-denied", Some(lease), CancelToken::new()),
        )
        .await
        .err()
        .unwrap();
        assert!(error.to_string().contains("not authorized"), "{error}");
        assert_eq!(self.counts.installs.load(Ordering::SeqCst), 0);
        assert_eq!(self.counts.commands.load(Ordering::SeqCst), 0);
        journal.check_admission().await.unwrap();
        {
            let requests = self.requests.lock();
            assert_eq!(requests.len(), 1);
            assert_eq!(
                requests[0].0.argv,
                adam_git::parse_command(input()["command"].as_str().unwrap()).unwrap()
            );
            assert_eq!(requests[0].0.auth, auth().current);
            assert_eq!(requests[0].0.scope, GitHubCredentialScope::User);
            assert_eq!(requests[0].0.token, TOKEN);
        }
        self.allowed.store(true, Ordering::SeqCst);
        let lease = journal
            .begin(InlineCompletionCall {
                tool_name: "gh".into(),
                tool_call_id: "pull-fixed-401".into(),
            })
            .await
            .unwrap();
        let error = gh(
            input(),
            journey::options("pull-fixed-401", Some(lease), CancelToken::new()),
        )
        .await
        .err()
        .unwrap();
        assert!(error.to_string().contains("some effects"), "{error}");
        assert!(!error.to_string().contains(TOKEN));
        assert!(!error.to_string().contains("Basic "));
        assert_eq!(self.counts.installs.load(Ordering::SeqCst), 1);
        assert_eq!(self.counts.commands.load(Ordering::SeqCst), 1);
        assert_eq!(super::fetch::snapshot(source.as_ref()).await, before);
        journal.check_admission().await.unwrap();
        let commands = self.counts.commands.load(Ordering::SeqCst);
        sign_in(
            json!({}),
            journey::options("pull-auth-only", None, CancelToken::new()),
        )
        .await
        .unwrap();
        assert_eq!(self.counts.commands.load(Ordering::SeqCst), commands);
        // Replaying a physically dispatched call is refused before another credential/HTTP.
        let tokens = self.tokens.load(Ordering::SeqCst);
        let lease = journal
            .begin(InlineCompletionCall {
                tool_name: "gh".into(),
                tool_call_id: "pull-fixed-401".into(),
            })
            .await
            .unwrap();
        assert!(
            gh(
                input(),
                journey::options("pull-fixed-401", Some(lease), CancelToken::new())
            )
            .await
            .is_err()
        );
        assert_eq!(self.tokens.load(Ordering::SeqCst), tokens);
        assert_eq!(self.counts.commands.load(Ordering::SeqCst), commands);
        journal.check_admission().await.unwrap();

        self.allowed.store(false, Ordering::SeqCst);
        self.counts.fail_close.store(true, Ordering::SeqCst);
        let lease = journal
            .begin(InlineCompletionCall {
                tool_name: "gh".into(),
                tool_call_id: "pull-unknown-close".into(),
            })
            .await
            .unwrap();
        assert!(
            gh(
                input(),
                journey::options("pull-unknown-close", Some(lease), CancelToken::new())
            )
            .await
            .is_err()
        );
        assert!(journal.check_admission().await.is_err());
        self.counts.fail_close.store(false, Ordering::SeqCst);
        dispatch_stream_event_hooks(DispatchStreamEventHooksInput {
            can_cancel_turn: false,
            ctx: &context,
            registry: bundle.hook_registry(),
            event: &StreamEvent {
                body: StreamEventBody::TurnStarted(TurnStartedData {
                    sequence: 1,
                    turn_id: "pull-cleanup-recovery".into(),
                    trace: None,
                }),
                meta: None,
            },
        })
        .await
        .unwrap();
        journal.check_admission().await.unwrap();
        assert_eq!(super::fetch::snapshot(source.as_ref()).await, before);
    }
}
