//! Mounted fixed-target Git transport; positive synthetic TLS bytes have a separate proxy fixture.
use super::*;
use adam_context::SharedContext;
use adam_runtime::runtime_context_keys::CompiledBundle;

pub(super) fn input() -> serde_json::Value {
    json!({"command":"git ls-remote --heads --refs https://github.com/acme/widgets.git", "description":"Inspect the explicit repository refs", "repository":"acme/widgets"})
}

impl journey::Journey {
    pub async fn run_remote_refs(&self, context: SharedContext, bundle: CompiledBundle) {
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
        let mut mismatched = input();
        mismatched["repository"] = json!("acme/other");
        let invalid = gh(
            mismatched,
            journey::options("refs-invalid", None, CancelToken::new()),
        )
        .await
        .err()
        .unwrap();
        assert!(invalid.to_string().contains("must match"));
        assert_eq!(self.tokens.load(Ordering::SeqCst), 0);
        assert_eq!(self.counts.gets.load(Ordering::SeqCst), 0);
        assert!(self.requests.lock().is_empty());
        // Declaring an allowed repository cannot narrow a broad User credential.
        self.repository_allowlist.store(true, Ordering::SeqCst);
        let lease = journal
            .begin(InlineCompletionCall {
                tool_name: "gh".into(),
                tool_call_id: "refs-denied".into(),
            })
            .await
            .unwrap();
        let error = gh(
            input(),
            journey::options("refs-denied", Some(lease), CancelToken::new()),
        )
        .await
        .err()
        .unwrap();
        assert!(error.to_string().contains("not authorized"));
        assert_eq!(self.counts.installs.load(Ordering::SeqCst), 0);
        assert_eq!(self.counts.commands.load(Ordering::SeqCst), 0);
        journal.check_admission().await.unwrap();
        self.cancel_waiter(&journal, &gh, &context, input()).await;
        assert_eq!(self.counts.commands.load(Ordering::SeqCst), 0);
        self.repository_allowlist.store(false, Ordering::SeqCst);
        self.allowed.store(true, Ordering::SeqCst);
        let lease = journal
            .begin(InlineCompletionCall {
                tool_name: "gh".into(),
                tool_call_id: "refs-fixed-401".into(),
            })
            .await
            .unwrap();
        let rejected = gh(
            input(),
            journey::options("refs-fixed-401", Some(lease), CancelToken::new()),
        )
        .await
        .err()
        .expect("synthetic Git credential must refuse");
        assert!(rejected.to_string().contains("some effects"), "{rejected}");
        assert!(!rejected.to_string().contains(TOKEN));
        assert_eq!(self.counts.installs.load(Ordering::SeqCst), 1);
        assert_eq!(self.counts.commands.load(Ordering::SeqCst), 1);
        journal.check_admission().await.unwrap();
        let commands = self.counts.commands.load(Ordering::SeqCst);
        assert!(matches!(
            sign_in(
                json!({}),
                journey::options("refs-sign-in", None, CancelToken::new())
            )
            .await,
            Ok(ToolOutcome::Value(_))
        ));
        assert_eq!(
            self.counts.commands.load(Ordering::SeqCst),
            commands,
            "sign-in must not replay the ref query"
        );
        assert_eq!(self.evictions.load(Ordering::SeqCst), 1);
        // Failed exact cleanup remains a critical unknown outcome, even for a read-only query.
        self.allowed.store(false, Ordering::SeqCst);
        self.counts.fail_close.store(true, Ordering::SeqCst);
        let lease = journal
            .begin(InlineCompletionCall {
                tool_name: "gh".into(),
                tool_call_id: "refs-unknown-close".into(),
            })
            .await
            .unwrap();
        let unknown = gh(
            input(),
            journey::options("refs-unknown-close", Some(lease), CancelToken::new()),
        )
        .await
        .err()
        .unwrap();
        assert!(
            unknown
                .to_string()
                .contains("cleanup could not be confirmed")
        );
        assert!(
            journal
                .check_admission()
                .await
                .unwrap_err()
                .is_boundary_hook()
        );
        dispatch_stream_event_hooks(DispatchStreamEventHooksInput {
            can_cancel_turn: false,
            ctx: &context,
            registry: bundle.hook_registry(),
            event: &StreamEvent {
                body: StreamEventBody::TurnStarted(TurnStartedData {
                    sequence: 1,
                    turn_id: "refs-recovery".into(),
                    trace: None,
                }),
                meta: None,
            },
        })
        .await
        .unwrap();
        journal.check_admission().await.unwrap();
        assert_eq!(self.counts.commands.load(Ordering::SeqCst), commands);
        let requests = self.requests.lock();
        assert_eq!(requests.len(), 4);
        for (request, _, _) in requests.iter() {
            assert_eq!(request.auth.as_ref().unwrap().principal_id, "native-caller");
            assert_eq!(request.scope, GitHubCredentialScope::User);
            assert_eq!(request.repository(), None);
            assert_eq!(request.token, TOKEN);
            assert_eq!(
                request.argv,
                adam_git::parse_command(input()["command"].as_str().unwrap()).unwrap()
            );
        }
        assert!(
            !serde_json::to_string(&adam_context::serialize_context(&context.lock()).unwrap())
                .unwrap()
                .contains(TOKEN)
        );
    }
}
