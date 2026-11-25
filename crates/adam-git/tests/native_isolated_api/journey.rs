//! Exercises the actual replayed callbacks and the workflow-owned durable acknowledgement.
use super::*;
use adam_context::{ContextReaderExt, SharedContext};
use adam_harness::{execute_tool::HarnessExecuteFn, inline_completion::InlineCompletionJournal};
use adam_runtime::runtime_context_keys::CompiledBundle;
use adam_workflow::WorkflowCtx;

#[derive(Clone, Default)]
pub struct Journey {
    pub counts: Arc<Counts>,
    pub tokens: Arc<AtomicUsize>,
    pub evictions: Arc<AtomicUsize>,
    pub allowed: Arc<AtomicBool>,
    pub repository_allowlist: Arc<AtomicBool>,
    pub signed_commit: Arc<AtomicBool>,
    pub pull_requests: Arc<AtomicBool>,
    pub issues: Arc<AtomicBool>,
    pub repository_mutations: Arc<AtomicBool>,
    pub pr_approval: Arc<AtomicBool>,
    pub remote_refs: Arc<AtomicBool>,
    pub fetch: Arc<AtomicBool>,
    pub pull: Arc<AtomicBool>,
    pub token_principals: Arc<parking_lot::Mutex<Vec<String>>>,
    pub require_sign_in: Arc<AtomicBool>,
    pub hold: Arc<AtomicBool>,
    pub entered: Arc<tokio::sync::Notify>,
    pub requests: Arc<parking_lot::Mutex<Vec<(adam_git::GitHubAuthorizeRequest, usize, usize)>>>,
}
impl Journey {
    pub fn config(&self) -> Config {
        let tokens = self.tokens.clone();
        let evictions = self.evictions.clone();
        let token_principals = self.token_principals.clone();
        let require_sign_in = self.require_sign_in.clone();
        let provider = Arc::new(StaticAuthorization {
            credential_owner: CredentialOwner::User,
            display_name: Some("Synthetic native fixture".into()),
            connector: None,
            get_token: Arc::new(move |request| {
                if let adam_definitions::connection::ConnectionPrincipal::User { id, .. } =
                    request.principal
                {
                    token_principals.lock().push(id);
                }
                tokens.fetch_add(1, Ordering::SeqCst);
                let required = require_sign_in.load(Ordering::SeqCst);
                Box::pin(async move {
                    if required {
                        return Err(adam_definitions::connection::ConnectionAuthError::required(
                            "Synthetic fixture sign-in",
                        ));
                    }
                    Ok(TokenResult {
                        token: TOKEN.into(),
                        expires_at: None,
                        provider_subject: None,
                    })
                })
            }),
            evict: Some(Arc::new(move |_| {
                evictions.fetch_add(1, Ordering::SeqCst);
                Box::pin(async {})
            })),
        });
        let state = self.clone();
        Config::new(GitHubConfig::User(GitHubUserConfig::new(
            provider,
            Arc::new(move |request| {
                let state = state.clone();
                let repository_allowed = request.repository() == Some("acme/allowed");
                state.requests.lock().push((
                    request,
                    state.counts.installs.load(Ordering::SeqCst),
                    state.counts.commands.load(Ordering::SeqCst),
                ));
                Box::pin(async move {
                    if state.hold.load(Ordering::SeqCst) {
                        state.entered.notify_one();
                        std::future::pending::<()>().await;
                    }
                    Ok(if state.repository_allowlist.load(Ordering::SeqCst) {
                        repository_allowed
                    } else {
                        state.allowed.load(Ordering::SeqCst)
                    })
                })
            }),
        )))
    }

    pub async fn workflow(
        &self,
        workflow: &WorkflowCtx,
        bundle: CompiledBundle,
        access: Arc<dyn SandboxAccess>,
        network: bool,
    ) -> Result<serde_json::Value, adam_workflow::StepError> {
        let mut container = ContextContainer::new();
        let session_id = workflow.run_id();
        let auth = auth();
        container.set(&SESSION_ID_KEY, session_id.clone());
        container.set(&AUTH_KEY, auth.current.clone());
        container.set_virtual_context(
            &SESSION_KEY,
            Session {
                session_id,
                auth,
                turn: SessionTurn {
                    id: "native-turn".into(),
                    sequence: 0,
                },
                parent: None,
            },
        );
        container.set(&BUNDLE_KEY, bundle.clone());
        container.set_virtual_context(&SANDBOX_KEY, access);
        container.set(&adam_context::keys::STATIC_MODEL_REFERENCE_KEY, None);
        adam_connections::install_tool_authorization_factory(&mut container);
        let context = share(container);
        adam_session::inline_completion::install_inline_completion_journal(&context, workflow);
        let state = self.clone();
        let result =
            std::panic::AssertUnwindSafe(adam_context::scoped(context.clone(), async move {
                if state.repository_mutations.load(Ordering::SeqCst) {
                    state.run_repository_mutations(context, bundle).await;
                } else if state.pull.load(Ordering::SeqCst) {
                    if state.pr_approval.load(Ordering::SeqCst) {
                        state.run_pr_approval(context, bundle).await;
                    } else {
                        state.run_pull(context, bundle).await;
                    }
                } else if state.fetch.load(Ordering::SeqCst) {
                    if state.pr_approval.load(Ordering::SeqCst) {
                        state.run_fetch_approval(context, bundle).await;
                    } else {
                        state.run_fetch(context, bundle).await;
                    }
                } else if state.pr_approval.load(Ordering::SeqCst) {
                    state.run_pr_approval(context, bundle).await;
                } else if state.remote_refs.load(Ordering::SeqCst) {
                    state.run_remote_refs(context, bundle).await;
                } else if state.pull_requests.load(Ordering::SeqCst) {
                    state.run_pull_requests(context, bundle).await;
                } else if state.signed_commit.load(Ordering::SeqCst) {
                    state.run_signed(context, bundle).await;
                } else if state.repository_allowlist.load(Ordering::SeqCst) {
                    state.run_repository_allowlist(context, bundle).await;
                } else {
                    state.run(context, bundle, network).await;
                }
                Ok(json!({"qualified":true,"network":network}))
            }))
            .catch_unwind()
            .await;
        result.unwrap_or_else(|_| Ok(json!({"fixturePanicked":true})))
    }

    async fn run_signed(&self, context: SharedContext, bundle: CompiledBundle) {
        let access = context.lock().get(&SANDBOX_KEY).unwrap().clone();
        let source = access.get().await.unwrap().unwrap();
        super::fetch::seed_nested_checkouts(source.as_ref()).await;
        let source_before = super::fetch::snapshot(source.as_ref()).await;
        prepare_tools(&context, &bundle).await;
        let tools = build_dynamic_tools(&*context.lock()).unwrap();
        let gh = tools
            .iter()
            .find(|tool| tool.name == "gh")
            .unwrap()
            .execute
            .clone()
            .unwrap();
        let journal = current_journal().unwrap();
        let mut input = json!({"command":"gh-signed-commit --repo acme/widgets --branch main -m 'Publish staged fixture'",
            "description":"Publish the authorized staged fixture", "repository":"acme/widgets"});
        for (id, directory) in [
            ("signed-nonrepo", "repos/not-a-checkout"),
            ("signed-subdir", "repos/selected/src"),
        ] {
            input["workingDirectory"] = json!(directory);
            let lease = journal
                .begin(InlineCompletionCall {
                    tool_name: "gh".into(),
                    tool_call_id: id.into(),
                })
                .await
                .unwrap();
            gh(input.clone(), options(id, Some(lease), CancelToken::new()))
                .await
                .err()
                .expect("source snapshot must refuse before credentials");
            assert_eq!(self.tokens.load(Ordering::SeqCst), 0);
            assert!(self.requests.lock().is_empty());
            assert_eq!(self.counts.installs.load(Ordering::SeqCst), 0);
            journal.check_admission().await.unwrap();
        }
        for (id, allowed, directory) in [
            ("signed-denied", false, "."),
            ("signed-fixed-401", true, "/workspace/"),
            ("signed-nested-denied", false, "repos/selected"),
            ("signed-nested-fixed-401", true, "repos/selected"),
        ] {
            input["workingDirectory"] = json!(directory);
            self.allowed.store(allowed, Ordering::SeqCst);
            let lease = journal
                .begin(InlineCompletionCall {
                    tool_name: "gh".into(),
                    tool_call_id: id.into(),
                })
                .await
                .unwrap();
            let result = gh(input.clone(), options(id, Some(lease), CancelToken::new())).await;
            let error = result
                .err()
                .expect("synthetic credentials must never publish on fixed GitHub");
            assert!(!error.to_string().contains(TOKEN));
            if allowed {
                assert!(error.to_string().contains("401"), "{error}");
            } else {
                assert!(error.to_string().contains("not authorized"), "{error}");
            }
            journal
                .check_admission()
                .await
                .expect("positive exact close must ACK");
        }
        {
            let requests = self.requests.lock();
            assert_eq!(requests.len(), 4);
            for (index, (request, installs, commands)) in requests.iter().enumerate() {
                assert_eq!(request.auth.as_ref().unwrap().principal_id, "native-caller");
                assert_eq!(request.scope, GitHubCredentialScope::User);
                assert_eq!(request.repository(), None);
                assert_eq!(request.token, TOKEN);
                assert_eq!(
                    request.argv,
                    adam_git::parse_command(input["command"].as_str().unwrap()).unwrap()
                );
                assert_eq!(*installs, if index < 2 { 0 } else { 1 });
                assert_eq!(*commands, 0);
            }
        }
        assert_eq!(super::fetch::snapshot(source.as_ref()).await, source_before);
        assert_eq!(self.counts.installs.load(Ordering::SeqCst), 2);
        assert_eq!(self.counts.closes.load(Ordering::SeqCst), 6);
        assert_eq!(self.evictions.load(Ordering::SeqCst), 2);
        assert!(
            !serde_json::to_string(&adam_context::serialize_context(&context.lock()).unwrap())
                .unwrap()
                .contains(TOKEN)
        );
    }

    async fn run_repository_allowlist(&self, context: SharedContext, bundle: CompiledBundle) {
        prepare_tools(&context, &bundle).await;
        let tools = build_dynamic_tools(&*context.lock()).unwrap();
        let gh = tools
            .iter()
            .find(|tool| tool.name == "gh")
            .unwrap()
            .execute
            .clone()
            .unwrap();
        let journal = current_journal().unwrap();
        // A model declaration must not narrow a caller's broad token, even when the command
        // appears to use that same repository. Omitted declarations also remain unscoped.
        let cases = [
            ("gh api repos/acme/private", Some("acme/allowed")),
            (
                r#"gh api graphql --raw-field 'query={repository(owner:"acme",name:"private"){name}}'"#,
                Some("acme/allowed"),
            ),
            ("gh api repos/acme/allowed", Some("acme/allowed")),
            ("gh api user", None),
        ];
        for (index, (command, repository)) in cases.into_iter().enumerate() {
            let id = format!("user-repository-allowlist-{index}");
            let lease = journal
                .begin(InlineCompletionCall {
                    tool_name: "gh".into(),
                    tool_call_id: id.clone(),
                })
                .await
                .unwrap();
            let denied = gh(json!({"command":command,"description":"Inspect synthetic repository authorization","repository":repository}),options(&id,Some(lease),CancelToken::new())).await.err().expect("user repository policy must refuse");
            assert!(denied.to_string().contains("not authorized"));
            self.no_command();
            journal.check_admission().await.unwrap();
        }
        let requests = self.requests.lock();
        assert_eq!(
            requests.len(),
            4,
            "every supported command reaches the actual authorizer"
        );
        for ((command, _), (request, installs, commands)) in cases.iter().zip(requests.iter()) {
            assert_eq!(request.argv, adam_git::parse_command(command).unwrap());
            assert_eq!(request.repository(), None);
            assert_eq!(request.scope, GitHubCredentialScope::User);
            assert_eq!(request.auth.as_ref().unwrap().principal_id, "native-caller");
            assert_eq!(request.token, TOKEN);
            assert_eq!((*installs, *commands), (0, 0));
        }
        assert_eq!(
            self.counts.closes.load(Ordering::SeqCst),
            4,
            "denied preflight handles close before journal ACK"
        );
        let host_resolutions = self.tokens.load(Ordering::SeqCst);
        assert!(
            host_resolutions > 0,
            "authorize still receives the host-selected token"
        );
        eprintln!(
            "unscoped user policy: authorizer_calls=4 host_token_resolutions={host_resolutions} credential_installs=0 authenticated_commands=0"
        );
    }

    async fn run(&self, context: SharedContext, bundle: CompiledBundle, network: bool) {
        prepare_tools(&context, &bundle).await;
        let tools = build_dynamic_tools(&*context.lock()).unwrap();
        let definition = tools
            .iter()
            .find(|tool| tool.name == "gh")
            .expect("compiled native gh");
        let gh = definition.execute.clone().unwrap();
        let sign_in = tools
            .iter()
            .find(|tool| tool.name == "sign_in")
            .unwrap()
            .execute
            .clone()
            .unwrap();
        let journal = current_journal().unwrap();
        let denied = call(&journal, &gh, "denied")
            .await
            .err()
            .expect("denied caller");
        assert!(denied.to_string().contains("not authorized"), "{denied}");
        self.no_command();
        journal.check_admission().await.unwrap();
        self.cancel_waiter(&journal, &gh, &context, input()).await;
        self.no_command();
        self.counts.fail_close.store(true, Ordering::SeqCst);
        let failure = call(&journal, &gh, "failed-close")
            .await
            .err()
            .expect("native cleanup failure");
        assert!(
            failure
                .to_string()
                .contains("cleanup could not be confirmed"),
            "{failure}"
        );
        assert!(
            journal
                .check_admission()
                .await
                .expect_err("pending cleanup")
                .is_boundary_hook()
        );
        dispatch_stream_event_hooks(DispatchStreamEventHooksInput {
            can_cancel_turn: false,
            ctx: &context,
            registry: bundle.hook_registry(),
            event: &StreamEvent {
                body: StreamEventBody::TurnStarted(TurnStartedData {
                    sequence: 1,
                    turn_id: "recovery".into(),
                    trace: None,
                }),
                meta: None,
            },
        })
        .await
        .unwrap();
        journal.check_admission().await.unwrap();
        self.no_command();
        assert_eq!(self.counts.closes.load(Ordering::SeqCst), 4);
        if network {
            self.api(&journal, &gh, &sign_in).await;
        }
        let requests = self.requests.lock();
        assert_eq!(requests.len(), if network { 4 } else { 3 });
        for (request, installs, commands) in requests.iter() {
            assert_eq!(request.auth.as_ref().unwrap().principal_id, "native-caller");
            assert_eq!(request.repository(), None);
            assert_eq!(request.scope, GitHubCredentialScope::User);
            assert_eq!(request.token, TOKEN);
            assert_eq!(request.argv, ["gh", "api", "user"]);
            assert_eq!(
                (*installs, *commands),
                (0, 0),
                "every authorizer runs before any credential lease/command"
            );
        }
        let public =
            serde_json::to_string(&adam_context::serialize_context(&context.lock()).unwrap())
                .unwrap();
        assert!(!public.contains(TOKEN));
    }
    fn no_command(&self) {
        assert_eq!(self.counts.installs.load(Ordering::SeqCst), 0);
        assert_eq!(self.counts.commands.load(Ordering::SeqCst), 0);
    }

    // These bounds qualify live native cancellation; this helper runs inside a durable step.
    #[allow(clippy::disallowed_methods)]
    pub(super) async fn cancel_waiter(
        &self,
        journal: &Arc<dyn InlineCompletionJournal>,
        gh: &HarnessExecuteFn,
        context: &SharedContext,
        input: serde_json::Value,
    ) {
        let closes_before = self.counts.closes.load(Ordering::SeqCst);
        self.hold.store(true, Ordering::SeqCst);
        let entered = self.entered.notified();
        let lease = journal
            .begin(InlineCompletionCall {
                tool_name: "gh".into(),
                tool_call_id: "cancelled-waiter".into(),
            })
            .await
            .unwrap();
        let abort = CancelToken::new();
        let execute = gh(
            input,
            options("cancelled-waiter", Some(lease), abort.clone()),
        );
        let waiter = tokio::spawn(adam_context::scoped(context.clone(), execute));
        tokio::time::timeout(std::time::Duration::from_secs(5), entered)
            .await
            .unwrap();
        abort.cancel();
        waiter.abort();
        let _ = waiter.await;
        self.hold.store(false, Ordering::SeqCst);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while journal.check_admission().await.is_err() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("retained exact close must acknowledge after waiter drops");
        assert_eq!(self.counts.closes.load(Ordering::SeqCst), closes_before + 1);
    }
    async fn api(
        &self,
        journal: &Arc<dyn InlineCompletionJournal>,
        gh: &HarnessExecuteFn,
        sign_in: &HarnessExecuteFn,
    ) {
        self.allowed.store(true, Ordering::SeqCst);
        let rejected = match call(journal, gh, "401").await {
            Err(error) => error,
            Ok(ToolOutcome::Value(value)) => panic!("synthetic credential command result: {value}"),
            Ok(_) => panic!("unexpected stream"),
        };
        assert!(!matches!(rejected, ToolError::Authorization(_)));
        assert!(
            rejected
                .to_string()
                .contains("some effects may already have happened"),
            "{rejected}"
        );
        assert!(!rejected.to_string().contains(TOKEN));
        assert_eq!(self.counts.installs.load(Ordering::SeqCst), 1);
        assert_eq!(self.counts.commands.load(Ordering::SeqCst), 1);
        journal.check_admission().await.unwrap();
        assert!(
            matches!(sign_in(json!({}),options("auth-only",None,CancelToken::new())).await,Ok(ToolOutcome::Value(value)) if value==json!({"signedIn":true}))
        );
        assert_eq!(self.tokens.load(Ordering::SeqCst), 2);
        assert_eq!(self.evictions.load(Ordering::SeqCst), 1);
        assert_eq!(
            self.counts.gets.load(Ordering::SeqCst),
            4,
            "sign-in never reacquires sandbox or repeats command"
        );
        assert_eq!(self.counts.closes.load(Ordering::SeqCst), 5);
    }
}
fn input() -> serde_json::Value {
    json!({"command":"gh api user","description":"Inspect the synthetic GitHub credential","repository":"owner/repo"})
}
pub(super) fn options(
    id: &str,
    completion_lease: Option<Arc<dyn adam_definitions::tool::ToolCompletionLease>>,
    abort: CancelToken,
) -> ToolExecuteOptions {
    ToolExecuteOptions {
        tool_call_id: id.into(),
        abort,
        completion_lease,
        messages: vec![],
    }
}
async fn call(
    journal: &Arc<dyn InlineCompletionJournal>,
    gh: &HarnessExecuteFn,
    id: &str,
) -> Result<ToolOutcome, ToolError> {
    let lease = journal
        .begin(InlineCompletionCall {
            tool_name: "gh".into(),
            tool_call_id: id.into(),
        })
        .await
        .unwrap();
    gh(input(), options(id, Some(lease), CancelToken::new())).await
}

pub(super) async fn prepare_tools(context: &SharedContext, bundle: &CompiledBundle) {
    let step = StepStartedData {
        model_id: "openai/gpt-5.4".into(),
        sequence: 0,
        step_index: 0,
        turn_id: "native-turn".into(),
    };
    {
        let mut container = context.lock();
        adam_context::record_dynamic_commit(
            &mut container,
            &StreamEventBody::TurnStarted(TurnStartedData {
                sequence: 0,
                turn_id: step.turn_id.clone(),
                trace: None,
            })
            .stamp(None),
            0,
        );
        adam_context::record_dynamic_commit(
            &mut container,
            &StreamEventBody::StepStarted(step.clone()).stamp(None),
            1,
        );
    }
    adam_runtime::lifecycles::resolve_context::prepare_dynamic_revision(
        context,
        "native-git-current",
        None,
    );
    evaluate_dynamic_tools(EvaluateDynamicToolsInput {
        ctx: context,
        resolvers: &bundle.resolved_agent().dynamic_tool_resolvers,
        step: &step,
        messages: &[],
        channel_kind: None,
    })
    .await
    .unwrap();
}
