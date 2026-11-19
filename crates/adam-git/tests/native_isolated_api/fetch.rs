//! Fixed-target mounted fetch refusal. Positive transport and import have separate native fixtures.
use super::*;
use adam_context::{ContextReaderExt, SharedContext};
use adam_definitions::{approval::Approval, sandbox::SandboxRunOptions};
use adam_harness::{
    ToolLoopHarness,
    pending_input_batches::get_pending_input_batches,
    types::{CompactionConfig, HarnessSession, SessionAgent, StepInput, ToolLoopHarnessConfig},
};
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
use adam_protocol::{AttributedInputResponse, InputResponse, RunMode, UserContent};
use adam_runtime::runtime_context_keys::CompiledBundle;

fn input() -> serde_json::Value {
    json!({
        "command":"git fetch https://github.com/acme/widgets.git refs/heads/main",
        "description":"Fetch the explicitly requested branch without changing local files",
        "repository":"acme/widgets"
    })
}

const SELECTED_DIRECTORY: &str = "repos/selected";

fn nested_input() -> serde_json::Value {
    let mut value = input();
    value["workingDirectory"] = json!(SELECTED_DIRECTORY);
    value
}

async fn source_script(source: &dyn adam_definitions::sandbox::SandboxSession, script: &str) {
    let result = source
        .run(SandboxRunOptions {
            cmd: "/usr/bin/python3".into(),
            args: vec!["-I".into(), "-c".into(), script.into()],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(result.exit_code, 0, "{}", result.stderr);
}

async fn seed_nested_checkouts(source: &dyn adam_definitions::sandbox::SandboxSession) {
    // Copy the already seeded ordinary repository without invoking its mutable Git config.
    source_script(
        source,
        r#"import os,shutil
root='/workspace'
for name in ['selected','sibling']:
    target=root+'/repos/'+name
    os.makedirs(target)
    shutil.copytree(root+'/.git',target+'/.git')
    shutil.copyfile(root+'/README',target+'/README')
    with open(target+'/untracked-sentinel','w') as stream:
        stream.write(name+' remains untouched')
os.makedirs(root+'/repos/selected/src')
os.makedirs(root+'/repos/not-a-checkout')
assert not os.path.lexists(root+'/source-helper-ran')
"#,
    )
    .await;
}

// Inspect bytes without asking mutable source Git configuration to execute anything.
async fn snapshot(source: &dyn adam_definitions::sandbox::SandboxSession) -> String {
    let result = source
        .run(SandboxRunOptions {
            cmd: "/usr/bin/python3".into(),
            args: vec![
                "-I".into(),
                "-c".into(),
                r#"import hashlib,json,os,stat
root='/workspace'
assert not os.path.lexists(root+'/source-helper-ran')
assert os.path.isdir(root+'/.git')
rows=[]
for directory,children,files in os.walk(root,followlinks=False):
    children.sort()
    for name in children:
        info=os.lstat(os.path.join(directory,name))
        assert stat.S_ISDIR(info.st_mode)
    for name in sorted(files):
        path=os.path.join(directory,name)
        info=os.lstat(path)
        assert stat.S_ISREG(info.st_mode)
        with open(path,'rb') as stream:
            body=stream.read()
        rows.append([os.path.relpath(path,root),stat.S_IMODE(info.st_mode),hashlib.sha256(body).hexdigest()])
assert any(row[0]=='.git/HEAD' for row in rows)
assert any(row[0]=='.git/index' for row in rows)
assert any(row[0]=='.git/config' for row in rows)
assert any(row[0]=='README' for row in rows)
print(json.dumps(sorted(rows)))
"#
                .into(),
            ],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(result.exit_code, 0, "{}", result.stderr);
    result.stdout
}

impl journey::Journey {
    async fn refuse_working_directories(
        &self,
        gh: &adam_harness::execute_tool::HarnessExecuteFn,
        journal: &Arc<dyn adam_harness::inline_completion::InlineCompletionJournal>,
        source: &dyn adam_definitions::sandbox::SandboxSession,
    ) {
        source_script(
            source,
            "import os; os.symlink('/workspace/repos','/workspace/repo-link')",
        )
        .await;
        let cases = [
            ("gh api user", SELECTED_DIRECTORY, false),
            (
                "gh pr list --repo acme/widgets --json number",
                SELECTED_DIRECTORY,
                false,
            ),
            (
                "git ls-remote https://github.com/acme/widgets.git refs/heads/main",
                SELECTED_DIRECTORY,
                false,
            ),
            (
                "gh-signed-commit --repo acme/widgets --branch main -m fixture",
                SELECTED_DIRECTORY,
                false,
            ),
            (
                "git fetch https://github.com/acme/widgets.git refs/heads/main",
                "../escape",
                false,
            ),
            (
                "git fetch https://github.com/acme/widgets.git refs/heads/main",
                "/workspace-sibling/repo",
                false,
            ),
            (
                "git fetch https://github.com/acme/widgets.git refs/heads/main",
                "repos/missing",
                true,
            ),
            (
                "git fetch https://github.com/acme/widgets.git refs/heads/main",
                "repos/not-a-checkout",
                true,
            ),
            (
                "git fetch https://github.com/acme/widgets.git refs/heads/main",
                "repos/selected/src",
                true,
            ),
            (
                "git fetch https://github.com/acme/widgets.git refs/heads/main",
                "repo-link/selected",
                true,
            ),
        ];
        for (index, (command, directory, opens_snapshot)) in cases.into_iter().enumerate() {
            let id = format!("fetch-directory-refusal-{index}");
            let opens = self.counts.opens.load(Ordering::SeqCst);
            let closes = self.counts.closes.load(Ordering::SeqCst);
            let tokens = self.tokens.load(Ordering::SeqCst);
            let authorizations = self.requests.lock().len();
            let lease = journal
                .begin(InlineCompletionCall {
                    tool_name: "gh".into(),
                    tool_call_id: id.clone(),
                })
                .await
                .unwrap();
            let error = gh(json!({"command":command,"description":"Refuse unsupported or unsafe source selection","repository":"acme/widgets","workingDirectory":directory}),
                journey::options(&id, Some(lease.clone()), CancelToken::new())).await.err().expect("invalid source selection must refuse");
            assert!(!error.to_string().contains(TOKEN));
            assert_eq!(self.tokens.load(Ordering::SeqCst), tokens);
            assert_eq!(self.requests.lock().len(), authorizations);
            assert_eq!(self.counts.installs.load(Ordering::SeqCst), 0);
            assert_eq!(self.counts.commands.load(Ordering::SeqCst), 0);
            assert_eq!(
                self.counts.opens.load(Ordering::SeqCst),
                opens + usize::from(opens_snapshot)
            );
            assert_eq!(
                self.counts.closes.load(Ordering::SeqCst),
                closes + usize::from(opens_snapshot)
            );
            if !opens_snapshot {
                // Mirror the Harness ordinary-error ACK only after proving no operation opened.
                // Snapshot failures must acknowledge through their actual positive native close.
                lease.acknowledge().await.unwrap();
            }
            journal.check_admission().await.unwrap();
        }
        source_script(source, "import os; os.unlink('/workspace/repo-link'); assert not os.path.lexists('/workspace/source-helper-ran')").await;
    }

    pub async fn run_fetch(&self, context: SharedContext, bundle: CompiledBundle) {
        let access = context.lock().get(&SANDBOX_KEY).unwrap().clone();
        let source = access.get().await.unwrap().unwrap();
        seed_nested_checkouts(source.as_ref()).await;
        let before = snapshot(source.as_ref()).await;
        let baseline_gets = self.counts.gets.load(Ordering::SeqCst);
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

        let mut mismatch = input();
        mismatch["repository"] = json!("acme/other");
        let error = gh(
            mismatch,
            journey::options("fetch-wrong-repo", None, CancelToken::new()),
        )
        .await
        .err()
        .expect("declared target mismatch must refuse before effects");
        assert!(error.to_string().contains("must match"), "{error}");
        assert_eq!(self.tokens.load(Ordering::SeqCst), 0);
        assert_eq!(self.counts.gets.load(Ordering::SeqCst), baseline_gets);
        assert!(self.requests.lock().is_empty());
        self.refuse_working_directories(&gh, &journal, source.as_ref())
            .await;
        assert_eq!(snapshot(source.as_ref()).await, before);

        // A clean pre-dispatch sign-in refusal may retry the exact same call after auth.
        self.require_sign_in.store(true, Ordering::SeqCst);
        let lease = journal
            .begin(InlineCompletionCall {
                tool_name: "gh".into(),
                tool_call_id: "fetch-fixed-401".into(),
            })
            .await
            .unwrap();
        let required = gh(
            input(),
            journey::options("fetch-fixed-401", Some(lease), CancelToken::new()),
        )
        .await
        .err()
        .expect("typed pre-dispatch sign-in requirement");
        assert!(matches!(
            required,
            ToolError::Authorization(adam_definitions::connection::ConnectionAuthError::Required(
                _
            ))
        ));
        assert_eq!(self.counts.commands.load(Ordering::SeqCst), 0);
        assert!(self.requests.lock().is_empty());
        journal.check_admission().await.unwrap();
        self.require_sign_in.store(false, Ordering::SeqCst);

        // The literal repository does not narrow this broad user credential's real scope.
        self.repository_allowlist.store(true, Ordering::SeqCst);
        let policy_input = json!({
            "command":"git fetch https://github.com/acme/allowed.git refs/heads/main",
            "description":"A declaration cannot scope a user credential",
            "repository":"acme/allowed"
        });
        let lease = journal
            .begin(InlineCompletionCall {
                tool_name: "gh".into(),
                tool_call_id: "fetch-denied".into(),
            })
            .await
            .unwrap();
        let error = gh(
            policy_input.clone(),
            journey::options("fetch-denied", Some(lease), CancelToken::new()),
        )
        .await
        .err()
        .expect("user repository allowlist must refuse");
        assert!(error.to_string().contains("not authorized"), "{error}");
        assert_eq!(self.counts.installs.load(Ordering::SeqCst), 0);
        assert_eq!(self.counts.commands.load(Ordering::SeqCst), 0);
        journal.check_admission().await.unwrap();
        self.cancel_waiter(&journal, &gh, &context, input()).await;
        assert_eq!(self.counts.commands.load(Ordering::SeqCst), 0);

        self.repository_allowlist.store(false, Ordering::SeqCst);
        self.allowed.store(true, Ordering::SeqCst);
        // The earlier typed sign-in flow can evict too; this server rejection owns one eviction.
        let evictions_before_rejection = self.evictions.load(Ordering::SeqCst);
        let lease = journal
            .begin(InlineCompletionCall {
                tool_name: "gh".into(),
                tool_call_id: "fetch-fixed-401".into(),
            })
            .await
            .unwrap();
        let error = gh(
            input(),
            journey::options("fetch-fixed-401", Some(lease), CancelToken::new()),
        )
        .await
        .err()
        .expect("synthetic credentials must refuse at fixed GitHub");
        assert!(error.to_string().contains("some effects"), "{error}");
        assert!(!error.to_string().contains(TOKEN));
        assert!(!error.to_string().contains("adam-github-"));
        assert!(!error.to_string().contains("Basic "));
        assert_eq!(self.counts.installs.load(Ordering::SeqCst), 1);
        assert_eq!(self.counts.commands.load(Ordering::SeqCst), 1);
        assert_eq!(
            self.evictions.load(Ordering::SeqCst),
            evictions_before_rejection + 1
        );
        journal.check_admission().await.unwrap();
        assert_eq!(
            snapshot(source.as_ref()).await,
            before,
            "fixed401 imports no objects/FETCH_HEAD or source changes"
        );
        let commands = self.counts.commands.load(Ordering::SeqCst);
        assert!(matches!(
            sign_in(
                json!({}),
                journey::options("fetch-sign-in", None, CancelToken::new())
            )
            .await,
            Ok(ToolOutcome::Value(_))
        ));
        assert_eq!(
            self.counts.commands.load(Ordering::SeqCst),
            commands,
            "auth-only sign-in never replays the fetch"
        );

        // Even a denied command cannot release admission while exact resource close is unknown.
        self.allowed.store(false, Ordering::SeqCst);
        self.counts.fail_close.store(true, Ordering::SeqCst);
        let lease = journal
            .begin(InlineCompletionCall {
                tool_name: "gh".into(),
                tool_call_id: "fetch-unknown-close".into(),
            })
            .await
            .unwrap();
        let error = gh(
            input(),
            journey::options("fetch-unknown-close", Some(lease), CancelToken::new()),
        )
        .await
        .err()
        .expect("unknown native close must remain pending");
        assert!(
            error.to_string().contains("cleanup could not be confirmed"),
            "{error}"
        );
        assert!(
            journal
                .check_admission()
                .await
                .unwrap_err()
                .is_boundary_hook()
        );
        dispatch_stream_event_hooks(DispatchStreamEventHooksInput {
            ctx: &context,
            registry: bundle.hook_registry(),
            event: &StreamEvent {
                body: StreamEventBody::TurnStarted(TurnStartedData {
                    sequence: 1,
                    turn_id: "fetch-cleanup-recovery".into(),
                    trace: None,
                }),
                meta: None,
            },
        })
        .await
        .unwrap();
        journal.check_admission().await.unwrap();
        assert_eq!(self.counts.commands.load(Ordering::SeqCst), commands);
        assert_eq!(
            snapshot(source.as_ref()).await,
            before,
            "all refusal/cancel/cleanup paths preserve exact source bytes"
        );
        {
            let ordinary_input = input();
            let requests = self.requests.lock();
            assert_eq!(requests.len(), 4);
            for (index, (request, _, _)) in requests.iter().enumerate() {
                assert_eq!(request.auth.as_ref().unwrap().principal_id, "native-caller");
                assert_eq!(request.scope, GitHubCredentialScope::User);
                assert_eq!(request.repository(), None);
                assert_eq!(request.token, TOKEN);
                assert_eq!(
                    request.argv,
                    adam_git::parse_command(
                        if index == 0 {
                            &policy_input
                        } else {
                            &ordinary_input
                        }["command"]
                            .as_str()
                            .unwrap()
                    )
                    .unwrap()
                );
            }
            for (_, installs, commands) in requests.iter().take(3) {
                assert_eq!(
                    (*installs, *commands),
                    (0, 0),
                    "authorization precedes credential install/actual fetch"
                );
            }
        }
        assert!(
            !serde_json::to_string(&access.capture_state().await.unwrap())
                .unwrap()
                .contains(TOKEN)
        );
    }

    pub async fn run_fetch_approval(&self, context: SharedContext, bundle: CompiledBundle) {
        let access = context.lock().get(&SANDBOX_KEY).unwrap().clone();
        let source = access.get().await.unwrap().unwrap();
        seed_nested_checkouts(source.as_ref()).await;
        let before = snapshot(source.as_ref()).await;
        let baseline_gets = self.counts.gets.load(Ordering::SeqCst);
        journey::prepare_tools(&context, &bundle).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let model = Arc::new(MockModel::respond(move |_| {
            if observed.fetch_add(1, Ordering::SeqCst) == 0 {
                MockModelResponse {
                    text: None,
                    tool_calls: vec![MockModelToolCall {
                        name: "gh".into(),
                        input: Some(nested_input()),
                        id: Some("fetch-parked".into()),
                    }],
                    usage: None,
                }
            } else {
                MockModelResponse::from("Finished")
            }
        }));
        let mut config = ToolLoopHarnessConfig::new(
            RunMode::Conversation,
            Default::default(),
            Arc::new(move |_, _| {
                let model = model.clone();
                Box::pin(async move { Ok(model as adam_model::SharedModel) })
            }),
        );
        config.agent_approval = Some(Approval::always().request_policy().clone());
        let harness = ToolLoopHarness::new(config);
        let session_id = context.lock().get(&SESSION_ID_KEY).unwrap().clone();
        let session = HarnessSession {
            session_id: session_id.clone(),
            continuation_token: "native-fetch-approval".into(),
            compaction: CompactionConfig {
                recent_window_size: 10,
                threshold: 100_000,
                ..Default::default()
            },
            agent: SessionAgent {
                model_reference: Some(adam_context::keys::RuntimeModelReference {
                    model: adam_compiler::manifest::CompiledRuntimeModelReference {
                        id: "mock/test".into(),
                        routing: adam_definitions::agent::ModelRouting::External {
                            provider: "mock".into(),
                        },
                        context_window_tokens: None,
                        max_output_tokens: None,
                        provider_options: None,
                        prompt_cache_ttl: None,
                        source: None,
                    },
                    reasoning: None,
                }),
                ..Default::default()
            },
            ..Default::default()
        };
        context.lock().set(
            &adam_context::keys::STATIC_MODEL_REFERENCE_KEY,
            session.agent.model_reference.clone(),
        );
        let parked = harness
            .run_step(
                session,
                Some(StepInput {
                    message: Some(UserContent::text(
                        "Fetch the explicitly requested repository branch",
                    )),
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        assert!(parked.next.is_park());
        let batches = get_pending_input_batches(parked.session.state.as_ref());
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].requester, auth().current);
        assert_eq!(
            batches[0].requests[0].action.input["workingDirectory"],
            json!(SELECTED_DIRECTORY)
        );
        let request_id = batches[0].requests[0].request_id.clone();
        assert_eq!(self.tokens.load(Ordering::SeqCst), 0);
        assert_eq!(self.counts.gets.load(Ordering::SeqCst), baseline_gets);
        assert!(self.requests.lock().is_empty());
        let cold: HarnessSession =
            serde_json::from_slice(&serde_json::to_vec(&parked.session).unwrap()).unwrap();
        assert_eq!(
            get_pending_input_batches(cold.state.as_ref())[0].requests[0]
                .action
                .input["workingDirectory"],
            json!(SELECTED_DIRECTORY)
        );
        let mut ambient = auth();
        ambient.current.as_mut().unwrap().principal_id = "ambient-fetch-responder".into();
        context.lock().set(&AUTH_KEY, ambient.current.clone());
        context.lock().set_virtual_context(
            &SESSION_KEY,
            Session {
                session_id,
                auth: ambient,
                turn: SessionTurn {
                    id: "native-turn".into(),
                    sequence: 0,
                },
                parent: None,
            },
        );
        self.allowed.store(true, Ordering::SeqCst);
        let mut result = harness
            .run_step(
                cold,
                Some(StepInput {
                    attributed_input_responses: Some(vec![AttributedInputResponse {
                        source_delivery_id: None,
                        auth: auth().current,
                        response: InputResponse {
                            request_id,
                            option_id: Some("approve".into()),
                            text: None,
                        },
                    }]),
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        for _ in 0..8 {
            if !result.next.is_continue() {
                break;
            }
            result = harness.run_step(result.session, None).await.unwrap();
        }
        assert!(result.next.is_park(), "{:?}", result.next);
        current_journal().unwrap().check_admission().await.unwrap();
        let completed =
            serde_json::from_slice(&serde_json::to_vec(&result.session).unwrap()).unwrap();
        let reopened = harness.run_step(completed, None).await.unwrap();
        assert!(reopened.next.is_park());
        assert_eq!(
            self.counts.commands.load(Ordering::SeqCst),
            1,
            "cold completed work never reruns"
        );
        current_journal().unwrap().check_admission().await.unwrap();
        {
            let requests = self.requests.lock();
            assert_eq!(requests.len(), 1);
            assert_eq!(
                requests[0].0.auth.as_ref().unwrap().principal_id,
                "native-caller"
            );
            assert_eq!(requests[0].0.scope, GitHubCredentialScope::User);
            assert_eq!(requests[0].0.repository(), None);
            assert_eq!(requests[0].0.token, TOKEN);
            assert_eq!((requests[0].1, requests[0].2), (0, 0));
        }
        assert_eq!(*self.token_principals.lock(), vec!["native-caller"]);
        assert_eq!(self.counts.installs.load(Ordering::SeqCst), 1);
        assert_eq!(self.counts.closes.load(Ordering::SeqCst), 1);
        let history = serde_json::to_string(&reopened.session.history).unwrap();
        assert!(!history.contains(TOKEN));
        assert!(!history.contains("adam-github-"));
        assert!(!history.contains("Basic "));
        assert!(history.contains("some effects"), "{history}");
        assert_eq!(
            snapshot(source.as_ref()).await,
            before,
            "nested approval/fixed401 preserves root, selected and sibling refs/index/files/FETCH_HEAD"
        );
    }
}
