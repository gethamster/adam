//! Actual harness approval parking and delivery retain the requesting caller for mounted execution.
use super::*;
use adam_context::{ContextReaderExt, SharedContext};
use adam_definitions::approval::Approval;
use adam_harness::{
    ToolLoopHarness,
    pending_input_batches::get_pending_input_batches,
    types::{CompactionConfig, HarnessSession, SessionAgent, StepInput, ToolLoopHarnessConfig},
};
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
use adam_protocol::{AttributedInputResponse, InputResponse, RunMode, UserContent};
use adam_runtime::runtime_context_keys::CompiledBundle;

impl journey::Journey {
    pub async fn run_pr_approval(&self, context: SharedContext, bundle: CompiledBundle) {
        let signed = self.signed_commit.load(Ordering::SeqCst);
        let pull = self.pull.load(Ordering::SeqCst);
        let source_before = if signed || pull {
            let access = context.lock().get(&SANDBOX_KEY).unwrap().clone();
            let source = access.get().await.unwrap().unwrap();
            super::fetch::seed_nested_checkouts(source.as_ref()).await;
            let before = super::fetch::snapshot(source.as_ref()).await;
            Some((source, before))
        } else {
            None
        };
        let baseline_gets = self.counts.gets.load(Ordering::SeqCst);
        journey::prepare_tools(&context, &bundle).await;
        let input = if pull {
            super::pull::input()
        } else if signed {
            json!({"command":"gh-signed-commit --repo acme/widgets --branch main -m 'Publish staged fixture'", "description":"Publish the approved selected checkout", "repository":"acme/widgets", "workingDirectory":"repos/selected"})
        } else if self.remote_refs.load(Ordering::SeqCst) {
            super::remote_refs::input()
        } else {
            json!({"command":"gh pr create --repo acme/widgets --head source-proof --base main --title 'Approval fixture' --body 'Synthetic token must refuse'", "description":"Open the requested PR"})
        };
        let captured_input = input.as_object().unwrap().clone();
        let count = Arc::new(AtomicUsize::new(0));
        let calls = count.clone();
        let model = Arc::new(MockModel::respond(move |_| {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                MockModelResponse {
                    text: None,
                    tool_calls: vec![MockModelToolCall {
                        name: "gh".into(),
                        input: Some(input.clone()),
                        id: Some("pr-parked".into()),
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
            continuation_token: "native-approval".into(),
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
                    message: Some(UserContent::text("Open this PR")),
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        assert!(parked.next.is_park());
        let batches = get_pending_input_batches(parked.session.state.as_ref());
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].requester, auth().current);
        assert_eq!(batches[0].requests[0].action.input, captured_input);
        let request_id = batches[0].requests[0].request_id.clone();
        assert_eq!(self.tokens.load(Ordering::SeqCst), 0);
        assert_eq!(self.counts.gets.load(Ordering::SeqCst), baseline_gets);
        assert!(self.requests.lock().is_empty());
        let cold: HarnessSession =
            serde_json::from_slice(&serde_json::to_vec(&parked.session).unwrap()).unwrap();
        assert_eq!(
            get_pending_input_batches(cold.state.as_ref())[0].requests[0]
                .action
                .input,
            captured_input
        );
        let mut ambient = auth();
        ambient.current.as_mut().unwrap().principal_id = "ambient-responder".into();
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
        if self.remote_refs.load(Ordering::SeqCst) || signed || pull {
            let commands = self.counts.commands.load(Ordering::SeqCst);
            let tokens = self.tokens.load(Ordering::SeqCst);
            let authorizations = self.requests.lock().len();
            let installs = self.counts.installs.load(Ordering::SeqCst);
            let completed =
                serde_json::from_slice(&serde_json::to_vec(&result.session).unwrap()).unwrap();
            let resumed = harness.run_step(completed, None).await.unwrap();
            assert!(resumed.next.is_park());
            assert_eq!(self.counts.commands.load(Ordering::SeqCst), commands);
            assert_eq!(self.tokens.load(Ordering::SeqCst), tokens);
            assert_eq!(self.requests.lock().len(), authorizations);
            assert_eq!(self.counts.installs.load(Ordering::SeqCst), installs);
            current_journal().unwrap().check_admission().await.unwrap();
        }
        if let Some((source, before)) = source_before {
            assert_eq!(super::fetch::snapshot(source.as_ref()).await, before);
        }
        let requests = self.requests.lock();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].0.auth.as_ref().unwrap().principal_id,
            "native-caller"
        );
        assert_eq!(requests[0].0.token, TOKEN);
        assert_eq!(requests[0].0.scope, GitHubCredentialScope::User);
        assert_eq!(*self.token_principals.lock(), vec!["native-caller"]);
        if signed {
            assert_eq!(self.counts.commands.load(Ordering::SeqCst), 0);
            assert_eq!(self.tokens.load(Ordering::SeqCst), 1);
            assert_eq!(self.counts.installs.load(Ordering::SeqCst), 1);
        } else {
            assert_eq!(self.counts.commands.load(Ordering::SeqCst), 1);
        }
        assert_eq!(self.counts.closes.load(Ordering::SeqCst), 1);
        let history = serde_json::to_string(&result.session.history).unwrap();
        assert!(!history.contains(TOKEN));
        assert!(
            history.contains(if signed { "401" } else { "some effects" }),
            "{history}"
        );
    }
}
