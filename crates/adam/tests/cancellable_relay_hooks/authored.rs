use super::*;
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_definitions::Export;
use adam_definitions::hook::{HookDefinition, HookEventKey, HookHandler};
use adam_definitions::tool::{ToolDefinition, ToolOutcome};
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
use adam_test_runtime::{TestApp, workflow_tool};

pub(super) fn actor(name: &str) -> adam_protocol::SessionAuthContext {
    serde_json::from_value(json!({"attributes":{"acceptedSource":name},
        "authenticator":"fixture","principalId":if name == "stranger" {"mallory"} else {"alice"},
        "principalType":"user"}))
    .unwrap()
}

fn hook(path: &str, handler: HookHandler) -> ProgrammaticAgentModule {
    let definition = Arc::new(HookDefinition {
        events: BTreeMap::from([(HookEventKey::Wildcard, handler)]),
    });
    ProgrammaticAgentModule::default_export(path, move || Ok(Export::Hook(definition.clone())))
}

fn question(observed: Arc<Observations>, name: &str) -> ToolDefinition {
    workflow_tool(
        name,
        "Ask the real workflow question.",
        json!({"type":"object"}),
        false,
        Arc::new(move |_, ctx| {
            let observed = observed.clone();
            Box::pin(async move {
                let answer = ctx
                    .ask(
                        serde_json::from_value(json!({"prompt":"Continue native work?",
                    "options":[{"id":"yes","label":"Yes"}],"allowFreeform":false}))
                        .unwrap(),
                    )
                    .await?;
                // Count the real continuation after ctx.ask, never a substituted answer handler.
                observed.resumed.fetch_add(1, Ordering::SeqCst);
                Ok(ToolOutcome::Value(serde_json::to_value(answer).unwrap()))
            })
        }),
    )
}

/// Waits for the test to open one of its gates inside a durable step of the workflow body.
async fn durable_gate(
    ctx: &Arc<dyn adam_definitions::tool::WorkflowToolContext>,
    name: &str,
    observed: &Arc<Observations>,
    gate: fn(&Observations) -> &tokio::sync::Semaphore,
) {
    let observed = observed.clone();
    ctx.step(
        name,
        json!({}),
        Arc::new(move |_| {
            let observed = observed.clone();
            Box::pin(async move {
                gate(&observed).acquire().await.unwrap().forget();
                Ok(json!(null))
            })
        }),
    )
    .await
    .expect("durable fixture gate");
}

fn report(observed: Arc<Observations>, background: bool) -> ToolDefinition {
    workflow_tool(
        if background { "background" } else { "report" },
        "Report native progress.",
        json!({"type":"object"}),
        background,
        Arc::new(move |_, ctx| {
            let observed = observed.clone();
            Box::pin(async move {
                let steps = ctx.clone();
                let question: Option<
                    adam_definitions::BoxFuture<
                        'static,
                        Result<adam_protocol::ToolInputResponse, adam_definitions::tool::ToolError>,
                    >,
                > = if background {
                    None
                } else {
                    Some(Box::pin(async move {
                        ctx.ask(
                            serde_json::from_value(
                                json!({"prompt":"Hold report owner?", "allowFreeform":false,
                            "options":[{"id":"yes","label":"Yes"}]}),
                            )
                            .unwrap(),
                        )
                        .await
                    }))
                };
                let updates = futures::stream::unfold(
                    (0, observed, question),
                    move |(index, observed, mut question)| {
                        let steps = steps.clone();
                        async move {
                            match index {
                                0 => {
                                    let gate = if background {
                                        &observed.background_release
                                    } else {
                                        &observed.report_release
                                    };
                                    if let Some(pending) = question.as_mut() {
                                        tokio::select! {
                                            answer = pending => {
                                                assert!(answer.is_ok(), "unexpected report question failure");
                                                observed.resumed.fetch_add(1, Ordering::SeqCst);
                                                panic!("report-owner question resumed before cancellation");
                                            }
                                            permit = gate.acquire() => { permit.unwrap().forget(); }
                                        }
                                    } else {
                                        // A background body waits for outside work inside a durable
                                        // step, so the engine never parks the run while it waits.
                                        durable_gate(
                                            &steps,
                                            "backgroundProgressGate",
                                            &observed,
                                            |observed| &observed.background_release,
                                        )
                                        .await;
                                    }
                                    Some((
                                        Ok(json!(if background {
                                            "background-progress"
                                        } else {
                                            "owner-progress"
                                        })),
                                        (1, observed, question),
                                    ))
                                }
                                1 => {
                                    let finish = if background {
                                        &observed.background_finish
                                    } else {
                                        &observed.report_finish
                                    };
                                    if background {
                                        durable_gate(
                                            &steps,
                                            "backgroundFinishGate",
                                            &observed,
                                            |observed| &observed.background_finish,
                                        )
                                        .await;
                                    } else {
                                        finish.acquire().await.unwrap().forget();
                                    }
                                    observed.report_final.fetch_add(1, Ordering::SeqCst);
                                    Some((
                                        Ok(json!(if background {
                                            "background-final"
                                        } else {
                                            "FINAL-MUST-NOT-REACH-CANCELLED-OWNER"
                                        })),
                                        (2, observed, question),
                                    ))
                                }
                                _ => None,
                            }
                        }
                    },
                );
                Ok(ToolOutcome::Stream(Box::pin(updates)))
            })
        }),
    )
}

fn old_approval(observed: Arc<Observations>) -> ToolDefinition {
    let mut tool = ToolDefinition::new(
        "Keep an ordinary standing approval.",
        json!({"type":"object"}).as_object().unwrap().clone(),
        Arc::new(move |_, _| {
            let observed = observed.clone();
            Box::pin(async move {
                observed.old_effects.fetch_add(1, Ordering::SeqCst);
                Ok(ToolOutcome::Value(json!("old action executed")))
            })
        }),
    );
    tool.approval = Some(adam_definitions::approval::Approval::always());
    tool
}

fn delegated_question(target: &str) -> ToolDefinition {
    let target = target.to_string();
    workflow_tool(
        &format!("delegate_{target}"),
        "Await the actual child inside a blocking workflow.",
        json!({"type":"object"}),
        false,
        Arc::new(move |_, ctx| {
            let target = target.clone();
            Box::pin(async move {
                let output = ctx
                    .agent(
                        &target,
                        adam_definitions::tool::AgentInput {
                            agent_id: None,
                            message: adam_protocol::UserContent::text("open-worker"),
                            output_schema: None,
                        },
                    )
                    .await?;
                Ok(ToolOutcome::Value(output))
            })
        }),
    )
}

pub(super) fn app(origin: &str, observed: Arc<Observations>) -> TestApp {
    let models = observed.clone();
    let model = MockModel::respond(move |request| {
        let scope = adam_context::current_context();
        let session = scope
            .as_ref()
            .and_then(|ctx| ctx.lock().get_cloned(&adam_context::keys::SESSION_ID_KEY));
        let turn = scope
            .as_ref()
            .and_then(|ctx| ctx.lock().get_cloned(&adam_context::keys::SESSION_KEY))
            .map(|session| session.turn.id);
        models.models.lock().unwrap().push(json!({
                "session":session,"turn":turn,"last":request.last_user_message,"results":request.tool_results.iter()
                    .map(|r|json!({"id":r.id,"name":r.name,"output":r.output,"isError":r.is_error})).collect::<Vec<_>>()
            }));
        let last = request.last_user_message.as_deref().unwrap_or("");
        if last.contains("LATER-HUMAN") {
            return MockModelResponse::from("LATER-NATIVE-REPLY");
        }
        if request
            .tool_results
            .iter()
            .any(|result| result.id == "local-call" && result.name == "local")
        {
            // Drain this exact accepted result even when followed by its native status text.
            return MockModelResponse::from("LOCAL-TASK-RESULT-ACKNOWLEDGED");
        }
        if request
            .tool_results
            .iter()
            .any(|result| result.id == "background-call" && result.name == "background")
            && !last.starts_with("open-direct-after-background")
        {
            // Acknowledge this actual background result before its native task-state text.
            return MockModelResponse::from("BACKGROUND-TASK-RESULT-ACKNOWLEDGED");
        }
        if request
            .tool_results
            .iter()
            .any(|result| result.name == "ask_question")
        {
            return MockModelResponse::from("PROVIDED-ANSWER-ACCEPTED-ONCE");
        }
        if last.starts_with("open-provided")
            || last.starts_with("open-partial")
            || last.starts_with("FRESH-WHILE-APPROVAL")
        {
            let ids: &[&str] = if last.starts_with("open-partial") {
                &["provided-a", "provided-b"]
            } else {
                &["provided-call"]
            };
            if ids
                .iter()
                .all(|id| request.tool_results.iter().any(|result| result.id == *id))
            {
                return MockModelResponse::from("PROVIDED-ANSWER-ACCEPTED-ONCE");
            }
            assert!(
                request.tools.iter().any(|tool| tool.name == "ask_question"),
                "actual provided ask_question is installed and input-capable"
            );
            return MockModelResponse {
                tool_calls: ids
                    .iter()
                    .map(|id| MockModelToolCall {
                        name: "ask_question".into(),
                        id: Some((*id).into()),
                        input: Some(json!({
                            "prompt":format!("Choose for {id}?"), "allowFreeform":false,
                            "options":[{"id":"yes","label":"Yes"}]
                        })),
                    })
                    .collect(),
                ..Default::default()
            };
        }
        if last.starts_with("open-old-approval") {
            return MockModelResponse {
                tool_calls: vec![MockModelToolCall {
                    name: "old_approval".into(),
                    id: Some("old-approval-call".into()),
                    input: Some(json!({})),
                }],
                ..Default::default()
            };
        }
        let child = request.tools.iter().any(|t| t.name == "worker")
            && !request.tools.iter().any(|t| t.name == "question");
        let tool = if child {
            "worker"
        } else if last.starts_with("open-local") {
            "delegate_local"
        } else if last.starts_with("open-remote2") {
            "delegate_remote2"
        } else if last.starts_with("open-remote3") {
            "delegate_remote3"
        } else if last.starts_with("open-background") {
            "background"
        } else if last.starts_with("open-report") {
            "report"
        } else {
            "question"
        };
        let call = format!("{tool}-call");
        if request.tool_results.iter().any(|r| r.id == call) {
            return MockModelResponse::from("NATIVE-TOOL-REPLY");
        }
        MockModelResponse {
            tool_calls: vec![MockModelToolCall {
                name: tool.into(),
                input: Some(if matches!(tool, "local" | "remote2" | "remote3") {
                    json!({"message":"open-worker"})
                } else {
                    json!({})
                }),
                id: Some(call),
            }],
            ..Default::default()
        }
    });
    let cancels = observed.clone();
    let cancel: HookHandler = Arc::new(move |event, ctx| {
        let observed = cancels.clone();
        Box::pin(async move {
            let value = serde_json::to_value(event).unwrap();
            let session = ctx.session.session();
            let answer = value["type"] == "message.received"
                && observed.cancel_answers.lock().unwrap().remove(&session.id);
            let report = value["type"] == "action.partial"
                && observed
                    .cancel_reports
                    .lock()
                    .unwrap()
                    .contains(&session.id);
            if answer || report {
                let cancelled = ctx.cancel();
                observed.hooks.lock().unwrap().push(
                    json!({"subscriber":"cancel","session":session.id,
                    "turn":session.turn.id,"event":value,"accepted":cancelled.is_ok(),
                    "auth":session.auth.current,"initiator":session.auth.initiator}),
                );
                if answer {
                    cancelled?;
                }
            }
            Ok(())
        })
    });
    let later = observed.clone();
    let observer: HookHandler = Arc::new(move |event, ctx| {
        let observed = later.clone();
        Box::pin(async move {
            observed
                .hooks
                .lock()
                .unwrap()
                .push(json!({"subscriber":"later",
                "session":ctx.session.session().id,"event":serde_json::to_value(event).unwrap()}));
            Ok(())
        })
    });
    let mut app = TestApp::named("cancellable-relay-hooks")
        .with_model(Arc::new(model))
        .with_tool("question", question(observed.clone(), "question"))
        .with_tool("ask_question", adam_tools::tools::ask_question())
        .with_tool("old_approval", old_approval(observed.clone()))
        .with_tool("delegate_local", delegated_question("local"))
        .with_tool("delegate_remote2", delegated_question("remote2"))
        .with_tool("delegate_remote3", delegated_question("remote3"))
        .with_tool("report", report(observed.clone(), false))
        .with_tool("background", report(observed.clone(), true))
        .with_module(hook("hooks/a-cancel.rs", cancel))
        .with_module(hook("hooks/z-later.rs", observer));
    let opening = adam_channel::define_channel::define_channel(
        adam_channel::define_channel::ChannelDefinition::<()>::new(vec![
            adam_channel::routes::get("/opening", |_, _| async {
                Ok(adam_channel::http::ChannelResponse::ok_json(&json!({})))
            }),
        ])
        .kind_hint("opening"),
    );
    app = app.with_module(ProgrammaticAgentModule::default_export(
        "channels/opening.rs",
        move || Ok(Export::Channel(opening.clone())),
    ));
    let mut child =
        adam_definitions::agent::AgentDefinition::new(adam_test_runtime::TEST_DEFAULT_MODEL_ID);
    child.description = Some("Actual local relay child".into());
    let child = Arc::new(child);
    app = app.with_module(ProgrammaticAgentModule::default_export(
        "subagents/local/agent.rs",
        move || Ok(Export::Agent(child.clone())),
    ));
    let worker = Arc::new(question(observed, "worker"));
    app = app.with_module(ProgrammaticAgentModule::default_export(
        "subagents/local/tools/worker.rs",
        move || Ok(Export::Tool(worker.clone())),
    ));
    for name in ["remote2", "remote3"] {
        let remote = adam::define_remote_agent(adam::RemoteAgentInput {
            remote_protocol: adam_definitions::subagent::RemoteAgentProtocol::Current,
            description: "Actual Current protocol native fixture".into(),
            forward_principal: Some(true),
            headers: Some(adam::HeadersValue::Static(BTreeMap::from([
                ("authorization".into(), format!("Bearer fixture-{name}")),
                ("x-definition".into(), name.into()),
            ]))),
            url: Some(adam::RemoteAgentUrl::Static(format!("{origin}/{name}"))),
            ..Default::default()
        });
        app = app.with_module(ProgrammaticAgentModule::default_export(
            format!("subagents/{name}.rs"),
            move || Ok(remote.clone().into()),
        ));
    }
    app
}

/// Full project discovery is required for real local and remote subagent slots;
/// compile_from_memory intentionally accepts only root programmatic modules.
pub(super) fn compile(app: &TestApp) -> adam_runtime::runtime_session::BundledCompiledArtifacts {
    use adam_compiler::loader::MapAuthoredModuleLoader;
    use adam_compiler::model_catalog::BuiltInModelCatalog;
    use adam_compiler::module_map::create_programmatic_compiled_module_map;
    use adam_compiler::namespace::ModuleNamespace;
    use adam_compiler::normalize_helpers::CompileEnvironment;
    use adam_compiler::source_graph::ProgrammaticModuleLoadContext;
    use adam_discover::discover_agent::{DiscoverRole, discover_agent_with};
    use adam_discover::testing::{MemoryAgentProjectInput, build_memory_agent_project};

    let grammar = adam_discover::module_grammar::ModuleGrammar::rust();
    let mut namespaces = BTreeMap::new();
    let mut root = app
        .agent
        .clone()
        .unwrap_or_else(|| adam_definitions::agent::AgentDefinition::new(app.model.as_str()));
    root.limits = app.limits.clone();
    root.output_schema = app.output_schema.clone();
    namespaces.insert(
        "agent.rs".to_string(),
        ModuleNamespace::default_export(Export::Agent(Arc::new(root))),
    );
    for (name, definition) in &app.tools {
        namespaces.insert(
            format!("tools/{name}.rs"),
            ModuleNamespace::default_export(Export::Tool(definition.clone())),
        );
    }
    for module in &app.modules {
        let namespace = (module.load_namespace)(&ProgrammaticModuleLoadContext {
            dependencies: Default::default(),
            parameters: Default::default(),
        })
        .unwrap();
        assert!(
            namespaces
                .insert(module.logical_path.clone(), namespace)
                .is_none()
        );
    }
    let project = build_memory_agent_project(
        MemoryAgentProjectInput::default()
            .grammar(grammar.clone())
            .agent_directories(["instructions"])
            .agent_files(namespaces.keys().map(|path| (path.clone(), String::new()))),
    );
    let mut loader = MapAuthoredModuleLoader::new();
    for (path, namespace) in namespaces {
        loader.insert(
            adam_discover::path::join2(&project.agent_root, &path),
            namespace,
        );
    }
    let framework = adam_tools::framework_registry(grammar.primary_extension, &|slot| {
        slot.strip_prefix("channels/").map(|name| {
            Export::Channel(adam_channel::define_channel::define_channel(
                adam_channel::define_channel::ChannelDefinition::<()>::new(vec![
                    adam_channel::routes::get(format!("/framework/{name}"), |_, _| async {
                        Ok(adam_channel::http::ChannelResponse::ok_json(&json!({})))
                    }),
                ]),
            ))
        })
    })
    .unwrap();
    let discovered = discover_agent_with(
        project.cx(),
        &project.agent_root,
        &project.app_root,
        DiscoverRole::Agent,
    )
    .unwrap();
    assert!(
        !discovered
            .diagnostics
            .iter()
            .any(|d| d.severity == adam_discover::diagnostics::DiscoverDiagnosticSeverity::Error),
        "{:?}",
        discovered.diagnostics
    );
    let catalog = BuiltInModelCatalog::new();
    let environment = CompileEnvironment {
        framework_registry: &framework,
        source_registries: vec![],
        model_catalog: &catalog,
        authored_loader: &loader,
        project_source: &project.source,
        grammar: &project.grammar,
    };
    let mut diagnostics = Vec::new();
    let manifest =
        adam_compiler::compile_agent_manifest(&discovered.manifest, &environment, &mut diagnostics)
            .unwrap();
    assert!(
        !diagnostics
            .iter()
            .any(|d| d.severity == adam_discover::diagnostics::DiscoverDiagnosticSeverity::Error),
        "{diagnostics:?}"
    );
    let module_map =
        create_programmatic_compiled_module_map(&manifest, &[&framework], &loader).unwrap();
    adam_runtime::runtime_session::BundledCompiledArtifacts {
        manifest: Arc::new(manifest),
        metadata: None,
        module_map: Arc::new(module_map),
    }
}
