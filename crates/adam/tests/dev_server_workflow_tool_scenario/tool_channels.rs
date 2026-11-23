use super::*;

#[derive(Default)]
struct HandoffObserved {
    receives: std::sync::Mutex<Vec<Value>>,
    senders: std::sync::Mutex<Vec<Value>>,
    recipients: std::sync::Mutex<Vec<Value>>,
    refused: std::sync::Mutex<Vec<String>>,
    refused_sessions: std::sync::Mutex<Vec<String>>,
    cold_hook: std::sync::Mutex<Option<String>>,
    accepted_before_ack: std::sync::Mutex<Option<String>>,
    pause_after_accept: std::sync::Mutex<Option<Arc<tokio::sync::Semaphore>>>,
}

fn handoff_actor(name: &str) -> adam_protocol::SessionAuthContext {
    serde_json::from_value(json!({"attributes":{"fixture":"tool-channel"},
        "authenticator":"fixture","principalId":name,"principalType":"user"}))
    .unwrap()
}

fn handoff_channel(observed: Arc<HandoffObserved>) -> adam_channel::compiled_channel::Channel {
    use adam_channel::define_channel::{ChannelDefinition, define_channel};
    define_channel(ChannelDefinition::<()>::new(vec![adam_channel::routes::post("/native-handoff-target", |_, _| async {
        Ok(adam_channel::http::ChannelResponse::ok_json(&json!({})))
    })]).kind_hint("handoff").state(json!({"channelId":"declared-default","threadTs":null}))
        .metadata(|state| Ok(json!({"channelId":state.get("channelId"),"threadTs":state.get("threadTs")})))
        .receive(move |input, channel| {
            let observed = observed.clone();
            Box::pin(async move {
                use adam_context::ContextReaderExt;
                let fresh = adam_context::current_context().is_none_or(|scope| {
                    let ctx = scope.lock();
                    ctx.get(&adam_context::keys::SESSION_ID_KEY).is_none()
                        && ctx.get(&adam_context::keys::AUTH_KEY).is_none()
                        && ctx.get(&adam_context::keys::INITIATOR_AUTH_KEY).is_none()
                        && ctx.get(&adam_context::keys::SCHEDULE_ID_KEY).is_none()
                        && ctx.get(&adam_context::keys::SCHEDULE_OCCURRENCE_KEY).is_none()
                        && ctx.get(&adam_context::approved_call::APPROVED_CALL_BINDING_KEY).is_none()
                        && ctx.get(&adam_context::keys::PARENT_SESSION_KEY).is_none()
                        && ctx.get(&adam_context::keys::SESSION_CALLBACK_KEY).is_none()
                        && ctx.get(&adam_context::keys::ACTIVITY_OBSERVER_KEY).is_none()
                        && ctx.get(&adam_context::keys::TOOL_CHANNEL_KEY).is_none()
                        && ctx.get(&adam_harness::tool_auth::TOOL_AUTHORIZATION_FACTORY_KEY).is_none()
                });
                observed.receives.lock().unwrap().push(json!({"fresh":fresh,"target":input.target,
                    "auth":input.auth,"key":input.idempotency_key,"context":input.context,"history":input.history,"title":input.title}));
                let address = input.target["sessionRef"].as_str().ok_or("receiver requires its sessionRef")?;
                let session=channel.from(address)?.send_delivery(input.message, adam_channel::channel_operations::ChannelSendOptions {
                            context: input.context,
 history: input.history,
                            title: input.title,
                            output_schema: input.output_schema,

                    idempotency_key:input.idempotency_key, auth:input.auth,
                    state:Some(json!({"channelId":"recipient-channel","threadTs":"recipient-thread"}).as_object().unwrap().clone()),
                    ..Default::default()
                }).await?;
                let pause={observed.pause_after_accept.lock().unwrap().take()};
                if let Some(pause)=pause {
                    *observed.accepted_before_ack.lock().unwrap()=Some(session.receipt().session_id.clone());
                    pause.acquire().await.unwrap().forget();
                }
                Ok(session)
            })
        }))
}

fn observe_sender(ctx: &dyn adam_definitions::tool::ToolContext, observed: &HandoffObserved) {
    let before = ctx.channel();
    let mut copy = before.clone();
    copy.metadata
        .insert("principalId".into(), json!("forged-root"));
    copy.kind = "channel:forged-admin".into();
    assert_eq!(
        ctx.channel(),
        before,
        "metadata is a projection, not a writable native binding"
    );
    let approved = adam_context::current_context().and_then(|scope| {
        use adam_context::ContextReaderExt;
        let context = scope.lock();
        context
            .get(&adam_context::approved_call::APPROVED_CALL_BINDING_KEY)
            .filter(|binding| binding.is_active())
            .map(|binding| binding.responder.principal_id.clone())
    });
    observed.senders.lock().unwrap().push(
        json!({"approvedBy":approved,"session":ctx.session().id,"auth":ctx.session().auth,"parent":ctx.session().parent,
        "kind":before.kind,"token":before.continuation_token,"metadata":before.metadata}),
    );
}

fn handoff_tool(
    target: adam_channel::compiled_channel::Channel,
    observed: Arc<HandoffObserved>,
) -> adam_definitions::tool::ToolDefinition {
    adam_definitions::tool::ToolDefinition::new("Send through the native receiver.",
        json!({"type":"object","properties":{"anonymous":{"type":"boolean"}},"additionalProperties":false}).as_object().unwrap().clone(),
        Arc::new(move |input, ctx| {
            let target = target.clone(); let observed = observed.clone();
            Box::pin(async move {
                observe_sender(ctx.as_ref(), &observed);
                let key = format!("{}:{}:handoff", ctx.session().id, ctx.call_id());
                let bound = ctx.to(&*target, json!({"sessionRef":key})).map_err(|error| {
                    observed.refused_sessions.lock().unwrap().push(ctx.session().id.clone());
                    observed.refused.lock().unwrap().push(error.to_string());
                    adam_definitions::tool::ToolError::message(error.to_string())
                })?;
                let auth = (input["anonymous"] != true).then(|| handoff_actor(if ctx.tool_name() == "handoff_approved" {"dana"} else {"bob"}));
                let options = || adam_definitions::channel::CrossChannelSendOptions {
                    context: Some(vec!["tool caller context".into()]),
 history: Some(tool_imported_history()),
                    title: Some("Caller-owned recipient".into()),
                    idempotency_key:Some(key.clone()), auth:auth.clone(), ..Default::default()
                };
                let first = bound.send("recipient native handoff".into(), options()).await
                    .map_err(|error| adam_definitions::tool::ToolError::message(error.to_string()))?;
                let duplicate = bound.send("recipient native handoff".into(), options()).await
                    .map_err(|error| adam_definitions::tool::ToolError::message(error.to_string()))?;
                assert_eq!(first.receipt().session_id, duplicate.receipt().session_id);
                Ok(ToolOutcome::Value(json!({"sessionId":first.receipt().session_id})))
            })
        }))
}

fn handoff_workflow(
    target: adam_channel::compiled_channel::Channel,
    observed: Arc<HandoffObserved>,
    background: bool,
) -> adam_definitions::tool::ToolDefinition {
    workflow_tool(
        if background {
            "native-handoff/background"
        } else {
            "native-handoff/workflow"
        },
        "Send from a typed durable step.",
        json!({"type":"object","properties":{"anonymous":{"type":"boolean"},"cold":{"type":"boolean"}},"additionalProperties":false}),
        background,
        Arc::new(move |input, ctx| {
            let target = target.clone();
            let observed = observed.clone();
            Box::pin(async move {
                let cold = input["cold"] == true;
                let body_channel = ctx.channel();
                assert!(
                    ctx.to(&*target, json!({"sessionRef":"body-must-not-send"}))
                        .is_err(),
                    "body replay cannot execute a channel send"
                );
                let step_observed = observed.clone();
                let output = ctx.step_with_context("nativeChannelHandoff", input,
                    Arc::new(move |input, step| {
                        let target=target.clone(); let observed=step_observed.clone(); let body_channel=body_channel.clone();
                        Box::pin(async move {
                            assert_eq!(step.channel(), body_channel);
                            observed.senders.lock().unwrap().push(json!({"session":step.session().id,"auth":step.session().auth,"parent":step.session().parent,
                                "kind":step.channel().kind,"token":step.channel().continuation_token,"metadata":step.channel().metadata}));
                            let key=format!("{}:{}:handoff",step.session().id,step.call_id());
                            let bound=step.to(&*target,json!({"sessionRef":key})).map_err(|error| {
                                observed.refused_sessions.lock().unwrap().push(step.session().id.clone());
                                observed.refused.lock().unwrap().push(error.to_string());
                                adam_definitions::tool::ToolError::message(error.to_string())
                            })?;
                            let auth=(input["anonymous"] != true).then(||handoff_actor("bob"));
                            let options=||adam_definitions::channel::CrossChannelSendOptions{context:Some(vec!["tool caller context".into()]),history:Some(tool_imported_history()),title:Some("Caller-owned recipient".into()),idempotency_key:Some(key.clone()),auth:auth.clone(),..Default::default()};
                            let first=bound.send("recipient native handoff".into(),options()).await.map_err(|error|adam_definitions::tool::ToolError::message(error.to_string()))?;
                            let repeated=bound.send("recipient native handoff".into(),options()).await.map_err(|error|adam_definitions::tool::ToolError::message(error.to_string()))?;
                            assert_eq!(first.receipt().session_id,repeated.receipt().session_id);
                            Ok(json!({"sessionId":first.receipt().session_id}))
                        })
                    })).await?;
                if cold {
                    let gate =
                        ctx.create_webhook(adam_definitions::tool::WebhookOptions::default())?;
                    gate.get_conflict().await?;
                    *observed.cold_hook.lock().unwrap() = Some(gate.token().to_string());
                    gate.next().await?;
                }
                Ok(ToolOutcome::Value(output))
            })
        }),
    )
}

fn handoff_model(observed: Arc<HandoffObserved>) -> MockModel {
    MockModel::respond(move |request| handoff_response(request, &observed))
}

fn handoff_response(
    request: adam_model::mock::MockModelRequest,
    observed: &HandoffObserved,
) -> MockModelResponse {
    if request
        .last_user_message
        .as_deref()
        .is_some_and(|message| message.starts_with("recipient native handoff"))
    {
        use adam_context::ContextReaderExt;
        let scope =
            adam_context::current_context().expect("recipient owns its actual native model scope");
        let ctx = scope.lock();
        observed.recipients.lock().unwrap().push(json!({"session":ctx.get(&adam_context::keys::SESSION_ID_KEY),
                "auth":ctx.get(&adam_context::keys::AUTH_KEY),"initiator":ctx.get(&adam_context::keys::INITIATOR_AUTH_KEY),
                "metadata":ctx.get(&adam_context::keys::CHANNEL_INSTRUMENTATION_KEY),
                "title":ctx.get(&adam_context::keys::SESSION_TITLE_KEY),"modelHistory":request.messages.iter().map(|message|json!({"role":message.role,"text":message.text})).collect::<Vec<_>>(),"modelContext":request.messages.iter().filter(|message|message.role=="user").map(|message|message.text.clone()).collect::<Vec<_>>(),
                "parent":ctx.get(&adam_context::keys::PARENT_SESSION_KEY),"schedule":ctx.get(&adam_context::keys::SCHEDULE_ID_KEY),
                "approved":ctx.get(&adam_context::approved_call::APPROVED_CALL_BINDING_KEY).is_some()}));
        return MockModelResponse::from("RECIPIENT_READY");
    }
    if !request.tool_results.is_empty() {
        return MockModelResponse::from("SENDER_READY");
    }
    let last = request.last_user_message.as_deref().unwrap_or_default();
    let name = if last.starts_with("root-copy ") {
        "delegate_root_copy"
    } else if last.contains("approved") {
        "handoff_approved"
    } else if last.contains("workflow") {
        "handoff_workflow"
    } else if last.contains("background") {
        "handoff_background"
    } else {
        "handoff_inline"
    };
    MockModelResponse {
        tool_calls: vec![MockModelToolCall {
            name: name.into(),
            id: Some("same-call-id".into()),
            input: Some(if last.starts_with("root-copy ") {
                json!({"kind":last.strip_prefix("root-copy ").unwrap()})
            } else {
                if last.contains("workflow") || last.contains("background") {
                    json!({"anonymous":last.contains("anonymous"),"cold":last.contains("cold")})
                } else {
                    json!({"anonymous":last.contains("anonymous")})
                }
            }),
        }],
        ..Default::default()
    }
}

async fn wait_handoff_recipient(runtime: &TestRuntime, source: &str) -> String {
    use adam_channel::runtime::Runtime;
    use futures::StreamExt;
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let events = runtime
                .runtime
                .get_event_snapshot(source, Default::default())
                .await
                .unwrap()
                .map(|event| serde_json::to_value(event.unwrap()).unwrap())
                .collect::<Vec<_>>()
                .await;
            if let Some(recipient) = events.iter().find_map(|event| {
                (event["type"] == "action.result")
                    .then(|| event["data"]["result"]["output"]["sessionId"].as_str())
                    .flatten()
            }) {
                return recipient.to_string();
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("actual native terminal handoff output, not a background start receipt")
}

fn handoff_app(
    target: adam_channel::compiled_channel::Channel,
    observed: Arc<HandoffObserved>,
) -> TestApp {
    use adam_compiler::source_graph::ProgrammaticAgentModule;
    let exported = target.clone();
    let mut agent =
        adam_definitions::agent::AgentDefinition::new(adam_test_runtime::TEST_DEFAULT_MODEL_ID);
    agent.experimental =
        Some(serde_json::from_value(json!({"workflow":{"retention":"default"}})).unwrap());
    TestApp::named("native-tool-channel-context").with_agent(agent)
        .with_model(Arc::new(handoff_model(observed.clone())))
        .with_tool("handoff_inline",handoff_tool(target.clone(),observed.clone()))
        .with_tool("handoff_approved",approved_handoff_tool(target.clone(),observed.clone()))
        .with_tool("handoff_workflow",handoff_workflow(target.clone(),observed.clone(),false))
        .with_tool("handoff_background",handoff_workflow(target.clone(),observed.clone(),true))
        .with_tool("delegate_root_copy",workflow_tool("native-handoff/delegate-root-copy", "Call an actual root copy.",
            json!({"type":"object","properties":{"kind":{"type":"string"}},"required":["kind"],"additionalProperties":false}), false,
            Arc::new(|input,ctx| Box::pin(async move {
                let reply=ctx.agent("agent",adam_definitions::tool::AgentInput {
                    agent_id:None,message:format!("delegated attempt {}",input["kind"].as_str().unwrap()).into(),output_schema:None,
                }).await?;
                Ok(ToolOutcome::Value(reply))
            }))))
        .with_module(ProgrammaticAgentModule::default_export("channels/handoff.rs",move||Ok(adam_definitions::Export::Channel(exported.clone()))))
}

fn approved_handoff_tool(
    target: adam_channel::compiled_channel::Channel,
    observed: Arc<HandoffObserved>,
) -> adam_definitions::tool::ToolDefinition {
    use adam_definitions::approval::{
        Approval, ApprovalResponseDecision, ApprovalResponseKind, ApprovalStatus,
    };
    let mut tool = handoff_tool(target, observed);
    tool.approval = Some(Approval::Configured {
        request: Arc::new(|_| Box::pin(async { Ok(ApprovalStatus::UserApproval) })),
        response: Some(Arc::new(|ctx| {
            Box::pin(async move {
                assert_eq!(
                    ctx.request.principal.as_ref().unwrap().principal_id,
                    "alice"
                );
                assert_eq!(
                    ctx.session.initiator.as_ref().unwrap().principal_id,
                    "charlie"
                );
                Ok(
                    if ctx.responder.principal_id == "bob"
                        && ctx.response.decision == ApprovalResponseKind::Approve
                    {
                        ApprovalResponseDecision::Allowed
                    } else {
                        ApprovalResponseDecision::Rejected {
                            reason: "Only Bob approves this original call.".into(),
                        }
                    },
                )
            })
        })),
    });
    tool
}

async fn wait_native_approval(runtime: &TestRuntime, source: &str) -> String {
    use adam_channel::runtime::Runtime;
    use futures::StreamExt;
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let events = runtime
                .runtime
                .get_event_snapshot(source, Default::default())
                .await
                .unwrap()
                .map(|event| serde_json::to_value(event.unwrap()).unwrap())
                .collect::<Vec<_>>()
                .await;
            if let Some(id) = events.iter().find_map(|event| {
                if event["type"] != "input.requested" {
                    return None;
                }
                event["data"]["requests"]
                    .as_array()?
                    .iter()
                    .find(|request| request["kind"] == "tool-approval")?["requestId"]
                    .as_str()
            }) {
                return id.to_string();
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("actual original native approval request")
}

#[path = "tool_channels/cases.rs"]
mod cases;

// Opt-in retention preserves the actual SQLite used by the qualification run.
fn handoff_directory() -> tempfile::TempDir {
    if let Some(root) = std::env::var_os("ADAM_TOOL_CHANNEL_DIAGNOSTIC_OUTPUT") {
        let mut directory = tempfile::Builder::new()
            .prefix("tool-channel-")
            .tempdir_in(root)
            .unwrap();
        eprintln!(
            "native_tool_channel_SQLite_directory={}",
            directory.path().display()
        );
        directory.disable_cleanup(true);
        directory
    } else {
        tempfile::tempdir().unwrap()
    }
}

#[path = "tool_channels/delegated.rs"]
mod delegated;

async fn handoff_adapter() -> adam_channel::ChannelAdapter {
    let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &adam_runtime::RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .unwrap();
    bundle
        .graph
        .root
        .channels
        .iter()
        .find(|channel| channel.name == "handoff")
        .unwrap()
        .adapter
        .clone()
        .unwrap()
}

fn tool_imported_history() -> Vec<adam_protocol::SessionHistoryMessage> {
    vec![
        adam_protocol::SessionHistoryMessage {
            id: Some("tool-app-user".into()),
            role: adam_protocol::SessionHistoryRole::User,
            text: "tool prior user".into(),
        },
        adam_protocol::SessionHistoryMessage {
            id: None,
            role: adam_protocol::SessionHistoryRole::Assistant,
            text: "tool prior assistant".into(),
        },
    ]
}
