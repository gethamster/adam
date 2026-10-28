//! Authored fixture definitions only. Production lifecycle/authorizer ports remain unmodified.
use std::collections::BTreeMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use super::{super::support, Scenario};
use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::source_graph::{
    AgentSourceRegistration, AgentSourceRegistry, ProgrammaticAgentModule, ProgrammaticAgentSource,
};
use adam_definitions::Export;
use adam_definitions::approval::{Approval, ApprovalResponseDecision};
use adam_definitions::connection::{
    ConnectionAuthError, ConnectionAuthorizationContext, ConnectionDefinition,
    DynamicConnectionResult, InteractiveAuthorizationDefinition, McpClientConnectionDefinition,
    StartedAuthorization, TokenResult, ToolAuthOptions, define_interactive_authorization,
};
use adam_definitions::dynamic::{DynamicDefinition, DynamicEvent, DynamicResolver};
use adam_model::mock::{MockModel, MockModelRequest, MockModelResponse, MockModelToolCall};
use adam_protocol::ConnectionAuthorizationChallenge;
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::{BundledCompiledArtifacts, install_bundled_compiled_artifacts};
use serde_json::{Value, json};

pub(super) type Log = Arc<Mutex<Vec<Value>>>;
pub(super) type Phase = Arc<Mutex<String>>;

pub(super) fn install_model(scenario: Scenario, phase: Phase, log: Log, calls: Arc<AtomicUsize>) {
    support::install_mock_model(MockModel::respond(move |request: MockModelRequest| {
        let index = calls.fetch_add(1, Ordering::SeqCst);
        let current = phase.lock().unwrap().clone();
        log.lock()
            .unwrap()
            .push(json!({"kind":"model","phase":current,"index":index}));
        if current != "produce" {
            if matches!(scenario, Scenario::RequestOnlyMissing) {
                assert_eq!(
                    request
                        .tool_results
                        .iter()
                        .filter(|result| result.id == "whole-save-0"
                            && result.is_error
                            && result.output.as_str() == Some(
                                "Connection \"notes\" is not available. Available connections: ."
                            ))
                        .count(),
                    1,
                    "request-only missing connection reaches the model as exact failed original call"
                );
                return MockModelResponse::from("Original service unavailable; no write occurred.");
            }
            let policies: Vec<_> = log
                .lock()
                .unwrap()
                .iter()
                .filter(|item| item["kind"] == "policy" && item["phase"] == current)
                .cloned()
                .collect();
            assert_eq!(
                policies.len(),
                1,
                "exact current response policy precedes continuation model"
            );
            assert_eq!(
                policies[0]["connection"],
                if matches!(scenario, Scenario::MissingOlder) {
                    "second-notes"
                } else {
                    "notes"
                }
            );
            if matches!(scenario, Scenario::SignIn) {
                assert_eq!(
                    log.lock()
                        .unwrap()
                        .iter()
                        .filter(|item| item["kind"] == "authComplete")
                        .count(),
                    1
                );
            }
            return MockModelResponse::from("Whole 3763 continuation completed.");
        }
        let (name, input, id) = if scenario.discovered() {
            assert!(
                index
                    < if matches!(scenario, Scenario::MissingOlder) {
                        4
                    } else {
                        2
                    },
                "only declared discovery/call model requests before park"
            );
            let ordinal = index / 2;
            let connection = if ordinal == 0 {
                "notes"
            } else {
                "second-notes"
            };
            if index.is_multiple_of(2) {
                (
                    "connection_search".to_owned(),
                    json!({"connection":connection,"keywords":"save note"}),
                    format!("whole-search-{ordinal}"),
                )
            } else {
                (
                    format!("{connection}__save"),
                    json!({"note":if ordinal == 0 {"first"} else {"second"}}),
                    format!("whole-save-{ordinal}"),
                )
            }
        } else {
            assert_eq!(index, 0, "one original fixed call");
            (
                "connection_execute".into(),
                json!({"connection":"notes","tool":"save","input":{"note":"first"}}),
                "whole-save-0".into(),
            )
        };
        MockModelResponse {
            text: None,
            usage: None,
            tool_calls: vec![MockModelToolCall {
                name,
                id: Some(id),
                input: Some(input),
            }],
        }
    }));
}

pub(super) async fn install_bundle(scenario: Scenario, phase: Phase, endpoint: &str, log: Log) {
    let framework = adam_tools::framework::framework_registry(".ts", &|slot| {
        slot.strip_prefix("channels/").map(|name| {
            Export::Channel(adam_channel::define_channel::define_channel(
                adam_channel::define_channel::ChannelDefinition::<()>::new(vec![
                    adam_channel::routes::get(format!("/{name}"), |_, _| async {
                        Ok(adam_channel::http::ChannelResponse::ok_json(&json!({})))
                    }),
                ]),
            ))
        })
    })
    .unwrap();
    // Legacy COMPILER INPUT, at framework-default layer. The current compiler deliberately
    // rejects an authored override of its reserved connection_search slot. Reconstruct the
    // supported old framework source selection instead; registry/bootstrap/metadata conversion
    // remain production code. Every non-connection module and template is retained exactly.
    let framework = if scenario.discovered() {
        let rewrite = |source: &Arc<ProgrammaticAgentSource>| {
            if !source
                .modules
                .iter()
                .any(|module| module.logical_path == "tools/connection_tools.ts")
            {
                return source.clone();
            }
            Arc::new(ProgrammaticAgentSource {
                id: source.id.clone(),
                revision: format!("{}:legacy-3763-fixture", source.revision),
                modules: source
                    .modules
                    .iter()
                    .map(|module| {
                        if module.logical_path == "tools/connection_tools.ts" {
                            ProgrammaticAgentModule::default_export(
                                "tools/connection_search.ts",
                                || {
                                    Ok(Export::DynamicTools(Arc::new(
                                        adam_tools::tools::connection_search::connection_search(),
                                    )))
                                },
                            )
                        } else {
                            module.clone()
                        }
                    })
                    .collect(),
            })
        };
        AgentSourceRegistry {
            registrations: framework
                .registrations
                .iter()
                .map(|registration| AgentSourceRegistration {
                    apply_to: registration.apply_to,
                    source: rewrite(&registration.source),
                })
                .collect(),
            sources: framework
                .sources
                .iter()
                .map(|(id, source)| (id.clone(), rewrite(source)))
                .collect(),
            ..framework
        }
    } else {
        framework
    };
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    let endpoint = endpoint.to_owned();
    input.modules.push(ProgrammaticAgentModule::default_export("connections/notes.ts", move || {
        let endpoint = endpoint.clone();
        let phase = phase.clone();
        let log = log.clone();
        let handler: DynamicResolver<DynamicConnectionResult> = Arc::new(move |event, context| {
            let phase = phase.clone();
            let endpoint = endpoint.clone();
            let log = log.clone();
            Box::pin(async move {
                let current = phase.lock().unwrap().clone();
                let origin = json!({"eventType":event["type"],"turnId":event["data"]["turnId"],
                    "sequence":event["data"]["sequence"]});
                let connection = if matches!(scenario, Scenario::MissingOlder)
                    && event["data"]["sequence"].as_u64().is_some_and(|sequence| sequence > 0)
                    { "second-notes" } else { "notes" };
                log.lock().unwrap().push(json!({"kind":"resource","phase":current,
                    "connection":connection,"origin":origin,
                    "current":context.session.auth.current,"initiator":context.session.auth.initiator}));
                if current != "produce" && matches!(scenario, Scenario::RequestOnlyMissing) {
                    return Ok(DynamicConnectionResult::None);
                }
                let approval = if matches!(scenario, Scenario::RequestOnlyMissing) {
                    Approval::always() // ABSENT from origin, not a lost required response policy.
                } else {
                    let policy_log = log.clone();
                    let phase = phase.clone();
                    let resource_current = context.session.auth.current.clone();
                    let resource_initiator = context.session.auth.initiator.clone();
                    let provider = signin_provider(log.clone());
                    let options = ToolAuthOptions {
                        connection:Some(ConnectionAuthorizationContext {url:endpoint.clone()}),
                        auth_key:Some("whole-notes-approval".into()), ..Default::default()
                    };
                    Approval::Configured {
                        request:Approval::always().request_policy().clone(),
                        response:Some(Arc::new(move |ctx| {
                            let log = policy_log.clone();
                            let phase = phase.lock().unwrap().clone();
                            let origin = origin.clone();
                            let provider = provider.clone();
                            let options = options.clone();
                            let resource_current = resource_current.clone();
                            let resource_initiator = resource_initiator.clone();
                            Box::pin(async move {
                                assert_ne!(phase, "produce", "producer never invokes response authorizer");
                                if matches!(scenario, Scenario::SignIn) {
                                    ctx.auth.get_token(provider, Some(options)).await?;
                                }
                                log.lock().unwrap().push(json!({"kind":"policy","phase":phase,
                                    "connection":connection,"origin":origin,
                                    "resourceCurrent":resource_current,"resourceInitiator":resource_initiator,
                                    "requestId":ctx.request.request_id,"callId":ctx.request.call_id,
                                    "requester":ctx.request.principal,"responder":ctx.responder,
                                    "initiator":ctx.session.initiator}));
                                Ok(ApprovalResponseDecision::Allowed)
                            })
                        })),
                    }
                };
                let definition = ConnectionDefinition::Mcp(McpClientConnectionDefinition {
                    url:endpoint, protocol_version_discovery:None,
                    description:"Whole 3763 private notes fixture".into(), auth:None,
                    instance_key:Some(connection.into()), approval:Some(approval),
                    headers:None,tool_call:None,tools:None,
                });
                Ok(if scenario.discovered() {
                    DynamicConnectionResult::Map(BTreeMap::from([(connection.into(), definition)]))
                } else { DynamicConnectionResult::Single(definition) })
            })
        });
        Ok(Export::DynamicConnections(Arc::new(DynamicDefinition::new(BTreeMap::from([
            (if matches!(scenario, Scenario::SessionScoped) { DynamicEvent::SessionStarted }
             else { DynamicEvent::TurnStarted },handler)
        ])))))
    }));
    let compiled = compile_from_memory(&framework, &BuiltInModelCatalog::new(), input)
        .expect("native framework legacy/current surface composition");
    install_bundled_compiled_artifacts(BundledCompiledArtifacts {
        manifest: Arc::new(compiled.manifest),
        metadata: None,
        module_map: Arc::new(compiled.module_map),
    });
    adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .expect("resolved linked bundle");
}

fn signin_provider(log: Log) -> adam_definitions::connection::ToolAuthProvider {
    let completed = Arc::new(AtomicBool::new(false));
    let token_ready = completed.clone();
    let start_log = log.clone();
    define_interactive_authorization(InteractiveAuthorizationDefinition {
        display_name: Some("Private fixture sign-in".into()),
        connector: None,
        evict: None,
        get_token: Arc::new(move |request| {
            assert_eq!(request.principal.user_id(), Some("bob"));
            let ready = token_ready.load(Ordering::SeqCst);
            Box::pin(async move {
                if ready {
                    Ok(TokenResult {
                        token: "fixture-token".into(),
                        expires_at: None,
                        provider_subject: None,
                    })
                } else {
                    Err(ConnectionAuthError::required("whole-notes-approval"))
                }
            })
        }),
        start_authorization: Arc::new(move |request, callback_url| {
            assert_eq!(request.principal.user_id(), Some("bob"));
            assert!(callback_url.starts_with("http://127.0.0.1:"));
            start_log
                .lock()
                .unwrap()
                .push(json!({"kind":"authStart","principal":request.principal}));
            Box::pin(async move {
                Ok(StartedAuthorization {
                    challenge: ConnectionAuthorizationChallenge {
                        url: Some("https://fixture.invalid/sign-in".into()),
                        ..Default::default()
                    },
                    resume: Some(json!({"nonce":"whole-3763"})),
                })
            })
        }),
        complete_authorization: Arc::new(move |request| {
            assert_eq!(request.principal.user_id(), Some("bob"));
            assert_eq!(request.resume, Some(json!({"nonce":"whole-3763"})));
            assert_eq!(
                request.callback.params.get("code").map(String::as_str),
                Some("fixture-approved")
            );
            log.lock()
                .unwrap()
                .push(json!({"kind":"authComplete","principal":request.principal}));
            completed.store(true, Ordering::SeqCst);
            Box::pin(async {
                Ok(TokenResult {
                    token: "fixture-token".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
    })
}
