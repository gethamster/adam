//! Native authored workflow sign-ins keep their original receiving call and turn.
use super::*;
use adam_definitions::connection::{
    Authorization, ConnectionAuthError, InteractiveAuthorizationDefinition, StartedAuthorization,
    TokenResult, ToolAuthOptions, define_interactive_authorization,
};
use std::sync::atomic::{AtomicUsize, Ordering};

const SIGNIN_WORKFLOW: &str = "workflow//session-channel//signin-person";
static COMPLETIONS: AtomicUsize = AtomicUsize::new(0);

type Grants = Arc<std::sync::Mutex<std::collections::HashSet<String>>>;
static GRANTS: std::sync::OnceLock<Grants> = std::sync::OnceLock::new();
pub(super) fn reset_provider() {
    if let Some(grants) = GRANTS.get() {
        grants.lock().unwrap().clear();
    }
    COMPLETIONS.store(0, Ordering::SeqCst);
}
fn provider(name: &'static str, grants: Grants) -> Arc<dyn Authorization> {
    let completed_grants = grants.clone();
    define_interactive_authorization(InteractiveAuthorizationDefinition {
        display_name: Some(name.into()),
        connector: Some(name.into()),
        evict: None,
        get_token: Arc::new(move |request| {
            let key = serde_json::to_string(&(name, request.principal)).unwrap();
            let granted = grants.lock().unwrap().contains(&key);
            Box::pin(async move {
                if granted {
                    Ok(token())
                } else {
                    Err(ConnectionAuthError::required(name))
                }
            })
        }),
        start_authorization: Arc::new(move |_, _| {
            Box::pin(async move {
                Ok(StartedAuthorization {
                    challenge: serde_json::from_value(
                        json!({"url":format!("https://idp.example/{name}")}),
                    )
                    .unwrap(),
                    resume: Some(json!({"scope":name})),
                })
            })
        }),
        complete_authorization: Arc::new(move |request| {
            let key = serde_json::to_string(&(name, request.principal)).unwrap();
            let grants = completed_grants.clone();
            Box::pin(async move {
                COMPLETIONS.fetch_add(1, Ordering::SeqCst);
                grants.lock().unwrap().insert(key);
                Ok(token())
            })
        }),
    })
}
fn token() -> TokenResult {
    TokenResult {
        token: "private-workflow-fixture-token".into(),
        expires_at: None,
        provider_subject: None,
    }
}
pub(super) fn compiled_tool() -> adam_compiler::manifest::CompiledToolDefinition {
    adam_compiler::manifest::CompiledToolDefinition {
        available_in_subagents: Some(true),
        name: "signin_person".into(),
        source_id: "signin_person".into(),
        logical_path: "tools/signin_person.rs".into(),
        behavior: Some(CompiledToolBehavior {
            handling: Some(CompiledToolHandling::WorkflowTool {
                workflow_id: SIGNIN_WORKFLOW.into(),
            }),
            ..Default::default()
        }),
        ..super::compiled_tool()
    }
}
pub(super) fn background_compiled_tool() -> adam_compiler::manifest::CompiledToolDefinition {
    adam_compiler::manifest::CompiledToolDefinition {
        name: "signin_background".into(),
        source_id: "signin_background".into(),
        logical_path: "tools/signin_background.rs".into(),
        behavior: None,
        execution: Some(serde_json::from_value(json!("background")).unwrap()),
        ..compiled_tool()
    }
}
pub(super) fn background_tool() -> ToolDefinition {
    tool_with_background(true)
}
pub(super) fn tool() -> ToolDefinition {
    tool_with_background(false)
}
fn tool_with_background(background: bool) -> ToolDefinition {
    let workflow = if background {
        "workflow//session-channel//signin-background"
    } else {
        SIGNIN_WORKFLOW
    };
    // Provider-owned refresh grants survive step context replacement; bearers do not.
    let grants = GRANTS.get_or_init(Grants::default).clone();
    let body: WorkflowToolExecuteFn = Arc::new(move |_, ctx| {
        let grants = grants.clone();
        Box::pin(async move {
            if background {
                let control = ctx.create_webhook(WebhookOptions::default())?;
                control.get_conflict().await?;
                ctx.step(
                    "rememberSigninControl",
                    json!({"session":ctx.session().id,"token":control.token()}),
                    Arc::new(|value| {
                        Box::pin(async move {
                            CONTROLS.lock().unwrap().push((
                                value["session"].as_str().unwrap().into(),
                                value["token"].as_str().unwrap().into(),
                            ));
                            Ok(JsonValue::Null)
                        })
                    }),
                )
                .await?;
                control.next().await?;
                control.dispose();
            }
            for name in ["workflow-first", "workflow-second"] {
                let (original, grants) = (ctx.clone(), grants.clone());
                ctx.step(
                    name,
                    JsonValue::Null,
                    Arc::new(move |_| {
                        let (ctx, grants) = (original.clone(), grants.clone());
                        Box::pin(async move {
                            let result = ctx
                                .get_token(
                                    provider(name, grants),
                                    Some(ToolAuthOptions {
                                        auth_key: Some(name.into()),
                                        ..Default::default()
                                    }),
                                )
                                .await?;
                            assert_eq!(result.token, "private-workflow-fixture-token");
                            Ok(JsonValue::Null)
                        })
                    }),
                )
                .await?;
                if background {
                    assert_eq!(
                        ctx.session()
                            .auth
                            .current
                            .as_ref()
                            .map(|a| a.principal_id.as_str()),
                        Some("human")
                    );
                    return Ok(ToolOutcome::Value(json!("background sign-in finished")));
                }
            }
            let request = |prompt: &str| ToolInputRequest {
                prompt: prompt.into(),
                allow_freeform: Some(true),
                display: None,
                options: None,
            };
            let (a, b) = futures::future::join(
                ctx.ask(request("Workflow first question")),
                ctx.ask(request("Workflow second question")),
            )
            .await;
            Ok(ToolOutcome::Value(json!({"first":a?,"second":b?})))
        })
    });
    adam_session::tools::registry::register_workflow(workflow, body.clone());
    let mut tool = super::tool();
    tool.execution = if background {
        ToolExecution::Background {
            workflow_id: workflow.into(),
            execute: body,
        }
    } else {
        ToolExecution::Workflow {
            workflow_id: workflow.into(),
            execute: body,
        }
    };
    tool.behavior = (!background).then(|| CompiledToolBehavior {
        handling: Some(CompiledToolHandling::WorkflowTool {
            workflow_id: SIGNIN_WORKFLOW.into(),
        }),
        ..Default::default()
    });
    tool
}
pub(super) fn required(events: &[JsonValue], name: &str) -> JsonValue {
    events
        .iter()
        .find(|e| e["type"] == "authorization.required" && e["data"]["name"] == name)
        .unwrap_or_else(|| panic!("missing {name}: {events:?}"))["data"]
        .clone()
}
pub(super) async fn callback(engine: &Arc<Engine>, request: &JsonValue) {
    let url = url::Url::parse(request["webhookUrl"].as_str().unwrap()).unwrap();
    let encoded = url.path_segments().unwrap().next_back().unwrap();
    let field = format!("token={encoded}");
    let token = url::form_urlencoded::parse(field.as_bytes())
        .next()
        .unwrap()
        .1
        .into_owned();
    engine.resume_hook_for_purpose(&token,json!({"kind":"authorization-callback","payloads":[{"authorizationCallback":{"attemptId":request["attemptId"],"connectionName":request["name"],"callback":{"method":"GET","params":{"code":"private-workflow-callback"}}}}]}),&[adam_workflow::HookPurpose::ConnectionAuthorization]).await.unwrap();
}
fn assert_held(events: &[JsonValue], turn: &JsonValue) {
    assert_eq!(
        events
            .iter()
            .filter(|e| e["type"] == "turn.started")
            .count(),
        1
    );
    assert!(
        !events
            .iter()
            .any(|e| e["type"] == "turn.completed" || e["type"] == "session.waiting"),
        "receiving turn must stay open: {events:?}"
    );
    assert!(
        events
            .iter()
            .filter(|e| e["type"] == "authorization.required"
                || e["type"] == "authorization.completed"
                || e["type"] == "input.requested")
            .all(|e| &e["data"]["turnId"] == turn)
    );
}
#[tokio::test]
async fn workflow_signins_and_partial_questions_hold_one_receiving_turn_until_result() {
    if crate::run_isolated(
        module_path!(),
        "workflow_signins_and_partial_questions_hold_one_receiving_turn_until_result",
    )
    .await
    {
        return;
    }
    let _serial = SERIAL.lock().await;
    COMPLETIONS.store(0, Ordering::SeqCst);
    adam_session::workflow_callback_url::install_deployment_origin("https://fixture.example");
    let (engine, runtime, prompts, session) = setup_named(Some(true), true, "signin_person").await;
    let initial = events(&runtime, &session).await;
    let first = required(&initial, "workflow-first");
    let turn = first["turnId"].clone();
    assert_held(&initial, &turn);
    callback(&engine, &first).await;
    quiesce(&engine).await;
    let partial = events(&runtime, &session).await;
    assert_held(&partial, &turn);
    let second = required(&partial, "workflow-second");
    assert_eq!(COMPLETIONS.load(Ordering::SeqCst), 1);
    assert_eq!(
        partial
            .iter()
            .filter(
                |e| e["type"] == "authorization.completed" && e["data"]["name"] == "workflow-first"
            )
            .count(),
        1
    );
    assert_eq!(prompts.lock().unwrap().len(), 1);
    callback(&engine, &second).await;
    quiesce(&engine).await;
    let asking = events(&runtime, &session).await;
    assert_held(&asking, &turn);
    let a = question(&asking, "Workflow first question");
    let b = question(&asking, "Workflow second question");
    answer(&runtime, &session, &a, "first workflow answer").await;
    quiesce(&engine).await;
    assert_held(&events(&runtime, &session).await, &turn);
    assert_eq!(prompts.lock().unwrap().len(), 1);
    answer(&runtime, &session, &b, "second workflow answer").await;
    quiesce(&engine).await;
    let final_events = events(&runtime, &session).await;
    assert_eq!(
        final_events
            .iter()
            .filter(|e| e["type"] == "turn.completed" && e["data"]["turnId"] == turn)
            .count(),
        1
    );
    assert_eq!(
        final_events
            .iter()
            .filter(|e| e["type"] == "turn.started")
            .count(),
        1
    );
    assert_eq!(prompts.lock().unwrap().len(), 2);
    assert_eq!(
        final_events
            .iter()
            .filter(|e| e["type"] == "authorization.completed")
            .count(),
        2
    );
    assert_eq!(
        COMPLETIONS.load(Ordering::SeqCst),
        2,
        "body replay must not repeat provider exchange"
    );
    let public = serde_json::to_string(&final_events).unwrap();
    assert!(
        !public.contains("private-workflow-fixture-token")
            && !public.contains("private-workflow-callback")
    );
    quiesce(&engine).await;
    assert_eq!(prompts.lock().unwrap().len(), 2);
}

#[path = "workflow_signin/current_task.rs"]
mod current_task;

#[path = "workflow_signin/current_blocking.rs"]
mod current_blocking;
