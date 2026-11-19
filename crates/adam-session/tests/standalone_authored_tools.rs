//! Standalone authored calls through real compiled source ownership and SessionRuntime.
#[path = "standalone_authored_tools/support.rs"]
mod support;

use adam_channel::invoke_tool::{InvokeToolFailureCode, InvokeToolRejection, InvokeToolResult};
use adam_channel::runtime::Runtime;
use adam_definitions::extension_scope::ExtensionConfigScope;
use adam_protocol::ToolResultOutput;
use adam_runtime::runtime_session::with_bundled_compiled_artifacts;
use adam_workflow::{ListRunsParams, WorldStore};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use support::{Observations, artifacts, options, owner, principal, runtime};

#[tokio::test]
async fn standalone_compiled_tools_preserve_callers_scopes_and_fresh_state_without_runs() {
    let observations = Arc::new(Observations::default());
    with_bundled_compiled_artifacts(
        artifacts(observations.clone()),
        Some("standalone-success"),
        async {
            let (runtime, store) = runtime();
            let owner = owner().await;
            let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
                &adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource::bundled(),
                None,
            )
            .await
            .unwrap();
            for name in ["nonexecute", "workflow", "agent"] {
                assert!(
                    bundle.tool_registry().tools_by_name.contains_key(name),
                    "ineligible {name} exists in the actual compiled registry"
                );
            }
            let described = runtime
                .describe_authored_tools(owner.clone())
                .await
                .unwrap();
            let identity = described
                .iter()
                .find(|tool| tool.name == "identity_a")
                .unwrap();
            assert_eq!(identity.input_schema, support::schema());
            for name in [
                "nonexecute",
                "workflow",
                "agent",
                "ask_question",
                "task_cancel",
            ] {
                assert!(
                    !described.iter().any(|tool| tool.name == name),
                    "ineligible {name}"
                );
            }
            for (name, current, initiating, label) in [
                ("identity_a", "alice", Some(Some("original")), "scope-a"),
                ("identity_b", "bob", Some(None), "scope-b"),
                ("identity_a", "carol", None, "scope-a"),
            ] {
                let result = runtime
                    .invoke_authored_tool(
                        owner.clone(),
                        name.into(),
                        json!({"value":"hello"}),
                        options(current, initiating),
                    )
                    .await
                    .unwrap();
                let InvokeToolResult::Completed {
                    output,
                    model_output,
                } = result
                else {
                    panic!("{result:?}")
                };
                assert_eq!(
                    output["auth"]["current"],
                    serde_json::to_value(principal(current)).unwrap()
                );
                assert_eq!(
                    output["auth"]["initiator"],
                    serde_json::to_value(initiating.unwrap_or(Some(current)).map(principal))
                        .unwrap()
                );
                assert_eq!(output["before"], label);
                assert_eq!(output["after"], label);
                assert_eq!(
                    output["count"], 1,
                    "authored state is new for every invocation"
                );
                assert_eq!(output["completionLease"], false);
                assert_eq!(output["tool"], name);
                assert_eq!(model_output, ToolResultOutput::Json { value: output });
                assert!(ExtensionConfigScope::current().is_none());
            }
            {
                let executions = observations.executions.lock().unwrap();
                assert_eq!(executions.len(), 3);
                assert_ne!(executions[0]["session"], executions[2]["session"]);
                assert_ne!(executions[0]["call"], executions[2]["call"]);
            }
            assert_eq!(
                runtime
                    .invoke_authored_tool(
                        owner,
                        "scalar".into(),
                        json!({"value":"ok"}),
                        options("alice", None)
                    )
                    .await
                    .unwrap(),
                InvokeToolResult::Completed {
                    output: json!(7),
                    model_output: ToolResultOutput::Json { value: json!(7) }
                }
            );
            assert_eq!(observations.model_resolutions.load(Ordering::SeqCst), 0);
            assert_eq!(observations.sandbox_opens.load(Ordering::SeqCst), 0);
            assert!(
                store
                    .list_runs(ListRunsParams::default())
                    .await
                    .unwrap()
                    .data
                    .is_empty(),
                "standalone calls create no session/model/workflow run"
            );
        },
    )
    .await;
}

#[tokio::test]
async fn standalone_compiled_policy_schema_and_eligibility_refuse_before_execution() {
    let observations = Arc::new(Observations::default());
    with_bundled_compiled_artifacts(
        artifacts(observations.clone()),
        Some("standalone-refusal"),
        async {
            let (runtime, store) = runtime();
            let owner = owner().await;
            for (name, expected) in [
                (
                    "denied",
                    InvokeToolRejection::Denied {
                        reason: "agent policy".into(),
                    },
                ),
                ("approval", InvokeToolRejection::ApprovalRequired),
                (
                    "tool_denied",
                    InvokeToolRejection::Denied {
                        reason: "tool policy".into(),
                    },
                ),
                ("tool_approval", InvokeToolRejection::ApprovalRequired),
            ] {
                assert_eq!(
                    runtime
                        .invoke_authored_tool(
                            owner.clone(),
                            name.into(),
                            json!({"value":"ok"}),
                            options("alice", Some(Some("original")))
                        )
                        .await
                        .unwrap(),
                    InvokeToolResult::Rejected(expected)
                );
            }
            for foreign in [
                adam_channel::invoke_tool::AuthoredToolRouteOwner {
                    source_id: "foreign-source".into(),
                    ..owner.clone()
                },
                adam_channel::invoke_tool::AuthoredToolRouteOwner {
                    logical_path: "channels/foreign.ts".into(),
                    ..owner.clone()
                },
                adam_channel::invoke_tool::AuthoredToolRouteOwner {
                    channel_name: "foreign".into(),
                    ..owner.clone()
                },
                adam_channel::invoke_tool::AuthoredToolRouteOwner {
                    definition: adam_channel::define_channel::define_channel(
                        adam_channel::define_channel::ChannelDefinition::<()>::default(),
                    ),
                    ..owner.clone()
                },
            ] {
                assert!(
                    runtime
                        .describe_authored_tools(foreign.clone())
                        .await
                        .is_err()
                );
                assert!(
                    runtime
                        .invoke_authored_tool(
                            foreign,
                            "identity_a".into(),
                            json!({"value":"ok"}),
                            options("alice", None),
                        )
                        .await
                        .is_err()
                );
            }
            for (name, input) in [
                ("identity_a", json!({"value":17})),
                ("identity_a", json!("not-an-object")),
                ("unknown", json!({})),
                ("nonexecute", json!({})),
                ("workflow", json!({})),
                ("agent", json!({})),
            ] {
                let result = runtime
                    .invoke_authored_tool(owner.clone(), name.into(), input, options("alice", None))
                    .await
                    .unwrap();
                assert!(
                    matches!(
                        result,
                        InvokeToolResult::Failed {
                            code: InvokeToolFailureCode::InvalidInput,
                            ..
                        }
                    ),
                    "{name}: {result:?}"
                );
            }
            assert!(observations.executions.lock().unwrap().is_empty());
            {
                let policies = observations.policies.lock().unwrap();
                assert_eq!(policies.len(), 4);
                for policy in policies.iter() {
                    assert_eq!(
                        policy["auth"]["current"],
                        serde_json::to_value(principal("alice")).unwrap()
                    );
                    assert_eq!(
                        policy["auth"]["initiator"],
                        serde_json::to_value(principal("original")).unwrap()
                    );
                }
            }
            assert_eq!(
                runtime
                    .invoke_authored_tool(
                        owner,
                        "auth_required".into(),
                        json!({"value":"ok"}),
                        options("alice", None)
                    )
                    .await
                    .unwrap(),
                InvokeToolResult::Rejected(InvokeToolRejection::AuthorizationRequired {
                    connections: vec!["fixture-account".into()]
                })
            );
            assert_eq!(observations.executions.lock().unwrap().len(), 1);
            assert_eq!(observations.model_resolutions.load(Ordering::SeqCst), 0);
            assert_eq!(observations.sandbox_opens.load(Ordering::SeqCst), 0);
            assert!(
                store
                    .list_runs(ListRunsParams::default())
                    .await
                    .unwrap()
                    .data
                    .is_empty()
            );
        },
    )
    .await;
}

#[tokio::test]
async fn standalone_native_required_is_noninteractive_and_has_no_execution_clearance() {
    let observations = Arc::new(Observations::default());
    with_bundled_compiled_artifacts(
        artifacts(observations.clone()),
        Some("standalone-required"),
        async {
            let (runtime, store) = runtime();
            let result = runtime
                .invoke_authored_tool(
                    owner().await,
                    "requires_token".into(),
                    json!({"value":"checked"}),
                    options("original", None),
                )
                .await
                .unwrap();
            assert_eq!(
                result,
                InvokeToolResult::Rejected(InvokeToolRejection::AuthorizationRequired {
                    connections: vec!["requires_token__inline_auth".into()]
                })
            );
            assert_eq!(observations.sign_in_starts.load(Ordering::SeqCst), 0);
            assert!(observations.executions.lock().unwrap().is_empty());
            assert_eq!(observations.model_resolutions.load(Ordering::SeqCst), 0);
            assert_eq!(observations.sandbox_opens.load(Ordering::SeqCst), 0);
            assert!(
                store
                    .list_runs(ListRunsParams::default())
                    .await
                    .unwrap()
                    .data
                    .is_empty()
            );
        },
    )
    .await;
}
