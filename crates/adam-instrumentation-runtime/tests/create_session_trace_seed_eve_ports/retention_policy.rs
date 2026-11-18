//! Native initialized decision -> actual session run retention, including no-exporter cases.
use super::*;
use adam_definitions::agent::WorkflowRetention;
use adam_workflow::RunRetention;

async fn create_with_override(
    input: RunInput,
    authored: Option<WorkflowRetention>,
) -> adam_workflow::WorkflowRun {
    bundle::install_bundle().await;
    let mut artifacts = adam_runtime::runtime_session::read_bundled_compiled_artifacts().unwrap();
    let manifest = Arc::make_mut(&mut artifacts.manifest);
    manifest.node.config.experimental =
        authored.map(
            |retention| adam_compiler::manifest::CompiledAgentExperimentalDefinition {
                workflow: Some(adam_compiler::manifest::CompiledAgentWorkflowDefinition {
                    retention: Some(retention),
                    ..Default::default()
                }),
            },
        );
    adam_runtime::runtime_session::with_bundled_compiled_artifacts(
        artifacts,
        Some("retention-policy-fixture"),
        create_session(input),
    )
    .await
}

fn public_input(audience: &str) -> RunInput {
    let mut input = run_input("http", RunMode::Conversation);
    input.inherited_conversation = Some(
        serde_json::from_value(json!({
            "audience":audience,"environment":"production","mode":"conversation",
            "channel":{"kind":"channel:http"},"principalType":"anonymous"
        }))
        .unwrap(),
    );
    input
}

#[tokio::test]
async fn trusted_policy_and_explicit_overrides_select_actual_run_retention_without_exporter_dependency()
 {
    let _serial = SERIAL.lock().await;
    for prepare in [false, true] {
        for policy in ["drop", "neither", "input", "output", "both", "throw"] {
            for authored in [
                None,
                Some(WorkflowRetention::Zero),
                Some(WorkflowRetention::Default),
            ] {
                reset();
                install_runtime(
                    Arc::new(move |_| match policy {
                        "throw" => Err("owned policy fixture failure".into()),
                        "drop" => Ok(TracePolicyDecision::Drop),
                        _ => Ok(TracePolicyDecision::Emit {
                            record_inputs: matches!(policy, "input" | "both"),
                            record_outputs: matches!(policy, "output" | "both"),
                        }),
                    }),
                    prepare,
                );
                install_runtime_session_instrumentation();
                // A trusted full-capture policy can explicitly retain private sessions. It is
                // deliberately different from root workflow visibility's audience ceiling.
                let run = create_with_override(public_input("private"), authored).await;
                let expected = match authored {
                    Some(WorkflowRetention::Default) => RunRetention::Default,
                    Some(WorkflowRetention::Zero) => RunRetention::Zero,
                    None if policy == "both" => RunRetention::Default,
                    None => RunRetention::Zero,
                };
                assert_eq!(run.retention, expected, "{prepare} {policy} {authored:?}");
                let expected_attribute = if authored.is_none() && policy == "both" {
                    None
                } else {
                    Some(expected.attribute_value())
                };
                assert_eq!(
                    run.attributes.get("$retention").map(String::as_str),
                    expected_attribute
                );
            }
        }
    }
    reset();
}

#[tokio::test]
async fn local_and_forwarded_child_capture_ceilings_determine_retention() {
    let _serial = SERIAL.lock().await;
    for installed in [false, true] {
        for (inputs, outputs, flags) in [
            (true, true, 1),
            (false, true, 1),
            (true, false, 1),
            (true, true, 0),
        ] {
            for forwarded in ["none", "directional", "malformed"] {
                reset();
                if installed {
                    install_runtime(
                        Arc::new(|_| {
                            Ok(TracePolicyDecision::Emit {
                                record_inputs: true,
                                record_outputs: true,
                            })
                        }),
                        true,
                    );
                    install_runtime_session_instrumentation();
                }
                let mut input = public_input("public");
                let mut parent = json!({
                    "decision":{"action":"record","recordInputs":inputs,"recordOutputs":outputs},
                    "traceFlags":flags,"traceId":"d".repeat(32),"spanId":"c".repeat(16),
                });
                if forwarded != "none" {
                    parent["forwardedTracePolicy"] = if forwarded == "directional" {
                        json!({"ceiling":{"recordInputs":false,"recordOutputs":true},"originAudience":"public"})
                    } else {
                        JsonValue::Null
                    };
                }
                input.parent_trace_context = Some(serde_json::from_value(parent).unwrap());
                let run = create_with_override(input, None).await;
                let expected = if inputs && outputs && flags == 1 && forwarded == "none" {
                    RunRetention::Default
                } else {
                    RunRetention::Zero
                };
                assert_eq!(
                    run.retention, expected,
                    "installed={installed},inputs={inputs},outputs={outputs},flags={flags},forwarded={forwarded}"
                );
            }
        }
    }
    reset();
}

#[tokio::test]
async fn no_otel_defaults_use_the_actual_process_environment_without_global_env_mutation() {
    for environment in ["production", "development"] {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "retention_policy::no_otel_environment_probe",
                "--nocapture",
            ])
            .env("ADAM_RETENTION_ENV_PROBE", environment)
            .env("ADAM_ENV", environment)
            .env_remove("VERCEL_ENV")
            .env_remove("EVE_DEV")
            .env_remove("ADAM_DEV")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("RETENTION_ENV_PROBE_PASSED"));
    }
}

#[tokio::test]
#[ignore = "owned subprocess probe, invoked by no_otel_defaults test"]
#[allow(
    clippy::disallowed_methods,
    reason = "reads owned subprocess startup configuration outside any workflow body"
)]
async fn no_otel_environment_probe() {
    let environment = std::env::var("ADAM_RETENTION_ENV_PROBE").expect("owned process probe");
    for installed in [false, true] {
        for audience in ["public", "private", "unknown"] {
            for authored in [
                None,
                Some(WorkflowRetention::Zero),
                Some(WorkflowRetention::Default),
            ] {
                reset();
                if installed {
                    install_runtime_session_instrumentation();
                }
                let run = create_with_override(public_input(audience), authored).await;
                let expected = match authored {
                    Some(WorkflowRetention::Zero) => RunRetention::Zero,
                    Some(WorkflowRetention::Default) => RunRetention::Default,
                    None if audience == "public" || environment == "development" => {
                        RunRetention::Default
                    }
                    None => RunRetention::Zero,
                };
                assert_eq!(
                    run.retention, expected,
                    "{environment} {installed} {audience} {authored:?}"
                );
                assert!(serialized(&run).get("eve.sessionTraceSeed").is_none());
            }
        }
    }
    reset();
    println!("RETENTION_ENV_PROBE_PASSED");
}
