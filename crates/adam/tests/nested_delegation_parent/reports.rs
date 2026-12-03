use super::*;

pub(super) fn report_tool(observations: Observations, background: bool) -> ToolDefinition {
    workflow_tool(
        if background {
            "workflow//nested-parent//background-report"
        } else {
            REPORT
        },
        Arc::new(move |input, ctx| {
            let observations = observations.clone();
            Box::pin(async move {
                let label = input["label"].as_str().expect("report label").to_string();
                let progress = ctx.create_webhook(WebhookOptions::default())?;
                progress.get_conflict().await?;
                let finish = ctx.create_webhook(WebhookOptions::default())?;
                finish.get_conflict().await?;
                {
                    let mut gates = observations.gates.lock().unwrap();
                    gates.insert(format!("{label}:progress"), progress.token().into());
                    gates.insert(format!("{label}:finish"), finish.token().into());
                }
                let updates = futures::stream::unfold(
                    (0, label, progress, finish, ctx, observations),
                    |(index, label, progress, finish, ctx, observations)| async move {
                        let abort = ctx.abort();
                        let gate = if index == 0 { &progress } else { &finish };
                        if index > 1 {
                            return None;
                        }
                        let request = tokio::select! {
                            request = gate.next() => request,
                            _ = abort.cancelled() => return None,
                        };
                        let update = request.map(|_| {
                            if index == 1 {
                                observations.report_finished.lock().unwrap().push(label.clone());
                            }
                            json!({"ownedReport":label,"phase":if index == 0 {"progress"} else {"final"}})
                        });
                        Some((
                            update,
                            (index + 1, label, progress, finish, ctx, observations),
                        ))
                    },
                );
                Ok(ToolOutcome::Stream(Box::pin(updates)))
            })
        }),
        background,
    )
}

fn report_model(observations: Observations) -> MockModel {
    MockModel::respond(move |request| {
        let context = adam_context::current_context().expect("native report model context");
        let session = context
            .lock()
            .get_cloned(&adam_context::keys::SESSION_ID_KEY)
            .unwrap();
        let (auth, initiator) = {
            let context = context.lock();
            (
                context.get_cloned(&adam_context::keys::AUTH_KEY).flatten(),
                context
                    .get_cloned(&adam_context::keys::INITIATOR_AUTH_KEY)
                    .flatten(),
            )
        };
        let control = request
            .user_messages
            .iter()
            .rev()
            .flat_map(|message| message.lines().rev())
            .find(|line| {
                line.starts_with("REPORT LATER")
                    || line.starts_with("CHILD REPORT ")
                    || line.starts_with("PARENT REPORT ")
            })
            .expect("native authored report control line");
        observations.report_models.lock().unwrap().push(json!({
            "session":session,"auth":auth,"initiator":initiator,"last":request.last_user_message,"control":control,
            "results":request.tool_results.iter().map(|result| json!({"id":result.id,"output":result.output})).collect::<Vec<_>>()
        }));
        let last = control;
        if last.starts_with("REPORT LATER") {
            return response("REPORT_LATER_USABLE", &[], 0);
        }
        if last.starts_with("CHILD REPORT ") {
            let label = last.strip_prefix("CHILD REPORT ").unwrap();
            if request
                .tool_results
                .iter()
                .any(|result| result.id == format!("report-{label}"))
            {
                return response("REPORT_FINAL_ACKNOWLEDGED", &[], 0);
            }
            return MockModelResponse {
                tool_calls: vec![MockModelToolCall {
                    name: if label.starts_with("background") {
                        "background_report"
                    } else {
                        "report"
                    }
                    .into(),
                    input: Some(json!({"label":label})),
                    id: Some(format!("report-{label}")),
                }],
                ..response("", &[], 0)
            };
        }
        if request
            .tool_results
            .iter()
            .any(|result| result.id == "outer-delegate")
        {
            return response("PARENT_FINAL", &[], 0);
        }
        let command = last
            .strip_prefix("PARENT REPORT ")
            .expect("report parent command");
        MockModelResponse {
            tool_calls: vec![MockModelToolCall {
                name: "delegate".into(),
                input: Some(serde_json::from_str(command).unwrap()),
                id: Some("outer-delegate".into()),
            }],
            ..response("", &[], 0)
        }
    })
}

async fn report_child(
    parent: &Fixture,
    owner: &Fixture,
    observed: &Observations,
    target: &str,
    label: &str,
) -> (String, String) {
    let parent_id = parent.start_report(target, label).await;
    let called = parent.wait_event(&parent_id, "subagent.called", 0).await;
    let child = called["data"]["childSessionId"]
        .as_str()
        .unwrap()
        .to_string();
    owner
        .wait_gates(
            observed,
            &[&format!("{label}:progress"), &format!("{label}:finish")],
        )
        .await;
    assert!(
        owner.engine.store().get_run(&child).await.is_ok(),
        "actual child exists in its owning engine"
    );
    if target == "remote" {
        assert!(
            parent.engine.store().get_run(&child).await.is_err(),
            "a parent callback is not ownership of the peer's child"
        );
    }
    (parent_id, child)
}

async fn owned_report_case(
    parent: &Fixture,
    owner: &Fixture,
    observed: &Observations,
    target: &str,
    label: &str,
) -> String {
    let (parent_id, child) = report_child(parent, owner, observed, target, label).await;
    finish_owned_report_case(parent, owner, observed, &parent_id, &child, label).await;
    child
}

async fn finish_owned_report_case(
    parent: &Fixture,
    owner: &Fixture,
    observed: &Observations,
    parent_id: &str,
    child: &str,
    label: &str,
) {
    let before = owner.events(child).await.len();
    owner
        .release(observed, &format!("{label}:progress"), Value::Null)
        .await;
    let event = owner.wait_event(child, "action.partial", before).await;
    if label.starts_with("failed") {
        owner.wait_failed_report(child).await;
        assert!(
            !owner
                .events(child)
                .await
                .iter()
                .any(|event| event["type"] == "turn.cancelled"),
            "a handler that throws cannot apply its own cancellation request"
        );
    } else if label.starts_with("cancel") {
        let cancelled = owner.wait_event(child, "turn.cancelled", before).await;
        assert_eq!(cancelled["data"]["turnId"], event["data"]["turnId"]);
        owner.wait_event(child, "session.waiting", before).await;
        owner.assert_report_owner(child, &event, observed).await;
        let hooks = observed.report_hooks.lock().unwrap().clone();
        let report_hooks = hooks
            .iter()
            .filter(|hook| hook["session"] == child && hook["event"] == event)
            .collect::<Vec<_>>();
        assert_eq!(
            report_hooks.len(),
            2,
            "successful cancellation preserves subscriber fanout"
        );
        assert_eq!(report_hooks[0]["subscriber"], "owner");
        assert_eq!(report_hooks[0]["cancel"], "accepted");
        assert_eq!(report_hooks[1]["subscriber"], "observer");
        // The actual late producer is released if its ordinary cancellation cleanup left
        // the hook open. A refused stale hook is not manufactured into an acknowledgement.
        let token = observed.gates.lock().unwrap()[&format!("{label}:finish")].clone();
        let late = owner
            .engine
            .resume_hook(
                &token,
                json!({"method":"POST","url":"https://fixture.invalid/release","body":"null"}),
            )
            .await;
        match late {
            Ok(_)
            | Err(
                adam_workflow::WorldError::HookNotFound(_)
                | adam_workflow::WorldError::RunExpired(_),
            ) => {}
            Err(error) => panic!("unexpected late producer failure: {error}"),
        }
        owner.quiet().await;
        assert!(
            !observed
                .report_finished
                .lock()
                .unwrap()
                .contains(&label.to_string())
        );
    } else {
        owner.assert_report_owner(child, &event, observed).await;
        if label.starts_with("late") {
            let contexts = observed.late_hooks.lock().unwrap().clone();
            assert_eq!(contexts.len(), 1);
            assert!(
                matches!(
                    contexts[0].cancel(),
                    Err(adam_definitions::hook::HookCancelError::Closed)
                ),
                "settled handler cannot cancel even the still-live original owner"
            );
        }
        owner
            .release(observed, &format!("{label}:finish"), Value::Null)
            .await;
        owner.wait_event(child, "session.waiting", before).await;
        assert!(
            observed
                .report_finished
                .lock()
                .unwrap()
                .contains(&label.to_string())
        );
    }
    owner.quiet().await;
    assert!(
        !parent
            .events(parent_id)
            .await
            .iter()
            .any(|event| event["type"] == "action.partial"),
        "native child reports do not mint a parent-owned report publication"
    );
    assert!(
        !observed
            .report_hooks
            .lock()
            .unwrap()
            .iter()
            .any(|hook| hook["session"] == parent_id)
    );
    if !label.starts_with("failed") {
        parent.wait_event(parent_id, "turn.completed", 0).await;
        let after = owner.events(child).await.len();
        if label.starts_with("late") {
            let next_label = format!("plain-after-{label}");
            owner
                .runtime
                .dispatch_session(
                    child,
                    SessionCommand::Send(adam_protocol::SendCommand {
                        payload: adam_protocol::DeliverPayload {
                            message: Some(UserContent::text(format!("CHILD REPORT {next_label}"))),
                            ..Default::default()
                        },
                        ..Default::default()
                    }),
                )
                .await
                .unwrap();
            owner
                .wait_gates(
                    observed,
                    &[
                        &format!("{next_label}:progress"),
                        &format!("{next_label}:finish"),
                    ],
                )
                .await;
            for context in observed.late_hooks.lock().unwrap().iter() {
                assert!(
                    matches!(
                        context.cancel(),
                        Err(adam_definitions::hook::HookCancelError::Closed)
                    ),
                    "old callback cannot cancel the actual later owner"
                );
            }
            owner
                .release(observed, &format!("{next_label}:progress"), Value::Null)
                .await;
            owner.wait_event(child, "action.partial", after).await;
            owner
                .release(observed, &format!("{next_label}:finish"), Value::Null)
                .await;
            owner.wait_event(child, "session.waiting", after).await;
            assert!(
                !owner
                    .events(child)
                    .await
                    .into_iter()
                    .skip(after)
                    .any(|event| event["type"] == "turn.cancelled")
            );
        }
        let later = owner.events(child).await.len();
        owner.send_report_later(child).await;
        owner.wait_event(child, "turn.completed", later).await;
        let models = observed.report_models.lock().unwrap().clone();
        assert!(
            models
                .iter()
                .any(|request| request["session"] == child && request["control"] == "REPORT LATER")
        );
        if label.starts_with("cancel") {
            assert!(
                !models
                    .iter()
                    .filter(|request| request["session"] == child)
                    .flat_map(|request| request["results"].as_array().unwrap())
                    .any(|result| result["output"].to_string().contains(label)),
                "cancelled report result never reaches a later model turn"
            );
        }
    }
}

async fn owned_background_report(
    parent: &Fixture,
    owner: &Fixture,
    observed: &Observations,
    target: &str,
) {
    let label = format!("background-{target}");
    let (_parent, child) = report_child(parent, owner, observed, target, &label).await;
    owner.wait_event(&child, "session.waiting", 0).await;
    let before = owner.events(&child).await.len();
    // This child still holds its original delegated task while background work runs.
    // Use that native caller's recorded binding for a legitimate follow-up to the task.
    let steps = owner.engine.store().list_steps(&child).await.unwrap();
    let caller = steps
        .iter()
        .find(|step| step.step_name == "resolveInitialTurnCaller")
        .and_then(|step| step.output.as_ref())
        .map(|output| serde_json::from_value::<adam_protocol::TurnCaller>(output["ok"].clone()))
        .expect("actual delegated caller resolution")
        .unwrap();
    owner
        .runtime
        .dispatch_session(
            &child,
            SessionCommand::Send(adam_protocol::SendCommand {
                payload: adam_protocol::DeliverPayload {
                    message: Some(UserContent::text("CHILD REPORT plain-held")),
                    ..Default::default()
                },
                auth: Some(Some(Fixture::report_auth())),
                caller: Some(caller),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    owner
        .wait_gates(observed, &["plain-held:progress", "plain-held:finish"])
        .await;
    let foreground = owner
        .events(&child)
        .await
        .into_iter()
        .skip(before)
        .find(|event| event["type"] == "turn.started")
        .expect("actual later foreground turn");
    owner
        .release(observed, &format!("{label}:progress"), Value::Null)
        .await;
    owner.wait_report_delivered(&child, &label).await;
    assert!(
        !observed
            .report_hooks
            .lock()
            .unwrap()
            .iter()
            .any(|hook| hook["event"]["data"]["result"]["output"]["ownedReport"] == label),
        "task progress does not publish cancellable Session ActionPartial"
    );
    assert!(
        !owner
            .events(&child)
            .await
            .iter()
            .any(|event| event["type"] == "turn.cancelled"
                && event["data"]["turnId"] == foreground["data"]["turnId"])
    );
    owner
        .release(observed, &format!("{label}:finish"), Value::Null)
        .await;
    owner
        .release(observed, "plain-held:progress", Value::Null)
        .await;
    let report = owner.wait_event(&child, "action.partial", before).await;
    assert_eq!(
        report["data"]["result"]["output"]["ownedReport"],
        "plain-held"
    );
    owner
        .release(observed, "plain-held:finish", Value::Null)
        .await;
    owner.wait_event(&child, "session.waiting", before).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delegated_reports_keep_original_child_cancellation_owner_and_cold_decision() {
    let _globals = GLOBALS.lock().await;
    let directory = report_fixture_directory();
    let path = directory.path().join("owned-report.sqlite");
    let observed = Observations::default();
    authored::install_reports(observed.clone(), None).await;
    let model = report_model(observed.clone());
    let fixture = Fixture::open_report(&path, model.clone(), None, true, None).await;
    let child = owned_report_case(&fixture, &fixture, &observed, "local", "cancel-local").await;
    owned_report_case(&fixture, &fixture, &observed, "local", "late-local").await;
    owned_background_report(&fixture, &fixture, &observed, "local").await;
    let hooks = observed.report_hooks.lock().unwrap().clone();
    let steps = fixture.engine.store().list_steps(&child).await.unwrap();
    fixture.close().await;
    let reopened = Fixture::open_report(&path, model, None, true, None).await;
    let after = reopened.events(&child).await.len();
    reopened.send_report_later(&child).await;
    reopened.wait_event(&child, "turn.completed", after).await;
    assert_eq!(
        *observed.report_hooks.lock().unwrap(),
        hooks,
        "cold completed report adoption does not rerun hooks"
    );
    let adopted = reopened.engine.store().list_steps(&child).await.unwrap();
    for old in steps
        .iter()
        .filter(|step| step.step_name == "emitWorkflowToolRunReport")
    {
        let new = adopted
            .iter()
            .find(|step| step.step_id == old.step_id)
            .unwrap();
        assert_eq!(new.output, old.output);
        assert_eq!(new.attempt, old.attempt);
    }
    reopened.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_delegated_report_cold_reopen_keeps_the_original_native_owner() {
    let _globals = GLOBALS.lock().await;
    let directory = report_fixture_directory();
    let path = directory.path().join("pending-owned-report.sqlite");
    let observed = Observations::default();
    authored::install_reports(observed.clone(), None).await;
    let model = report_model(observed.clone());
    let fixture = Fixture::open_report(&path, model.clone(), None, true, None).await;
    let label = "cancel-cold-held";
    let (parent, child) = report_child(&fixture, &fixture, &observed, "local", label).await;
    let started = fixture
        .events(&child)
        .await
        .into_iter()
        .find(|event| event["type"] == "turn.started")
        .unwrap();
    let progress = observed.gates.lock().unwrap()[&format!("{label}:progress")].clone();
    assert!(observed.report_hooks.lock().unwrap().is_empty());
    let calls = model.calls().len();
    fixture.close().await;
    let reopened = Fixture::open_report(&path, model.clone(), None, true, None).await;
    assert_eq!(
        observed.gates.lock().unwrap()[&format!("{label}:progress")],
        progress,
        "restore uses the original recorded webhook"
    );
    finish_owned_report_case(&reopened, &reopened, &observed, &parent, &child, label).await;
    let events = reopened.events(&child).await;
    let report = events
        .iter()
        .find(|event| event["type"] == "action.partial")
        .unwrap();
    assert_eq!(report["data"]["turnId"], started["data"]["turnId"]);
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "action.partial")
            .count(),
        1
    );
    assert_eq!(
        model.calls().len(),
        calls + 2,
        "only parent final and genuine later child input run after cold cancellation"
    );
    reopened.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delegated_report_hook_failure_and_lost_write_ack_do_not_authorize_results() {
    let _globals = GLOBALS.lock().await;
    for mode in [
        None,
        Some(adam_workflow::testing::ChaosMode::BeforeCommit),
        Some(adam_workflow::testing::ChaosMode::AfterCommit),
    ] {
        let directory = report_fixture_directory();
        let observed = Observations::default();
        authored::install_reports(observed.clone(), None).await;
        let path = directory.path().join("failed-report.sqlite");
        let fixture =
            Fixture::open_report(&path, report_model(observed.clone()), None, true, mode).await;
        let label = if mode.is_none() {
            "failed-local"
        } else {
            "plain-write-fault"
        };
        let child = if mode.is_none() {
            owned_report_case(&fixture, &fixture, &observed, "local", label).await
        } else {
            let (_, child) = report_child(&fixture, &fixture, &observed, "local", label).await;
            fixture
                .release(&observed, &format!("{label}:progress"), Value::Null)
                .await;
            fixture.wait_failed_report(&child).await;
            assert_eq!(fixture.report_fault.as_ref().unwrap().failures(), 1);
            let reports = fixture
                .events(&child)
                .await
                .into_iter()
                .filter(|event| event["type"] == "action.partial")
                .count();
            assert_eq!(
                reports,
                usize::from(mode == Some(adam_workflow::testing::ChaosMode::AfterCommit)),
                "lost physical append ACK does not imply rollback"
            );
            assert!(
                observed.report_hooks.lock().unwrap().is_empty(),
                "unacknowledged report cannot enter authored callbacks"
            );
            child
        };
        assert!(observed.report_finished.lock().unwrap().is_empty());
        assert!(
            !observed
                .report_models
                .lock()
                .unwrap()
                .iter()
                .any(|request| request["results"].to_string().contains("ownedReport"))
        );
        let hooks = observed.report_hooks.lock().unwrap().clone();
        let steps = fixture.engine.store().list_steps(&child).await.unwrap();
        fixture.close().await;
        let reopened =
            Fixture::open_report(&path, report_model(observed.clone()), None, true, None).await;
        reopened.quiet().await;
        assert_eq!(
            *observed.report_hooks.lock().unwrap(),
            hooks,
            "cold failed/unknown publication cannot rerun callbacks"
        );
        let current = reopened.engine.store().list_steps(&child).await.unwrap();
        for old in steps
            .iter()
            .filter(|step| step.step_name == "emitWorkflowToolRunReport")
        {
            let new = current
                .iter()
                .find(|step| step.step_id == old.step_id)
                .unwrap();
            assert_eq!(new.output, old.output);
            assert_eq!(new.attempt, old.attempt);
        }
        assert!(
            !observed
                .report_models
                .lock()
                .unwrap()
                .iter()
                .any(|request| request["results"].to_string().contains("ownedReport"))
        );
        reopened.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[expect(
    clippy::disallowed_methods,
    reason = "isolated actual native remote report fixture"
)]
#[ignore = "flaky under release-build load: its owned report child process fails (FAILED, panic text not kept) in 2 of the last 6 Foundry release builds (278f79bd, 0e6b3f36), and its binary failed in c9d832a5; passes locally. Re-enable once fixed; tracked on the adam test-fixes thread."]
async fn native_unversioned_remote_reports_cancel_only_the_actual_peer_owner() {
    let directory = report_fixture_directory();
    let output = tokio::time::timeout(
        Duration::from_secs(90),
        tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "reports::owned_remote_report_process",
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env_clear()
            // The child runs the same unoptimised futures and needs the same thread stack.
            .envs(std::env::var_os("RUST_MIN_STACK").map(|value| ("RUST_MIN_STACK", value)))
            .env("ADAM_OWNED_REPORT_CHILD", "1")
            .env("ADAM_DEV", "1")
            .env("TMPDIR", directory.path())
            .envs(
                std::env::var_os("ADAM_OWNED_REPORT_DIAGNOSTIC_OUTPUT")
                    .map(|value| ("ADAM_OWNED_REPORT_DIAGNOSTIC_OUTPUT", value)),
            )
            .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|value| ("LLVM_PROFILE_FILE", value)))
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    retain_peer_diagnostic_markers(&output);
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "isolated native-unversioned remote report proof"]
#[expect(
    clippy::disallowed_methods,
    reason = "native report subprocess sentinel"
)]
async fn owned_remote_report_process() {
    assert_eq!(std::env::var("ADAM_OWNED_REPORT_CHILD").unwrap(), "1");
    let _globals = GLOBALS.lock().await;
    let directory = report_fixture_directory();
    let parent_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let parent_origin = format!("http://{}", parent_listener.local_addr().unwrap());
    let peer_origin = format!("http://{}", peer_listener.local_addr().unwrap());
    let observed = Observations::default();
    authored::install_reports(observed.clone(), Some(&peer_origin)).await;
    let model = report_model(observed.clone());
    let parent = Fixture::open_report(
        &directory.path().join("parent.sqlite"),
        model.clone(),
        Some(&parent_origin),
        true,
        None,
    )
    .await;
    let peer = Fixture::open_report(
        &directory.path().join("peer.sqlite"),
        model,
        None,
        false,
        None,
    )
    .await;
    let parent_host =
        http_host::HttpHost::start(parent_listener, &parent, Default::default()).await;
    let peer_host = http_host::HttpHost::start(peer_listener, &peer, Default::default()).await;
    owned_report_case(&parent, &peer, &observed, "remote", "cancel-remote").await;
    owned_report_case(&parent, &peer, &observed, "remote", "late-remote").await;
    owned_background_report(&parent, &peer, &observed, "remote").await;
    parent_host.close().await;
    peer_host.close().await;
    peer.close().await;
    parent.close().await;
}
