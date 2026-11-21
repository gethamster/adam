//! The background owner's task activity (`createBackgroundWorkflowOwner`'s
//! `emitTaskActivityStep({ activityObserver: input.activityObserver, view })`).
//!
//! eve's `workflow-owner-background.test.ts` mocks `emitTaskActivityStep`; adam drives the real
//! owner run on an in-memory engine with a recording [`TaskActivitySubmitter`] installed. This is
//! its own test binary because the submitter seam is process-global.

#[path = "support/mod.rs"]
mod support;

use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_protocol::activity::{
    ActivityEventV1, ActivityVersion1, ActivityWorkIdentityV1, ActivityWorkKind,
};
use adam_protocol::{
    ActivityObserverConfig, ActivitySinkV1, JsonObject, SessionAuth, SessionTurn, TaskMetadata,
    TaskView, TaskViewState, WorkflowToolExecution, WorkflowToolRunOwner,
};
use adam_session::tasks::child::{
    TaskActivitySubmitter, install_task_activity_submitter, reset_task_activity_submitter,
};
use adam_session::tools::workflow::start::workflow_tool_run_workflow_id;
use adam_session::tools::workflow::{
    WorkflowToolRunInput, WorkflowToolRunSession, workflow_tool_run_workflow,
};
use adam_workflow::StartOptions;
use chrono::{DateTime, TimeZone, Utc};
use parking_lot::Mutex;

#[derive(Default)]
struct RecordingSubmitter {
    batches: Mutex<Vec<(String, Vec<ActivityEventV1>)>>,
}

impl TaskActivitySubmitter for RecordingSubmitter {
    fn now(&self) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap()
    }

    fn submit<'a>(
        &'a self,
        sink: &'a ActivitySinkV1,
        events: Vec<ActivityEventV1>,
    ) -> BoxFuture<'a, ()> {
        self.batches.lock().push((sink.url.clone(), events));
        Box::pin(async {})
    }
}

const SINK_URL: &str = "https://parent.example/eve/v1/activity/abcdefghijklmnopqrstuvwxyz123456";

fn work() -> ActivityWorkIdentityV1 {
    ActivityWorkIdentityV1 {
        extra: Default::default(),
        call_id: Some("call-1".into()),
        id: "work:task-1".into(),
        kind: ActivityWorkKind::Task,
        label: None,
        name: Some("export".into()),
        parent_id: Some("work:root".into()),
        root_session_id: "parent-session".into(),
        root_turn_id: "turn-1".into(),
        session_id: None,
        turn_id: None,
    }
}

fn owner_input(activity_observer: Option<ActivityObserverConfig>) -> WorkflowToolRunInput {
    WorkflowToolRunInput {
        channel_context: None,
        agents: Default::default(),
        call_id: "call-1".into(),
        execute_input: None,
        hook_token: "task-inbox-token".into(),
        input: JsonObject::new(),
        owner: WorkflowToolRunOwner {
            inbox: "parent-inbox".into(),
        },
        session: WorkflowToolRunSession {
            auth: SessionAuth::default(),
            id: "parent-session".into(),
            parent: None,
            turn: SessionTurn {
                id: "turn-1".into(),
                sequence: 0,
            },
        },
        step_index: 0,
        tool_name: "export".into(),
        workflow_id: "workflow//export".into(),
        execution: WorkflowToolExecution::Background,
        task_id: Some("task-1".into()),
        initial_view: Some(TaskView {
            task_id: "task-1".into(),
            metadata: TaskMetadata {
                kind: "tool".into(),
                name: "export".into(),
                extra: Default::default(),
            },
            usage: None,
            state: TaskViewState::Working,
        }),
        activity_observer,
    }
}

/// Starts the real owner run and pumps it until it parks awaiting the parent's `ready`.
async fn start_owner(run_id: &str, input: WorkflowToolRunInput) {
    let engine = support::build_engine();
    engine
        .registry()
        .register_fn(workflow_tool_run_workflow_id(), |ctx, input| {
            Box::pin(workflow_tool_run_workflow(ctx, input))
        });
    engine
        .start(
            &workflow_tool_run_workflow_id(),
            serde_json::to_value(&input).expect("serializes the input"),
            StartOptions {
                run_id: Some(run_id.to_string()),
                ..StartOptions::default()
            },
        )
        .await
        .expect("starts the owner");
    // Park, then replay: the journaled step must not submit twice.
    support::pump(&engine, run_id).await;
    support::pump(&engine, run_id).await;
}

#[tokio::test]
async fn owner_reports_work_started_once_and_nothing_without_an_identity() {
    let submitter = Arc::new(RecordingSubmitter::default());
    install_task_activity_submitter(submitter.clone());

    start_owner(
        "owner-activity",
        owner_input(Some(ActivityObserverConfig {
            sink: ActivitySinkV1 {
                url: SINK_URL.into(),
                version: ActivityVersion1,
            },
            work_identity: Some(work()),
        })),
    )
    .await;
    // An observer without a task identity (and no observer at all) emits nothing.
    start_owner(
        "owner-unidentified",
        owner_input(Some(ActivityObserverConfig {
            sink: ActivitySinkV1 {
                url: SINK_URL.into(),
                version: ActivityVersion1,
            },
            work_identity: None,
        })),
    )
    .await;
    start_owner("owner-unobserved", owner_input(None)).await;
    reset_task_activity_submitter();

    assert_eq!(
        submitter.batches.lock().clone(),
        vec![(
            SINK_URL.to_string(),
            vec![ActivityEventV1::WorkStarted {
                event_id: "work:task-1:started".into(),
                started_at: "2026-01-01T00:00:00.000Z".into(),
                work: work(),
            }],
        )]
    );
}
