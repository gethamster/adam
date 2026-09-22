//! The task-owned (background) run's own side of task lifecycle notification
//! (`execution/tasks/child/*`).

pub mod notify;

pub use notify::{
    DeliverTaskInputOutcome, RemoteTaskInputDelivery, TaskActivitySubmitter,
    TaskParentNotification, activity_timestamp, deliver_task_input_responses_step,
    emit_task_activity, emit_task_activity_step, install_task_activity_submitter,
    notify_task_parent, project_task_activity, reset_task_activity_submitter, submit_activity,
    task_activity_submitter,
};
