//! The task-owned (background) run's own side of task lifecycle notification
//! (`execution/tasks/child/*`).

pub mod notify;

pub use notify::{
    DeliverTaskInputOutcome, RemoteTaskInputDelivery, TaskActivitySubmitter,
    TaskParentNotification, deliver_task_input_responses_step, emit_task_activity_step,
    notify_task_parent, project_task_activity,
};
