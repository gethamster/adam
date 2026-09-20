//! `tasks/task-inbox-token.ts`.

/// Reads the non-secret task id embedded in a private task inbox token.
///
/// Matches `^task:(task_[^:]+):[a-f0-9]{32}$`.
pub fn read_task_id_from_inbox_token(token: &str) -> Option<&str> {
    let rest = token.strip_prefix("task:")?;
    let (task_id, digest) = rest.split_once(':')?;
    if !task_id.starts_with("task_") || task_id.len() == "task_".len() {
        return None;
    }
    if digest.len() != 32
        || !digest
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return None;
    }
    Some(task_id)
}
