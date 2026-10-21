//! Subject metadata never bypasses the adapter's current parent-visibility check.
use super::*;
use adam_chat_adapter::{MessageSubject, SubjectPerson};

const MAX_SUBJECT_BYTES: usize = 1024 * 1024;

impl GitLabAdapter {
    pub(super) async fn subject_body(&self, path: &str) -> Result<Value, GitLabError> {
        let mut response = self.response(Method::GET, path, None, &[]).await?;
        if response
            .content_length()
            .is_some_and(|length| length > MAX_SUBJECT_BYTES as u64)
        {
            return Err(GitLabError::InvalidResponse);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| GitLabError::Transport)? {
            if chunk.len() > MAX_SUBJECT_BYTES.saturating_sub(bytes.len()) {
                return Err(GitLabError::InvalidResponse);
            }
            bytes.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&bytes).map_err(|_| GitLabError::InvalidResponse)
    }
}

fn public_flag(value: &Value) -> bool {
    value.is_null() || value == false
}

fn person(value: &Value) -> Option<SubjectPerson> {
    let id = value["id"]
        .as_u64()
        .filter(|id| *id > 0 && *id <= 9_007_199_254_740_991)?;
    Some(SubjectPerson {
        id: id.to_string(),
        name: value["username"].as_str()?.into(),
    })
}

pub(super) async fn lookup(
    adapter: &GitLabAdapter,
    message: &Message,
) -> ChatResult<Option<MessageSubject>> {
    // Restored normalized IDs cannot retarget contradictory raw note context.
    let parsed = adapter.parse_message(&message.raw)?;
    if parsed.id != message.id
        || parsed.thread_id != message.thread_id
        || !public_flag(&message.raw["note"]["internal"])
        || !public_flag(&message.raw["note"]["confidential"])
    {
        return Ok(None);
    }
    let thread = GitLabThreadId::parse(&message.thread_id).map_err(chat_error)?;
    // Always performs a fresh authenticated GET, including for previously cached subjects.
    let subject = adapter
        .fetch_subject(&message.thread_id)
        .await
        .map_err(chat_error)?;
    let raw = subject.raw;
    if !public_flag(&raw["confidential"])
        || raw["iid"].as_u64() != Some(thread.noteable_iid)
        || (!raw["project_id"].is_null() && raw["project_id"].as_u64() != Some(thread.project_id))
    {
        return Ok(None);
    }
    Ok(Some(MessageSubject {
        id: thread.noteable_iid.to_string(),
        kind: match thread.noteable_type {
            crate::NoteableType::Issue => "issue",
            crate::NoteableType::MergeRequest => "merge_request",
        }
        .into(),
        title: raw["title"].as_str().map(str::to_owned),
        description: raw["description"].as_str().map(str::to_owned),
        status: raw["state"].as_str().map(str::to_owned),
        url: raw["web_url"].as_str().map(str::to_owned),
        author: person(&raw["author"]),
        assignee: raw["assignees"]
            .as_array()
            .and_then(|values| values.first())
            .and_then(person),
        labels: raw["labels"].as_array().and_then(|values| {
            values
                .iter()
                .map(|value| value.as_str().map(str::to_owned))
                .collect()
        }),
        raw,
    }))
}
