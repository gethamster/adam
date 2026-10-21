use serde::{Deserialize, Serialize};
use std::fmt;

use crate::GitLabError;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NoteableType {
    MergeRequest,
    Issue,
}

/// Durable, provider-scoped discussion address. Only validated numeric IDs and lowercase
/// hexadecimal discussion IDs may enter an API path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GitLabThreadId {
    pub project_id: u64,
    pub noteable_type: NoteableType,
    pub noteable_iid: u64,
    pub discussion_id: Option<String>,
}

impl GitLabThreadId {
    pub fn parse(value: &str) -> Result<Self, GitLabError> {
        let parts: Vec<_> = value.split(':').collect();
        if !matches!(parts.len(), 4 | 5) || parts[0] != "gitlab" {
            return Err(GitLabError::InvalidThread);
        }
        let noteable_type = match parts[2] {
            "mr" => NoteableType::MergeRequest,
            "issue" => NoteableType::Issue,
            _ => return Err(GitLabError::InvalidThread),
        };
        let discussion_id = parts.get(4).map(|s| s.to_string());
        if discussion_id.as_ref().is_some_and(|id| {
            id.is_empty()
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        }) {
            return Err(GitLabError::InvalidThread);
        }
        let positive = |s: &str| -> Result<u64, GitLabError> {
            if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
                return Err(GitLabError::InvalidThread);
            }
            s.parse::<u64>()
                .ok()
                .filter(|id| (1..=9_007_199_254_740_991).contains(id))
                .ok_or(GitLabError::InvalidThread)
        };
        Ok(Self {
            project_id: positive(parts[1])?,
            noteable_type,
            noteable_iid: positive(parts[3])?,
            discussion_id,
        })
    }

    pub(crate) fn path(&self) -> String {
        let kind = match self.noteable_type {
            NoteableType::MergeRequest => "merge_requests",
            NoteableType::Issue => "issues",
        };
        format!("projects/{}/{kind}/{}", self.project_id, self.noteable_iid)
    }

    pub(crate) fn notes_path(&self) -> String {
        self.discussion_id.as_ref().map_or_else(
            || format!("{}/notes", self.path()),
            |id| format!("{}/discussions/{id}/notes", self.path()),
        )
    }

    pub(crate) fn note_path(&self, id: &str) -> Result<String, GitLabError> {
        if id.is_empty() || !id.bytes().all(|b| b.is_ascii_digit()) {
            return Err(GitLabError::InvalidNote);
        }
        // Individual note operations (including award_emoji) use the parent note endpoint,
        // even when the durable thread address also identifies a discussion.
        Ok(format!("{}/notes/{id}", self.path()))
    }
}

impl fmt::Display for GitLabThreadId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match self.noteable_type {
            NoteableType::MergeRequest => "mr",
            NoteableType::Issue => "issue",
        };
        write!(f, "gitlab:{}:{kind}:{}", self.project_id, self.noteable_iid)?;
        if let Some(id) = &self.discussion_id {
            write!(f, ":{id}")?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitLabSubject {
    pub id: String,
    pub title: String,
    pub description: String,
    pub url: String,
    pub raw: serde_json::Value,
}
