use serde::{Deserialize, Serialize};

#[derive(Clone)]
pub struct LinearAdapterConfig {
    pub token: String,
    pub webhook_secret: String,
    pub api_url: Option<String>,
    pub user_name: String,
}

#[derive(Debug, thiserror::Error)]
pub enum LinearError {
    #[error("Linear adapter configuration is invalid")]
    Configuration,
    #[error("Linear thread or entity ID is invalid")]
    InvalidId,
    #[error("{0}")]
    Validation(&'static str),
    #[error("Linear API request failed with status {0}")]
    Api(u16),
    #[error("Linear API rate limit exceeded")]
    RateLimited,
    #[error("Linear entity was not found")]
    NotFound,
    #[error("Linear GraphQL operation failed")]
    Graphql,
    #[error("Linear API transport failed")]
    Transport,
    #[error("Linear response is invalid")]
    Response,
    #[error("Linear adapter has not been initialized")]
    NotInitialized,
    #[error("Linear agent-session messages are append-only")]
    AppendOnly,
}

pub(crate) fn chat_error(error: LinearError) -> adam_chat_adapter::ChatAdapterError {
    adam_chat_adapter::ChatAdapterError::Other(Box::new(error))
}

pub(crate) fn entity_id(value: &str) -> Result<&str, LinearError> {
    if value.is_empty()
        || value.len() > 256
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err(LinearError::InvalidId);
    }
    Ok(value)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinearThreadId {
    pub issue_id: String,
    pub comment_id: Option<String>,
    pub session_id: Option<String>,
}

impl LinearThreadId {
    pub fn parse(value: &str) -> Result<Self, LinearError> {
        let parts: Vec<_> = value.split(':').collect();
        let (issue, comment, session) = match parts.as_slice() {
            ["linear", issue] => (*issue, None, None),
            ["linear", issue, "c", comment] => (*issue, Some(*comment), None),
            ["linear", issue, "s", session] => (*issue, None, Some(*session)),
            ["linear", issue, "c", comment, "s", session] => {
                (*issue, Some(*comment), Some(*session))
            }
            _ => return Err(LinearError::InvalidId),
        };
        entity_id(issue)?;
        if let Some(id) = comment {
            entity_id(id)?;
        }
        if let Some(id) = session {
            entity_id(id)?;
        }
        Ok(Self {
            issue_id: issue.into(),
            comment_id: comment.map(str::to_string),
            session_id: session.map(str::to_string),
        })
    }

    pub fn encode(&self) -> Result<String, LinearError> {
        let mut id = format!("linear:{}", self.issue_id);
        if let Some(comment) = &self.comment_id {
            id.push_str(&format!(":c:{comment}"));
        }
        if let Some(session) = &self.session_id {
            id.push_str(&format!(":s:{session}"));
        }
        Self::parse(&id)?;
        Ok(id)
    }

    pub fn channel_id(&self) -> String {
        format!("linear:{}", self.issue_id.to_ascii_lowercase())
    }
}
