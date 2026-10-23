use serde::{Deserialize, Serialize};

#[derive(Clone)]
pub struct NotionAdapterConfig {
    pub token: String,
    pub verification_token: String,
    pub api_url: Option<String>,
    pub user_name: String,
}

#[derive(Debug, thiserror::Error)]
pub enum NotionError {
    #[error("Notion adapter configuration is invalid")]
    Configuration,
    #[error("Notion thread or entity ID is invalid")]
    InvalidId,
    #[error("{0}")]
    Validation(&'static str),
    #[error("Notion API request failed with status {0}")]
    Api(u16),
    #[error("Notion API rate limit exceeded")]
    RateLimited,
    #[error("Only comments created by this Notion connection can be edited or deleted")]
    ConnectionOwnership,
    #[error("Notion API transport failed")]
    Transport,
    #[error("Notion response is invalid")]
    Response,
    #[error("Notion adapter has not been initialized")]
    NotInitialized,
}

pub(crate) fn chat_error(error: NotionError) -> adam_chat_adapter::ChatAdapterError {
    adam_chat_adapter::ChatAdapterError::Other(Box::new(error))
}

pub fn normalize_uuid(value: &str) -> Result<String, NotionError> {
    let compact: String = value
        .chars()
        .filter(|character| *character != '-')
        .collect();
    if compact.len() != 32 || !compact.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(NotionError::InvalidId);
    }
    let compact = compact.to_ascii_lowercase();
    Ok(format!(
        "{}-{}-{}-{}-{}",
        &compact[..8],
        &compact[8..12],
        &compact[12..16],
        &compact[16..20],
        &compact[20..]
    ))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotionThreadId {
    pub page_id: String,
    pub discussion_id: Option<String>,
    pub block_id: Option<String>,
}

impl NotionThreadId {
    pub fn parse(value: &str) -> Result<Self, NotionError> {
        let parts: Vec<_> = value.split(':').collect();
        let (page, discussion, block) = match parts.as_slice() {
            ["notion", page] => (*page, None, None),
            ["notion", page, discussion] => (*page, Some(*discussion), None),
            ["notion", page, "block", block] => (*page, None, Some(*block)),
            _ => return Err(NotionError::InvalidId),
        };
        Ok(Self {
            page_id: normalize_uuid(page)?,
            discussion_id: discussion.map(normalize_uuid).transpose()?,
            block_id: block.map(normalize_uuid).transpose()?,
        })
    }
    pub fn encode(&self) -> Result<String, NotionError> {
        let channel = format!("notion:{}", normalize_uuid(&self.page_id)?);
        if let Some(discussion) = &self.discussion_id {
            return Ok(format!("{channel}:{}", normalize_uuid(discussion)?));
        }
        if let Some(block) = &self.block_id {
            return Ok(format!("{channel}:block:{}", normalize_uuid(block)?));
        }
        Ok(channel)
    }
    pub fn channel_id(&self) -> Result<String, NotionError> {
        Ok(format!("notion:{}", normalize_uuid(&self.page_id)?))
    }
}
