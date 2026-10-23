use crate::{NotionAdapter, NotionError, NotionThreadId, normalize_uuid};
use serde_json::Value;
use sha2::{Digest, Sha256};

impl NotionAdapter {
    pub(crate) async fn validate_comment(
        &self,
        thread: &NotionThreadId,
        id: &str,
    ) -> Result<Value, NotionError> {
        const ERROR: &str = "Comment does not belong to this thread";
        let id = normalize_uuid(id)?;
        let comment = self
            .retrieve_comment(&id)
            .await?
            .ok_or(NotionError::Validation(ERROR))?;
        if let Some(discussion) = &thread.discussion_id
            && comment["discussion_id"]
                .as_str()
                .and_then(|id| normalize_uuid(id).ok())
                .as_ref()
                != Some(discussion)
        {
            return Err(NotionError::Validation(ERROR));
        }
        let parent = &comment["parent"];
        if let Some(block) = &thread.block_id
            && (parent["type"] != "block_id"
                || parent["block_id"]
                    .as_str()
                    .and_then(|id| normalize_uuid(id).ok())
                    .as_ref()
                    != Some(block))
        {
            return Err(NotionError::Validation(ERROR));
        }
        let page = match parent["type"].as_str() {
            Some("page_id") => parent["page_id"]
                .as_str()
                .and_then(|id| normalize_uuid(id).ok()),
            Some("block_id") => {
                let Some(block) = parent["block_id"].as_str() else {
                    return Err(NotionError::Validation(ERROR));
                };
                match self.block_page_id(block, true).await {
                    Ok(page) => Some(page),
                    Err(
                        NotionError::Api(404) | NotionError::InvalidId | NotionError::Validation(_),
                    ) => None,
                    Err(error) => return Err(error),
                }
            }
            _ => None,
        };
        if page.as_ref() != Some(&thread.page_id) {
            return Err(NotionError::Validation(ERROR));
        }
        Ok(comment)
    }

    fn cache_key(&self, block: &str) -> String {
        let context = Sha256::digest(format!("{}\0{}", self.base, self.config.token).as_bytes());
        format!("notion:block-page:{context:x}:{block}")
    }

    /// Informational ancestry lookup. Public mutations always use a fresh provider walk.
    pub async fn resolve_block_page_id(&self, block: &str) -> Result<String, NotionError> {
        self.block_page_id(block, false).await
    }

    pub(crate) async fn block_page_id(
        &self,
        block: &str,
        fresh: bool,
    ) -> Result<String, NotionError> {
        let mut block = normalize_uuid(block)?;
        let chat = self
            .chat
            .lock()
            .as_ref()
            .and_then(adam_chat_adapter::WeakChat::upgrade);
        let state = chat.map(|chat| chat.get_state());
        let mut visited = Vec::new();
        for _ in 0..20 {
            if visited.contains(&block) {
                break;
            }
            if !fresh {
                let cached = self.block_pages.lock().get(&block).cloned();
                if let Some(page) = cached {
                    return Ok(page);
                }
                if let Some(state) = &state
                    && let Some(page) = state
                        .get(&self.cache_key(&block))
                        .await
                        .map_err(|_| NotionError::Response)?
                        .and_then(|value| value.as_str().map(str::to_string))
                {
                    return normalize_uuid(&page);
                }
            }
            visited.push(block.clone());
            let value = self
                .api(http::Method::GET, &format!("/blocks/{block}"), None, &[])
                .await?;
            let parent = &value["parent"];
            match parent["type"].as_str() {
                Some("page_id") => {
                    let page =
                        normalize_uuid(parent["page_id"].as_str().ok_or(NotionError::Response)?)?;
                    for block in visited {
                        {
                            let mut mappings = self.block_pages.lock();
                            if mappings.len() >= 4096 {
                                mappings.clear();
                            }
                            mappings.insert(block.clone(), page.clone());
                        }
                        if let Some(state) = &state {
                            state
                                .set(&self.cache_key(&block), Value::String(page.clone()))
                                .await
                                .map_err(|_| NotionError::Response)?;
                        }
                    }
                    return Ok(page);
                }
                Some("block_id") => {
                    block =
                        normalize_uuid(parent["block_id"].as_str().ok_or(NotionError::Response)?)?;
                }
                _ => break,
            }
        }
        Err(NotionError::Validation(
            "Comment does not belong to this thread",
        ))
    }
}
