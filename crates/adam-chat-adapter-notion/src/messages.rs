use crate::{NotionAdapter, NotionError, NotionThreadId, normalize_uuid};
use adam_chat_adapter::{AdapterPostableMessage, RawMessage};
use http::Method;
use serde_json::{Value, json};

fn render(message: AdapterPostableMessage) -> Result<String, NotionError> {
    match message {
        AdapterPostableMessage::Markdown { markdown } => Ok(markdown),
        AdapterPostableMessage::Card(_) => Err(NotionError::Validation(
            "Notion comment cards are not supported",
        )),
    }
}

fn markdown_chunks(text: &str) -> Vec<String> {
    let mut chunks = Vec::new();
    let mut current = String::new();
    let mut units = 0;
    for character in text.chars() {
        let width = character.len_utf16();
        if units + width > 1900 {
            chunks.push(current);
            current = String::new();
            units = 0;
        }
        current.push(character);
        units += width;
    }
    if !current.is_empty() || chunks.is_empty() {
        chunks.push(current);
    }
    chunks
}

impl NotionAdapter {
    pub(crate) async fn post(
        &self,
        id: &str,
        message: AdapterPostableMessage,
    ) -> Result<RawMessage, NotionError> {
        let thread = NotionThreadId::parse(id)?;
        let text = render(message)?;
        // Notion bounds each markdown comment. Continue subsequent chunks in the created discussion.
        let chunks = markdown_chunks(&text);
        let mut discussion = thread.discussion_id.clone();
        let mut head = None;
        for chunk in chunks {
            let mut body = json!({"markdown":chunk});
            if let Some(discussion) = &discussion {
                body["discussion_id"] = json!(discussion);
            } else if let Some(block) = &thread.block_id {
                body["parent"] = json!({"block_id":block});
            } else {
                body["parent"] = json!({"page_id":thread.page_id});
            }
            let comment = self.api(Method::POST, "/comments", Some(body), &[]).await?;
            let comment_id = normalize_uuid(comment["id"].as_str().ok_or(NotionError::Response)?)?;
            self.remember_post(&comment);
            discussion = Some(normalize_uuid(
                comment["discussion_id"]
                    .as_str()
                    .ok_or(NotionError::Response)?,
            )?);
            if head.is_none() {
                head = Some((comment_id, comment));
            }
        }
        let (id, raw) = head.ok_or(NotionError::Response)?;
        let thread = NotionThreadId {
            discussion_id: raw["discussion_id"]
                .as_str()
                .map(normalize_uuid)
                .transpose()?,
            block_id: None,
            ..thread
        };
        Ok(RawMessage {
            id,
            thread_id: thread.encode()?,
            raw,
        })
    }

    // Never exported: its target comes from a guarded public edit or this stream's own POST.
    pub(crate) async fn update_comment(
        &self,
        thread_id: &str,
        id: &str,
        message: AdapterPostableMessage,
    ) -> Result<RawMessage, NotionError> {
        NotionThreadId::parse(thread_id)?;
        let id = normalize_uuid(id)?;
        let raw = self
            .write(
                Method::PATCH,
                &id,
                Some(json!({"markdown":render(message)?})),
            )
            .await?;
        let returned_id = normalize_uuid(raw["id"].as_str().ok_or(NotionError::Response)?)?;
        Ok(RawMessage {
            id: returned_id,
            thread_id: thread_id.into(),
            raw,
        })
    }

    pub(crate) async fn delete_comment(&self, id: &str) -> Result<(), NotionError> {
        self.write(Method::DELETE, id, None).await.map(|_| ())
    }

    async fn write(
        &self,
        method: Method,
        id: &str,
        body: Option<Value>,
    ) -> Result<Value, NotionError> {
        match self
            .api(method, &format!("/comments/{id}"), body, &[])
            .await
        {
            Err(NotionError::Api(404)) => Err(NotionError::ConnectionOwnership),
            result => result,
        }
    }
}
