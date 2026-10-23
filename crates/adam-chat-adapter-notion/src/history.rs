use crate::{NotionAdapter, NotionError, NotionThreadId};
use adam_chat_adapter::FetchResult;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum NotionHistoryDirection {
    Forward,
    #[default]
    Backward,
}

#[derive(Clone, Debug, Default)]
pub struct NotionHistoryOptions {
    pub limit: Option<u32>,
    pub cursor: Option<String>,
    pub direction: NotionHistoryDirection,
}

impl NotionAdapter {
    pub async fn fetch_history(
        &self,
        id: &str,
        options: NotionHistoryOptions,
    ) -> Result<FetchResult, NotionError> {
        let thread = NotionThreadId::parse(id)?;
        let limit = options.limit.unwrap_or(50);
        if !(1..=100).contains(&limit)
            || options
                .cursor
                .as_ref()
                .is_some_and(|cursor| cursor.len() > 4096)
        {
            return Err(NotionError::Validation("Notion pagination is invalid"));
        }
        if let Some(block) = &thread.block_id {
            let page = match self.block_page_id(block, true).await {
                Err(NotionError::Api(404)) => {
                    return Err(NotionError::Validation(
                        "Comment does not belong to this thread",
                    ));
                }
                result => result?,
            };
            if page != thread.page_id {
                return Err(NotionError::Validation(
                    "Comment does not belong to this thread",
                ));
            }
        }
        let mut cursor = options.cursor;
        let mut comments = Vec::new();
        let mut next_cursor = None;
        for page in 0..20 {
            let mut query = vec![
                (
                    "block_id",
                    thread
                        .block_id
                        .clone()
                        .unwrap_or_else(|| thread.page_id.clone()),
                ),
                ("page_size", limit.to_string()),
            ];
            if let Some(cursor) = cursor {
                query.push(("start_cursor", cursor));
            }
            let data = self
                .api(http::Method::GET, "/comments", None, &query)
                .await?;
            for comment in data["results"].as_array().ok_or(NotionError::Response)? {
                let discussion = comment["discussion_id"]
                    .as_str()
                    .map(crate::normalize_uuid)
                    .transpose()?;
                if thread.discussion_id.is_none() || thread.discussion_id == discussion {
                    comments.push(comment.clone());
                }
            }
            let more = data["has_more"].as_bool() == Some(true);
            cursor = data["next_cursor"].as_str().map(str::to_string);
            if options.direction == NotionHistoryDirection::Forward || page == 19 {
                if more {
                    next_cursor = cursor.clone();
                }
                break;
            }
            if !more || cursor.is_none() {
                break;
            }
        }
        let start = if options.direction == NotionHistoryDirection::Backward {
            comments.len().saturating_sub(limit as usize)
        } else {
            0
        };
        let messages = comments
            .iter()
            .skip(start)
            .take(limit as usize)
            .map(|comment| {
                let scoped = NotionThreadId {
                    discussion_id: comment["discussion_id"]
                        .as_str()
                        .map(crate::normalize_uuid)
                        .transpose()?,
                    block_id: None,
                    ..thread.clone()
                };
                self.comment_message(comment, &scoped)
                    .map_err(|_| NotionError::Response)
            })
            .collect::<Result<_, NotionError>>()?;
        Ok(FetchResult {
            messages,
            next_cursor,
        })
    }
}
