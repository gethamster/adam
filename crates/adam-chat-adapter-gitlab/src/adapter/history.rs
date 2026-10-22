//! Directional history preserves the common Chat backward-history contract.
use super::*;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum GitLabHistoryDirection {
    #[default]
    Backward,
    Forward,
}
#[derive(Clone, Debug, Default)]
pub struct GitLabFetchOptions {
    pub limit: Option<u32>,
    pub cursor: Option<String>,
    pub direction: GitLabHistoryDirection,
}

impl GitLabAdapter {
    pub async fn fetch_history(
        &self,
        thread_id: &str,
        options: GitLabFetchOptions,
    ) -> ChatResult<FetchResult> {
        let thread = GitLabThreadId::parse(thread_id).map_err(chat_error)?;
        self.fetch_subject(thread_id).await.map_err(chat_error)?;
        let limit = options.limit.unwrap_or(100).max(1) as usize;
        let (notes, cursor) = if let Some(discussion) = &thread.discussion_id {
            let result = self
                .request(
                    Method::GET,
                    &format!("{}/discussions/{discussion}", thread.path()),
                    None,
                )
                .await
                .map_err(chat_error)?;
            (
                result["notes"]
                    .as_array()
                    .cloned()
                    .ok_or_else(|| chat_error(GitLabError::InvalidResponse))?,
                None,
            )
        } else {
            let page = options
                .cursor
                .as_deref()
                .filter(|page| valid_page(page))
                .unwrap_or("1");
            let response = self
                .response(
                    Method::GET,
                    &thread.notes_path(),
                    None,
                    &[
                        (
                            "sort",
                            if options.direction == GitLabHistoryDirection::Forward {
                                "asc"
                            } else {
                                "desc"
                            }
                            .into(),
                        ),
                        ("order_by", "created_at".into()),
                        ("per_page", limit.min(100).to_string()),
                        ("page", page.into()),
                    ],
                )
                .await
                .map_err(chat_error)?;
            let cursor = next_page(&response)?;
            (
                response
                    .json::<Vec<Value>>()
                    .await
                    .map_err(|_| chat_error(GitLabError::InvalidResponse))?,
                cursor,
            )
        };
        let mut messages = notes
            .into_iter()
            .filter(|n| n["system"] != true && n["internal"] != true && n["confidential"] != true)
            .map(|note| self.parse_message(&self.raw_message(&thread, note)))
            .collect::<ChatResult<Vec<_>>>()?;
        messages.sort_by_key(|message| message.metadata.date_sent);
        if messages.len() > limit {
            messages = match options.direction {
                GitLabHistoryDirection::Backward => messages.split_off(messages.len() - limit),
                GitLabHistoryDirection::Forward => messages.into_iter().take(limit).collect(),
            };
        }
        Ok(FetchResult {
            messages,
            next_cursor: cursor,
        })
    }
}
pub(super) fn valid_page(page: &str) -> bool {
    page.starts_with(|c: char| c.is_ascii_digit() && c != '0')
        && page.bytes().all(|b| b.is_ascii_digit())
        && page.parse::<u64>().is_ok()
}
pub(super) fn next_page(response: &reqwest::Response) -> ChatResult<Option<String>> {
    let next = response
        .headers()
        .get("x-next-page")
        .and_then(|v| v.to_str().ok())
        .filter(|v| !v.is_empty());
    if next.is_some_and(|v| !valid_page(v)) {
        return Err(chat_error(GitLabError::InvalidResponse));
    }
    Ok(next.map(str::to_string))
}
