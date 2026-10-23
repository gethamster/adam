//! Native capabilities beyond the minimum ChatAdapter trait, from vercel/chat#1006.
use super::*;
use futures::StreamExt;

pub struct GitLabFile {
    pub filename: String,
    pub data: Vec<u8>,
    pub mime_type: Option<String>,
}

#[derive(Clone, Debug)]
pub struct GitLabThreadPage {
    pub threads: Vec<GitLabSubject>,
    pub next_cursor: Option<String>,
}

impl GitLabAdapter {
    /// Fetches one comment under its exact merge request or issue. Internal notes are never
    /// returned, even when the configured API token can read them.
    pub async fn fetch_note(
        &self,
        thread_id: &str,
        message_id: &str,
    ) -> Result<Option<Message>, GitLabError> {
        let thread = GitLabThreadId::parse(thread_id)?;
        let path = match thread.note_path(message_id) {
            Ok(path) => path,
            Err(GitLabError::InvalidNote) => return Ok(None),
            Err(error) => return Err(error),
        };
        self.fetch_subject(thread_id).await?;
        let note = match self.request(Method::GET, &path, None).await {
            Ok(note) => note,
            Err(GitLabError::Api(404)) => return Ok(None),
            Err(error) => return Err(error),
        };
        if note["internal"] == true || note["confidential"] == true {
            return Ok(None);
        }
        self.parse_message(&self.raw_message(&thread, note))
            .map(Some)
            .map_err(|_| GitLabError::InvalidResponse)
    }

    async fn all(&self, path: &str) -> Result<Vec<Value>, GitLabError> {
        let mut values = Vec::new();
        let mut page = 1u64;
        for _ in 0..20 {
            let response = self
                .response(
                    Method::GET,
                    path,
                    None,
                    &[("per_page", "100".into()), ("page", page.to_string())],
                )
                .await?;
            let next = response
                .headers()
                .get("x-next-page")
                .and_then(|h| h.to_str().ok())
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            values.extend(
                response
                    .json::<Vec<Value>>()
                    .await
                    .map_err(|_| GitLabError::InvalidResponse)?,
            );
            let Some(next) = next else {
                break;
            };
            page = next
                .parse::<u64>()
                .ok()
                .filter(|next| *next > page)
                .ok_or(GitLabError::InvalidResponse)?;
        }
        Ok(values)
    }

    pub(super) async fn add_note_reaction(
        &self,
        thread_id: &str,
        message_id: &str,
        reaction: &str,
    ) -> Result<(), GitLabError> {
        let thread = GitLabThreadId::parse(thread_id)?;
        let path = format!("{}/award_emoji", thread.note_path(message_id)?);
        let name = crate::emoji::award_name(reaction);
        if name.is_empty() {
            return Err(GitLabError::InvalidResponse);
        }
        match self
            .request(Method::POST, &path, Some(json!({"name":name})))
            .await
        {
            Ok(_) => Ok(()),
            Err(GitLabError::Api(404)) if self.bot_user_id().is_some() => {
                let id = self.bot_user_id().unwrap();
                if self.all(&path).await?.iter().any(|award| {
                    award["name"] == name
                        && award["user"]["id"]
                            .as_u64()
                            .is_some_and(|user| user.to_string() == id)
                }) {
                    Ok(())
                } else {
                    Err(GitLabError::Api(404))
                }
            }
            Err(error) => Err(error),
        }
    }

    pub(super) async fn remove_note_reaction(
        &self,
        thread_id: &str,
        message_id: &str,
        reaction: &str,
    ) -> Result<(), GitLabError> {
        self.ensure_identity(false).await;
        let bot = self.bot_user_id().ok_or(GitLabError::UnknownBot)?;
        let thread = GitLabThreadId::parse(thread_id)?;
        let path = format!("{}/award_emoji", thread.note_path(message_id)?);
        let name = crate::emoji::award_name(reaction);
        for award in self.all(&path).await? {
            if award["name"] == name
                && award["user"]["id"]
                    .as_u64()
                    .is_some_and(|id| id.to_string() == bot)
            {
                let id = award["id"].as_u64().ok_or(GitLabError::InvalidResponse)?;
                self.request(Method::DELETE, &format!("{path}/{id}"), None)
                    .await?;
                break;
            }
        }
        Ok(())
    }

    /// Uploads a file to the addressed project and returns the Markdown reference GitLab
    /// issues for the actual bytes. The HTTP client never forwards credentials across redirects.
    pub async fn upload_file(
        &self,
        thread_id: &str,
        file: GitLabFile,
    ) -> Result<String, GitLabError> {
        let thread = GitLabThreadId::parse(thread_id)?;
        if file.filename.is_empty() || file.filename.chars().any(char::is_control) {
            return Err(GitLabError::InvalidResponse);
        }
        let part = reqwest::multipart::Part::bytes(file.data)
            .file_name(file.filename)
            .mime_str(
                file.mime_type
                    .as_deref()
                    .unwrap_or("application/octet-stream"),
            )
            .map_err(|_| GitLabError::InvalidResponse)?;
        let upload = self
            .request_multipart(
                Method::POST,
                &format!("projects/{}/uploads", thread.project_id),
                reqwest::multipart::Form::new().part("file", part),
                &[],
            )
            .await?;
        upload["markdown"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .ok_or(GitLabError::InvalidResponse)
    }

    /// Append uploaded references in caller order and publish only after every upload succeeds.
    pub async fn post_with_files(
        &self,
        thread_id: &str,
        message: AdapterPostableMessage,
        files: Vec<GitLabFile>,
    ) -> ChatResult<RawMessage> {
        GitLabThreadId::parse(thread_id).map_err(chat_error)?;
        if files
            .iter()
            .any(|file| file.filename.is_empty() || file.filename.chars().any(char::is_control))
        {
            return Err(chat_error(GitLabError::InvalidResponse));
        }
        let body = match message {
            AdapterPostableMessage::Markdown { markdown } => markdown,
            AdapterPostableMessage::Card(card) => crate::cards::render_shared(&card.children),
        };
        let mut parts = if body.is_empty() {
            Vec::new()
        } else {
            vec![body]
        };
        for file in files {
            parts.push(
                self.upload_file(thread_id, file)
                    .await
                    .map_err(chat_error)?,
            );
        }
        self.post_message(
            thread_id,
            AdapterPostableMessage::markdown(parts.join("\n\n")),
        )
        .await
    }

    /// GitLab rejects empty placeholders: accumulate a streamed answer and post it once.
    pub async fn stream_message(
        &self,
        thread_id: &str,
        mut chunks: futures::stream::BoxStream<'_, Result<String, GitLabError>>,
    ) -> Result<RawMessage, GitLabError> {
        let mut body = String::new();
        while let Some(chunk) = chunks.next().await {
            body.push_str(&chunk?);
        }
        self.post_message(thread_id, AdapterPostableMessage::markdown(body))
            .await
            .map_err(|error| match error {
                ChatAdapterError::Other(error) => error
                    .downcast::<GitLabError>()
                    .map(|e| *e)
                    .unwrap_or(GitLabError::InvalidResponse),
                _ => GitLabError::InvalidResponse,
            })
    }

    /// Lists open merge requests with the server's continuation cursor. These are subjects,
    /// not note IDs; callers cannot accidentally edit a merge-request description as a comment.
    pub async fn list_threads(
        &self,
        project_id: u64,
        cursor: Option<&str>,
        limit: u32,
    ) -> Result<GitLabThreadPage, GitLabError> {
        GitLabThreadId::parse(&format!("gitlab:{project_id}:mr:1"))?;
        let page = cursor.unwrap_or("1");
        if page.parse::<u64>().ok().is_none_or(|p| p == 0)
            || !page.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(GitLabError::InvalidThread);
        }
        let response = self
            .response(
                Method::GET,
                &format!("projects/{project_id}/merge_requests"),
                None,
                &[
                    ("state", "opened".into()),
                    ("order_by", "updated_at".into()),
                    ("sort", "desc".into()),
                    ("per_page", limit.clamp(1, 100).to_string()),
                    ("page", page.into()),
                ],
            )
            .await?;
        let next_cursor = response
            .headers()
            .get("x-next-page")
            .and_then(|h| h.to_str().ok())
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if next_cursor
            .as_deref()
            .is_some_and(|page| !super::history::valid_page(page))
        {
            return Err(GitLabError::InvalidResponse);
        }
        let rows = response
            .json::<Vec<Value>>()
            .await
            .map_err(|_| GitLabError::InvalidResponse)?;
        let threads = rows
            .into_iter()
            .filter(|row| row["confidential"] != true)
            .map(|raw| {
                let iid = raw["iid"]
                    .as_u64()
                    .filter(|iid| *iid > 0)
                    .ok_or(GitLabError::InvalidResponse)?;
                Ok(GitLabSubject {
                    id: format!("mr-{iid}"),
                    title: raw["title"].as_str().unwrap_or_default().into(),
                    description: raw["description"].as_str().unwrap_or_default().into(),
                    url: raw["web_url"].as_str().unwrap_or_default().into(),
                    raw,
                })
            })
            .collect::<Result<Vec<_>, GitLabError>>()?;
        Ok(GitLabThreadPage {
            threads,
            next_cursor,
        })
    }
}
