//! Native equivalents of GitLab channel metadata and complete listThreads results.
use super::*;

#[derive(Clone, Debug)]
pub struct GitLabChannelInfo {
    pub id: String,
    pub name: String,
    pub is_dm: bool,
    pub metadata: serde_json::Map<String, Value>,
}
#[derive(Clone, Debug)]
pub struct GitLabListedThread {
    pub id: String,
    pub root_message: Message,
    pub last_reply_at: Option<DateTime<Utc>>,
}
#[derive(Clone, Debug)]
pub struct GitLabListedThreadPage {
    pub threads: Vec<GitLabListedThread>,
    pub next_cursor: Option<String>,
}
fn project(channel_id: &str) -> Result<u64, GitLabError> {
    let id = channel_id
        .strip_prefix("gitlab:")
        .filter(|id| !id.contains(':'))
        .ok_or(GitLabError::InvalidThread)?;
    Ok(GitLabThreadId::parse(&format!("gitlab:{id}:mr:1"))?.project_id)
}
impl GitLabAdapter {
    pub async fn fetch_channel_info(
        &self,
        channel_id: &str,
    ) -> Result<GitLabChannelInfo, GitLabError> {
        let id = project(channel_id)?;
        let raw = self
            .request(Method::GET, &format!("projects/{id}"), None)
            .await?;
        if raw["id"].as_u64() != Some(id) {
            return Err(GitLabError::InvalidResponse);
        }
        Ok(GitLabChannelInfo{id:channel_id.into(),name:raw["path_with_namespace"].as_str().unwrap_or_default().into(),is_dm:false,
            metadata:json!({"projectId":id,"description":raw["description"],"visibility":raw["visibility"],"defaultBranch":raw["default_branch"],"openIssuesCount":raw["open_issues_count"],"webUrl":raw["web_url"]}).as_object().cloned().unwrap_or_default()})
    }
    pub async fn list_channel_threads(
        &self,
        channel_id: &str,
        cursor: Option<&str>,
        limit: u32,
    ) -> Result<GitLabListedThreadPage, GitLabError> {
        let id = project(channel_id)?;
        let page = self
            .list_threads(id, cursor.filter(|p| super::history::valid_page(p)), limit)
            .await?;
        let threads=page.threads.into_iter().map(|subject|{
            let raw=subject.raw;
            let iid=raw["iid"].as_u64().ok_or(GitLabError::InvalidResponse)?;
            if raw["project_id"].as_u64().is_some_and(|project|project!=id){return Err(GitLabError::InvalidResponse);}
            let thread=GitLabThreadId::parse(&format!("gitlab:{id}:mr:{iid}"))?;
            let body=raw["description"].as_str().filter(|v|!v.is_empty()).or_else(||raw["title"].as_str()).unwrap_or_default();
            let note=json!({"id":raw["id"],"body":body,"author":raw["author"],"created_at":raw["created_at"],"updated_at":raw["updated_at"],"system":false});
            let mut root=self.parse_message(&self.raw_message(&thread,note)).map_err(|_|GitLabError::InvalidResponse)?;
            root.id=format!("mr-{iid}");
            Ok(GitLabListedThread{id:thread.to_string(),root_message:root,last_reply_at:raw["updated_at"].as_str().and_then(parse_date)})
        }).collect::<Result<_,GitLabError>>()?;
        Ok(GitLabListedThreadPage {
            threads,
            next_cursor: page.next_cursor,
        })
    }
}
