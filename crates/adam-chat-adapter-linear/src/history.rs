use crate::{LinearAdapter, LinearError, LinearThreadId, messages::COMMENT_FIELDS};
use adam_chat_adapter::{FetchResult, IsBot};
use serde_json::{Value, json};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LinearHistoryDirection {
    Forward,
    #[default]
    Backward,
}

#[derive(Clone, Debug, Default)]
pub struct LinearHistoryOptions {
    pub limit: Option<u32>,
    pub cursor: Option<String>,
    pub direction: LinearHistoryDirection,
}

fn activity_body(content: &Value) -> String {
    if let Some(body) = content["body"].as_str() {
        return body.into();
    }
    let action = content["action"].as_str().unwrap_or_default().trim();
    let action = if action.is_empty() { "Action" } else { action };
    let parameter = content["parameter"].as_str().unwrap_or_default().trim();
    let result = content["result"].as_str().unwrap_or_default().trim();
    let text = if parameter.is_empty() {
        action.into()
    } else {
        format!("{action}: {parameter}")
    };
    if result.is_empty() {
        text
    } else {
        format!("{text}\n{result}")
    }
}

impl LinearHistoryOptions {
    fn variables(&self) -> Result<Value, LinearError> {
        let limit = self.limit.unwrap_or(50);
        if !(1..=250).contains(&limit)
            || self
                .cursor
                .as_ref()
                .is_some_and(|cursor| cursor.len() > 4096)
        {
            return Err(LinearError::Validation("Linear pagination is invalid"));
        }
        Ok(match self.direction {
            LinearHistoryDirection::Forward => json!({"first":limit,"after":self.cursor}),
            LinearHistoryDirection::Backward => json!({"last":limit,"before":self.cursor}),
        })
    }
}

impl LinearAdapter {
    pub async fn fetch_history(
        &self,
        id: &str,
        options: LinearHistoryOptions,
    ) -> Result<FetchResult, LinearError> {
        let thread = LinearThreadId::parse(id)?;
        let variables = options.variables()?;
        if let Some(session) = &thread.session_id {
            const ERROR: &str = "Agent session does not belong to this issue";
            let data = match self.graphql("AgentSession", "query AgentSession($id: String!) { agentSession(id: $id) { id issue { id } comment { id } } }", json!({"id":session})).await {
                Err(LinearError::NotFound)=>return Err(LinearError::Validation(ERROR)),result=>result?,
            };
            let session = &data["agentSession"];
            let actual = session["issue"]["id"].as_str();
            if !self.same_issue(&thread.issue_id, actual, ERROR).await? {
                return Err(LinearError::Validation(ERROR));
            }
            let canonical = LinearThreadId {
                issue_id: actual.ok_or(LinearError::Validation(ERROR))?.into(),
                comment_id: None,
                session_id: Some(
                    session["id"]
                        .as_str()
                        .filter(|id| !id.is_empty())
                        .ok_or(LinearError::Response)?
                        .into(),
                ),
            };
            if let Some(root_id) = session["comment"]["id"].as_str() {
                let root = self
                    .find_comment(root_id)
                    .await?
                    .ok_or(LinearError::Validation(ERROR))?;
                return self.comment_history(&canonical, root, variables).await;
            }
            return self
                .activity_history(&canonical, variables, options.direction)
                .await;
        }
        if let Some(comment) = &thread.comment_id {
            let root = self
                .find_comment(comment)
                .await?
                .ok_or(LinearError::Validation(
                    "Comment does not belong to this issue",
                ))?;
            if !self
                .same_issue(
                    &thread.issue_id,
                    root["issueId"].as_str(),
                    "Comment does not belong to this issue",
                )
                .await?
            {
                return Err(LinearError::Validation(
                    "Comment does not belong to this issue",
                ));
            }
            let canonical = LinearThreadId {
                issue_id: root["issueId"]
                    .as_str()
                    .ok_or(LinearError::Validation(
                        "Comment does not belong to this issue",
                    ))?
                    .into(),
                comment_id: None,
                session_id: None,
            };
            return self.comment_history(&canonical, root, variables).await;
        }
        let mut variables = variables;
        variables["id"] = json!(thread.issue_id);
        let data = self.graphql("IssueComments", &format!("query IssueComments($id: String!, $first: Int, $last: Int, $after: String, $before: String) {{ issue(id: $id) {{ id comments(first: $first, last: $last, after: $after, before: $before) {{ nodes {{ {COMMENT_FIELDS} }} pageInfo {{ hasNextPage endCursor }} }} }} }}"),variables).await?;
        let canonical = LinearThreadId {
            issue_id: data["issue"]["id"]
                .as_str()
                .ok_or(LinearError::Response)?
                .into(),
            ..thread
        };
        self.comments_result(&canonical, &data["issue"]["comments"], Vec::new())
            .await
    }

    async fn comment_history(
        &self,
        thread: &LinearThreadId,
        root: Value,
        mut variables: Value,
    ) -> Result<FetchResult, LinearError> {
        variables["id"] = root["id"].clone();
        let data = self.graphql("CommentChildren", &format!("query CommentChildren($id: ID!, $first: Int, $last: Int, $after: String, $before: String) {{ comments(filter: {{ parent: {{ id: {{ eq: $id }} }} }}, first: $first, last: $last, after: $after, before: $before) {{ nodes {{ {COMMENT_FIELDS} }} pageInfo {{ hasNextPage endCursor }} }} }}"),variables).await?;
        self.comments_result(thread, &data["comments"], vec![root])
            .await
    }

    async fn comments_result(
        &self,
        thread: &LinearThreadId,
        connection: &Value,
        roots: Vec<Value>,
    ) -> Result<FetchResult, LinearError> {
        let nodes = connection["nodes"]
            .as_array()
            .ok_or(LinearError::Response)?;
        let mut messages = Vec::new();
        for comment in roots.iter().chain(nodes) {
            let comment = self.hydrate_author(comment.clone()).await?;
            let thread = LinearThreadId {
                comment_id: if thread.session_id.is_some() {
                    None
                } else {
                    comment["id"].as_str().map(str::to_string)
                },
                ..thread.clone()
            };
            messages.push(
                self.comment_message(&comment, &thread)
                    .map_err(|_| LinearError::Response)?,
            );
        }
        Ok(FetchResult {
            messages,
            next_cursor: if connection["pageInfo"]["hasNextPage"].as_bool() == Some(true) {
                connection["pageInfo"]["endCursor"]
                    .as_str()
                    .map(str::to_string)
            } else {
                None
            },
        })
    }

    async fn activity_history(
        &self,
        thread: &LinearThreadId,
        mut variables: Value,
        direction: LinearHistoryDirection,
    ) -> Result<FetchResult, LinearError> {
        variables["id"] = json!(thread.session_id);
        let data = self.graphql("AgentActivities", "query AgentActivities($id: String!, $first: Int, $last: Int, $after: String, $before: String) { agentSession(id: $id) { activities(first: $first, last: $last, after: $after, before: $before) { nodes { id sourceComment { id } createdAt content { ... on AgentActivityPromptContent { type body } ... on AgentActivityResponseContent { type body } ... on AgentActivityThoughtContent { type body } ... on AgentActivityErrorContent { type body } ... on AgentActivityElicitationContent { type body } ... on AgentActivityActionContent { type action parameter result } } user { id name displayName } } pageInfo { hasNextPage endCursor hasPreviousPage startCursor } } } }",variables).await?;
        let connection = &data["agentSession"]["activities"];
        let mut activities = connection["nodes"]
            .as_array()
            .ok_or(LinearError::Response)?
            .clone();
        activities.sort_by_key(|activity| {
            activity["createdAt"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        });
        let messages = activities.into_iter().map(|activity| {
            let body=activity_body(&activity["content"]);
            let comment = json!({"id":activity["sourceComment"].get("id").filter(|id|id.is_string()).unwrap_or(&activity["id"]),"body":body,"createdAt":activity["createdAt"],"user":activity["user"]});
            let mut message = self.comment_message(&comment,thread).map_err(|_|LinearError::Response)?;
            message.author.is_bot = IsBot::Known(activity["content"]["type"] != "prompt");
            Ok(message)
        }).collect::<Result<_,LinearError>>()?;
        let (has, cursor) = match direction {
            LinearHistoryDirection::Forward => ("hasNextPage", "endCursor"),
            LinearHistoryDirection::Backward => ("hasPreviousPage", "startCursor"),
        };
        Ok(FetchResult {
            messages,
            next_cursor: if connection["pageInfo"][has].as_bool() == Some(true) {
                connection["pageInfo"][cursor].as_str().map(str::to_string)
            } else {
                None
            },
        })
    }
}
