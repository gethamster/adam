use crate::{LinearAdapter, LinearError, LinearThreadId};
use serde_json::{Value, json};

fn is_issue_identifier(value: &str) -> bool {
    let Some((team, number)) = value.split_once('-') else {
        return false;
    };
    team.as_bytes().first().is_some_and(u8::is_ascii_uppercase)
        && team
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
        && !number.is_empty()
        && number.bytes().all(|byte| byte.is_ascii_digit())
}

impl LinearAdapter {
    pub(crate) async fn same_issue(
        &self,
        requested: &str,
        actual: Option<&str>,
        error: &'static str,
    ) -> Result<bool, LinearError> {
        let Some(actual) = actual.filter(|id| !id.is_empty()) else {
            return Ok(false);
        };
        if requested.eq_ignore_ascii_case(actual) {
            return Ok(true);
        }
        if !is_issue_identifier(requested) {
            return Ok(false);
        }
        match self
            .graphql(
                "Issue",
                "query Issue($id: String!) { issue(id: $id) { id } }",
                json!({"id":requested}),
            )
            .await
        {
            Ok(data) => Ok(data["issue"]["id"]
                .as_str()
                .is_some_and(|id| !id.is_empty() && id.eq_ignore_ascii_case(actual))),
            Err(LinearError::NotFound) => Err(LinearError::Validation(error)),
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn validate_comment(
        &self,
        thread: &LinearThreadId,
        id: &str,
    ) -> Result<Value, LinearError> {
        const ERROR: &str = "Comment does not belong to this thread";
        let comment = self
            .find_comment(id)
            .await?
            .ok_or(LinearError::Validation(ERROR))?;
        if !self
            .same_issue(&thread.issue_id, comment["issueId"].as_str(), ERROR)
            .await?
        {
            return Err(LinearError::Validation(ERROR));
        }
        if let Some(root) = &thread.comment_id {
            let is_root = comment["id"]
                .as_str()
                .is_some_and(|id| id.eq_ignore_ascii_case(root));
            let is_child = comment["parentId"]
                .as_str()
                .is_some_and(|id| id.eq_ignore_ascii_case(root));
            if !is_root && !is_child {
                return Err(LinearError::Validation(ERROR));
            }
        }
        Ok(comment)
    }
}
