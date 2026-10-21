//! Public profile lookup derived from vercel/chat#1006's `getUser`.

use super::*;

pub(super) fn is_bot_user(user: &Value) -> bool {
    let username = user["username"].as_str().unwrap_or_default();
    let numeric_bot_prefix = username
        .strip_prefix("project_")
        .or_else(|| username.strip_prefix("group_"))
        .and_then(|rest| rest.split_once("_bot"))
        .is_some_and(|(number, _)| {
            !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit())
        });
    user["bot"] == true || numeric_bot_prefix
}

impl GitLabAdapter {
    pub(super) async fn lookup_user(
        &self,
        id: &str,
    ) -> Result<Option<adam_chat_adapter::UserInfo>, GitLabError> {
        if id.is_empty() || id.len() > 16 || !id.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(GitLabError::InvalidUser);
        }
        let numeric_id = id
            .parse::<u64>()
            .ok()
            .filter(|id| (1..=9_007_199_254_740_991).contains(id))
            .ok_or(GitLabError::InvalidUser)?;
        let user = match self
            .request(Method::GET, &format!("users/{numeric_id}"), None)
            .await
        {
            Ok(user) => user,
            Err(GitLabError::Api(404)) => return Ok(None),
            Err(error) => return Err(error),
        };
        if user["id"].as_u64() != Some(numeric_id) {
            return Err(GitLabError::InvalidResponse);
        }
        let username = user["username"]
            .as_str()
            .filter(|name| !name.is_empty())
            .ok_or(GitLabError::InvalidResponse)?;
        Ok(Some(adam_chat_adapter::UserInfo {
            user_id: numeric_id.to_string(),
            user_name: username.to_string(),
            full_name: user["name"]
                .as_str()
                .filter(|name| !name.is_empty())
                .unwrap_or(username)
                .to_string(),
            is_bot: is_bot_user(&user),
            avatar_url: user["avatar_url"]
                .as_str()
                .filter(|url| !url.is_empty())
                .map(str::to_string),
            // Never substitute privileged token-visible `email` for the public profile field.
            email: user["public_email"]
                .as_str()
                .filter(|email| !email.is_empty())
                .map(str::to_string),
        }))
    }
}
