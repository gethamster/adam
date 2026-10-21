//! Provider-neutral public user profile (`chat`'s `UserInfo`, distinct from authentication).

use serde::{Deserialize, Serialize};

/// Informational profile returned by an adapter's optional user lookup. These display fields
/// do not establish a session principal or grant authorization.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserInfo {
    pub user_id: String,
    pub user_name: String,
    pub full_name: String,
    pub is_bot: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
}
