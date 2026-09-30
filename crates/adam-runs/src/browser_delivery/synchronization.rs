//! Session-bound synchronization reads and publication retries.
use super::{Action, ApiError, Association, RunApi, StatusCode, Value, required};

pub(super) async fn dispatch(
    api: &RunApi,
    actor: &str,
    association: &Association,
    operation: &str,
    data: &Value,
) -> Result<(StatusCode, Value), ApiError> {
    let action = if operation == "sync" {
        Action::Read
    } else {
        Action::Release
    };
    api.authorizer
        .authorize_subject(
            actor,
            &association.tenant_id,
            &association.project_id,
            action,
        )
        .await?;
    let releases = api
        .releases
        .as_ref()
        .ok_or(ApiError::PromotionUnavailable)?;
    let release_id = if operation == "sync-retry" {
        Some(required(data, "release_id")?)
    } else {
        None
    };
    let result = releases
        .synchronization(&association.tenant_id, &association.project_id, release_id)
        .await?;
    Ok((StatusCode::OK, result))
}
