//! A durable per-Run intent serializes feedback with an explicitly chosen Release.
use crate::store::{AcceptanceRecord, RunError, RunScope, RunStore};
use sqlx::Row;
impl RunStore {
    pub(crate) async fn begin_promotion(
        &self,
        scope: &RunScope,
        key: &str,
        accepted: &AcceptanceRecord,
    ) -> Result<(), RunError> {
        let mut tx = self.pool.begin().await?;
        let run=sqlx::query("SELECT state,head_sha,validated_sha,validation_id,preview_sha,preview_id,artifact_digest,preview_error FROM runs WHERE tenant_id=? AND project_id=? AND run_id=?").bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).fetch_optional(&mut *tx).await?.ok_or(RunError::NotFound)?;
        if run.get::<String, _>("state") != "open"
            || run.get::<String, _>("head_sha") != accepted.commit_sha
            || run.get::<Option<String>, _>("validated_sha").as_deref()
                != Some(&accepted.commit_sha)
            || run.get::<Option<String>, _>("validation_id").as_deref()
                != Some(&accepted.validation_id)
            || run.get::<Option<String>, _>("preview_sha").as_deref() != Some(&accepted.commit_sha)
            || run.get::<Option<String>, _>("preview_id").as_deref() != Some(&accepted.preview_id)
            || run.get::<Option<String>, _>("artifact_digest").as_deref()
                != Some(&accepted.artifact_digest)
            || run.get::<Option<String>, _>("preview_error").is_some()
        {
            return Err(RunError::Conflict);
        }
        let feedback:i64=sqlx::query_scalar("SELECT COUNT(*) FROM feedback WHERE tenant_id=? AND project_id=? AND run_id=? AND (delivery_state='pending' OR commit_sha=?)").bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(&accepted.commit_sha).fetch_one(&mut *tx).await?;
        if feedback != 0 {
            return Err(RunError::Conflict);
        }
        sqlx::query("INSERT INTO promotion_intents (tenant_id,project_id,run_id,operation_key,commit_sha,acceptance_signature) VALUES (?,?,?,?,?,?) ON CONFLICT DO NOTHING").bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(key).bind(&accepted.commit_sha).bind(&accepted.proof.signature_hex).execute(&mut *tx).await?;
        let row=sqlx::query("SELECT operation_key,commit_sha,acceptance_signature FROM promotion_intents WHERE tenant_id=? AND project_id=? AND run_id=?").bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).fetch_one(&mut *tx).await?;
        if row.get::<String, _>("operation_key") != key
            || row.get::<String, _>("commit_sha") != accepted.commit_sha
            || row.get::<String, _>("acceptance_signature") != accepted.proof.signature_hex
        {
            return Err(RunError::Conflict);
        }
        tx.commit().await?;
        Ok(())
    }
    pub(crate) async fn clear_promotion(
        &self,
        scope: &RunScope,
        key: &str,
    ) -> Result<(), RunError> {
        sqlx::query("DELETE FROM promotion_intents WHERE tenant_id=? AND project_id=? AND run_id=? AND operation_key=?").bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(key).execute(&self.pool).await?;
        Ok(())
    }
}
