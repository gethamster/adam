use super::*;

pub(super) async fn effect(
    api: &RunApi,
    actor: &str,
    a: &Association,
    kind: &str,
    v: &Value,
) -> Result<Value, ApiError> {
    api.authorizer
        .authorize_subject(
            actor,
            &a.tenant_id,
            &a.project_id,
            match kind {
                "feedback" => Action::Feedback,
                "accept" => Action::Accept,
                _ => Action::Release,
            },
        )
        .await?;
    let run_id = a.run_id.clone().ok_or_else(bad)?;
    let scope = RunScope {
        tenant_id: a.tenant_id.clone(),
        project_id: a.project_id.clone(),
        run_id: run_id.clone(),
    };
    let live_run = api.store.get(&scope).await?;
    if matches!(kind, "accept" | "promote")
        && live_run
            .feedback
            .iter()
            .any(|f| f.commit_sha == live_run.commit_sha)
    {
        return Err(ApiError::Mismatch);
    }
    verify_live_checkpoint(api, &live_run).await?;
    if kind == "promote" {
        return crate::http::promote_for(
            api,
            run_id,
            PromotionInput {
                tenant_id: a.tenant_id.clone(),
                project_id: a.project_id.clone(),
                acceptance_idempotency_key: required(v, "acceptance_idempotency_key")?.into(),
                idempotency_key: required(v, "idempotency_key")?.into(),
                expected_main_head: required(v, "expected_main_head")?.into(),
            },
        )
        .await
        .map(|v| v.0);
    }
    let run = live_run;
    let p = run.preview.as_ref().ok_or(ApiError::Mismatch)?;
    if run.commit_sha != required(v, "commit_sha")?
        || run.validation_id.as_deref() != Some(required(v, "validation_id")?)
        || p.preview_id != required(v, "preview_id")?
        || p.artifact_digest != required(v, "artifact_digest")?
        || p.stale
        || run.preview_error.is_some()
    {
        return Err(ApiError::Mismatch);
    }

    if kind == "feedback" {
        let input = crate::store::FeedbackInput {
            tenant_id: a.tenant_id.clone(),
            project_id: a.project_id.clone(),
            feedback_id: format!("browser-{}", &digest(required(v, "idempotency_key")?)[..32]),
            idempotency_key: required(v, "idempotency_key")?.into(),
            commit_sha: required(v, "commit_sha")?.into(),
            body: required(v, "message")?.into(),
            path: None,
            line: None,
        };
        return crate::http::feedback_for(api, actor, run_id, input)
            .await
            .and_then(|v| serde_json::to_value(v.0).map_err(|_| bad()));
    }
    let input = crate::store::AcceptanceInput {
        tenant_id: a.tenant_id.clone(),
        project_id: a.project_id.clone(),
        idempotency_key: required(v, "idempotency_key")?.into(),
        commit_sha: required(v, "commit_sha")?.into(),
        validation_id: required(v, "validation_id")?.into(),
        preview_id: required(v, "preview_id")?.into(),
        artifact_digest: required(v, "artifact_digest")?.into(),
    };
    api.store
        .accept(
            &scope,
            actor,
            &input,
            api.acceptance_key
                .as_ref()
                .ok_or(ApiError::AcceptanceUnavailable)?,
        )
        .await?;
    Ok(
        json!({"accepted":true,"idempotency_key":input.idempotency_key,"commit_sha":input.commit_sha,"validation_id":input.validation_id,"preview_id":input.preview_id,"artifact_digest":input.artifact_digest}),
    )
}
/// Read durable effects after a lost response; never create a promotion from a GET.
pub(super) async fn reconcile_operations(
    api: &RunApi,
    actor: &str,
    a: &Association,
) -> Result<(), ApiError> {
    let Some(id) = &a.run_id else { return Ok(()) };
    let scope = RunScope {
        tenant_id: a.tenant_id.clone(),
        project_id: a.project_id.clone(),
        run_id: id.clone(),
    };
    let rows=sqlx::query("SELECT operation_key,kind,request FROM browser_operations WHERE session_id=? AND state!='succeeded'").bind(&a.session_id).fetch_all(&api.store.pool).await.map_err(RunError::from)?;
    for row in rows {
        let op: String = row.get("operation_key");
        let kind: String = row.get("kind");
        let data: Value =
            serde_json::from_str(&row.get::<String, _>("request")).map_err(|_| bad())?;
        let result=match kind.as_str(){
   "accept"=>api.store.get_acceptance(&scope,&op).await.ok().filter(|v|v.actor_id==actor).map(|v|json!({"accepted":true,"idempotency_key":op,"commit_sha":v.commit_sha,"validation_id":v.validation_id,"preview_id":v.preview_id,"artifact_digest":v.artifact_digest})),
   "feedback"=>api.store.get(&scope).await.ok().filter(|r|r.feedback.iter().any(|f|f.feedback_id==format!("browser-{}",&digest(&op)[..32])&&f.actor_id==actor&&f.delivery_state=="delivered")).and_then(|r|serde_json::to_value(r).ok()),
   "promote"=>{
    if let Some(releases)=&api.releases { if let Ok(Some(release))=releases.get_release(&a.tenant_id,&a.project_id,&op).await {
      let run=api.store.get(&scope).await?;let accepted=api.store.get_acceptance(&scope,required(&data,"acceptance_idempotency_key")?).await?;
      if crate::http::release_identity_matches(&run,&accepted,&op,&release) {crate::http::close_if_succeeded(api,&scope,&run,&accepted,&op,&release).await?;Some(release)}else{None}
    }else{None}}else{None}
   },_=>None
  };
        if let Some(value) = result {
            sqlx::query("UPDATE browser_operations SET state=?,result=? WHERE session_id=? AND operation_key=?").bind(operation_state(&kind,&op,&value)).bind(value.to_string()).bind(&a.session_id).bind(op).execute(&api.store.pool).await.map_err(RunError::from)?;
        }
    }
    Ok(())
}

async fn verify_live_checkpoint(api: &RunApi, run: &crate::store::Run) -> Result<(), ApiError> {
    let horde = api.horde.as_ref().ok_or(ApiError::PromotionUnavailable)?;
    let summary = horde.summary(&run.project_id, &run.run_id).await?;
    if summary
        .get("status")
        .and_then(Value::as_str)
        .is_some_and(|v| matches!(v, "blocked" | "failed" | "cancelled" | "paused"))
    {
        return Err(ApiError::Mismatch);
    }
    let current = summary.get("run").ok_or(ApiError::Mismatch)?;
    for (field, expected) in [
        ("tenant_id", run.tenant_id.as_str()),
        ("project_id", run.project_id.as_str()),
        ("run_id", run.run_id.as_str()),
        ("thread_id", run.thread_id.as_str()),
        ("brief_id", run.brief_id.as_str()),
        ("branch_ref", run.branch_ref.as_str()),
    ] {
        if current.get(field).and_then(Value::as_str) != Some(expected) {
            return Err(ApiError::Mismatch);
        }
    }
    if current.get("head_commit_sha").and_then(Value::as_str) != Some(run.commit_sha.as_str())
        || current
            .pointer("/checkpoint/current")
            .and_then(Value::as_bool)
            != Some(true)
        || current
            .pointer("/checkpoint/commit_sha")
            .and_then(Value::as_str)
            != Some(run.commit_sha.as_str())
        || current
            .pointer("/checkpoint/validation_id")
            .and_then(Value::as_str)
            != run.validation_id.as_deref()
    {
        return Err(ApiError::Mismatch);
    }
    if current
        .pointer("/preview_pipeline/enabled")
        .and_then(Value::as_bool)
        == Some(true)
        && (current
            .pointer("/preview_pipeline/phase")
            .and_then(Value::as_str)
            != Some("succeeded")
            || current
                .pointer("/preview_pipeline/commit_sha")
                .and_then(Value::as_str)
                != Some(run.commit_sha.as_str()))
    {
        return Err(ApiError::Mismatch);
    }
    Ok(())
}

pub(super) fn operation_state(kind: &str, key: &str, value: &Value) -> &'static str {
    match kind {
        "promote" => match value.get("state").and_then(Value::as_str) {
            Some("succeeded") => "succeeded",
            Some("pending" | "running" | "queued") => "pending",
            _ => "unknown",
        },
        "feedback" => {
            if value
                .get("feedback")
                .and_then(Value::as_array)
                .is_some_and(|items| {
                    items.iter().any(|f| {
                        f.get("feedback_id").and_then(Value::as_str)
                            == Some(format!("browser-{}", &digest(key)[..32]).as_str())
                            && f.get("delivery_state").and_then(Value::as_str) == Some("delivered")
                    })
                })
            {
                "succeeded"
            } else {
                "pending"
            }
        }
        _ => "succeeded",
    }
}
