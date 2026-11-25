use super::*;
use crate::session::delivery_publication::workflow_child_publication;

impl StepChildSessionRuntime {
    pub(super) async fn notification_step<F, Fut>(
        &self,
        name: &str,
        input: JsonValue,
        op: F,
    ) -> SessionResult<()>
    where
        F: Fn(Arc<dyn ChildSessionRuntime>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = SessionResult<()>> + Send + 'static,
    {
        let (inner, op) = (self.inner.clone(), Arc::new(op));
        let recorded = self.ctx.step(name, input, move |step, _| {
            let (inner, op) = (inner.clone(), op.clone());
            async move {
                let recorder = crate::child_turn_observation::Recorder::default();
                Ok(match recorder.scope(op(inner)).await {
                    Ok(()) => serde_json::json!({"ok":null,"nativeStepId":step.step_id,"nativeChildTurnResults":recorder.take()}),
                    Err(error) => serde_json::json!({"error":encode_error(&error)}),
                })
            }
        }).await?;
        decode_envelope(recorded)
    }

    pub(super) async fn workflow_agent_step<F, Fut>(
        &self,
        name: &str,
        input: JsonValue,
        op: F,
    ) -> SessionResult<SessionStateTransition>
    where
        F: Fn(Arc<dyn ChildSessionRuntime>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = SessionResult<SessionStateTransition>> + Send + 'static,
    {
        let original = input.clone();
        let (inner, op) = (self.inner.clone(), Arc::new(op));
        let recorded = self.ctx.step(name, input, move |step, input| {
            let (inner, op) = (inner.clone(), op.clone());
            async move {
                let allowed = workflow_child_publication::allows_settlement(&step, &input)
                    .await?;
                if !allowed {
                    return Ok(serde_json::json!({"ok":SessionStateTransition::default(),"nativeStepId":step.step_id,"nativeChildRefused":true}));
                }
                Ok(match op(inner).await {
                    Ok(value) => serde_json::json!({"ok":value,"nativeStepId":step.step_id}),
                    Err(error) => serde_json::json!({"error":encode_error(&error)}),
                })
            }
        }).await?;
        // Old completed steps retain their original sequence and have no new authority.
        if recorded.get("nativeStepId").is_some()
            && recorded.get("ok").is_some()
            && recorded["nativeChildRefused"] != true
        {
            workflow_child_publication::publish(&self.ctx, &original, &recorded).await?;
        }
        decode_envelope(recorded)
    }
}
