//! A full `/model` edit scenario: pick a model through the picker seam, land
//! it on "authored source" through [`adam_setup::flows::model_source_change`],
//! then read it back — mirroring eve's
//! `setup/flows/model-source-change.scenario.test.ts`, adapted to the
//! `ModelSourceChange` trait seam this crate exposes in place of
//! `adam-source-change` (not a dependency here; see the module's doc
//! comment).

use adam_setup::flows::model::{
    ModelFlowResult, ModelSettingsPicker, ModelSettingsRequest, ModelSettingsResult, run_model_flow,
};
use adam_setup::flows::model_source_change::stub::StubSourceChange;
use adam_setup::flows::model_source_change::{
    ApplyModelOutcome, ModelSourceChange, change_agent_model, format_apply_model_outcome,
};
use adam_setup::step::Signal;
use async_trait::async_trait;

struct FixedPicker(ModelSettingsResult);

#[async_trait]
impl ModelSettingsPicker for FixedPicker {
    async fn pick(
        &self,
        _request: &ModelSettingsRequest,
    ) -> adam_setup::SetupResult<Option<ModelSettingsResult>> {
        Ok(Some(self.0.clone()))
    }
}

#[tokio::test]
async fn a_completed_model_change_lands_on_authored_source_and_reads_back() {
    let source = StubSourceChange::new(Some("openai/gpt-5.6-luna-fast"));
    let picker = FixedPicker(ModelSettingsResult {
        model: Some("anthropic/claude-opus-5".to_string()),
        ..ModelSettingsResult::default()
    });

    let result = run_model_flow("/app", &source, &picker, &Signal::none())
        .await
        .expect("flow");
    assert_eq!(
        result,
        ModelFlowResult::Done {
            access_changed: true,
            model_message: Some(
                "Model changed to anthropic/claude-opus-5. Live on your next prompt.".to_string()
            )
        }
    );

    assert_eq!(
        source
            .read_authored_model_selection("/app")
            .await
            .expect("read"),
        Some("anthropic/claude-opus-5".to_string())
    );

    // A direct `/model <slug>` edit against the now-current model reports
    // "unchanged", and a bad slug is rejected before it ever reaches source.
    let outcome = change_agent_model(&source, "/app", "anthropic/claude-opus-5")
        .await
        .expect("outcome");
    assert_eq!(
        outcome,
        ApplyModelOutcome::Unchanged {
            model: "anthropic/claude-opus-5".to_string()
        }
    );
    assert_eq!(
        format_apply_model_outcome(&outcome),
        "Model is already `anthropic/claude-opus-5`."
    );

    let rejected = change_agent_model(&source, "/app", "not-a-provider-model-id")
        .await
        .expect("outcome");
    assert!(matches!(rejected, ApplyModelOutcome::Rejected { .. }));
    // The rejected edit did not touch the source that the successful one set.
    assert_eq!(
        source
            .read_authored_model_selection("/app")
            .await
            .expect("read"),
        Some("anthropic/claude-opus-5".to_string())
    );
}
