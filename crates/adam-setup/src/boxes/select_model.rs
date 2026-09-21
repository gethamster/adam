//! THE MODEL BOX: pick the default model baked into the scaffolded agent
//! (eve `setup/boxes/select-model.ts`).
//!
//! eve's gather fetches the AI Gateway catalog over the network; adam's reads
//! [`crate::models::BUILTIN_CATALOG`], so the box never blocks on a network
//! round trip and never falls back to a stale static list — the "fallback" in
//! this port *is* the catalog. One required "model" select asks through the
//! box's asker, so an interactive stack offers a searchable picker while a
//! headless stack refuses structurally when no preset answered it.

use async_trait::async_trait;

use crate::SetupResult;
use crate::ask::{Question, SelectOption, SharedAsker, ask_as};
use crate::models::{BUILTIN_CATALOG, DEFAULT_AGENT_MODEL_ID, provider_label};
use crate::state::SetupState;
use crate::step::{GatherCtx, PerformCtx, SetupBox};

const MODEL_PROMPT_MESSAGE: &str = "Which model should your agent use?";

/// Position in the curated shortlist, or its length for everything else
/// (eve `featuredPriority`).
const FEATURED_MODEL_IDS: &[&str] = &[
    DEFAULT_AGENT_MODEL_ID,
    "anthropic/claude-opus-5",
    "openai/gpt-5.5",
];

fn featured_priority(id: &str) -> usize {
    FEATURED_MODEL_IDS
        .iter()
        .position(|candidate| *candidate == id)
        .unwrap_or(FEATURED_MODEL_IDS.len())
}

/// Builds picker options from adam's built-in catalog: the curated shortlist
/// first in its own order (marked `featured`, so a searchable picker opens on
/// just them), followed by the rest newest-first (eve
/// `modelOptionsFromCatalog`).
pub fn model_options() -> Vec<SelectOption> {
    let mut models: Vec<_> = BUILTIN_CATALOG.iter().collect();
    models.sort_by(|a, b| {
        featured_priority(a.id)
            .cmp(&featured_priority(b.id))
            .then_with(|| b.released.cmp(&a.released))
            .then_with(|| a.name.cmp(b.name))
            .then_with(|| a.id.cmp(b.id))
    });
    models
        .into_iter()
        .map(|model| {
            SelectOption::id_valued(model.id, model.name)
                .hint(provider_label(model.provider))
                .featured(FEATURED_MODEL_IDS.contains(&model.id))
        })
        .collect()
}

/// Resolves this box's model question without fetching anything (eve's
/// `presetModel` factory option, which — unaffected by a network fetch that
/// no longer happens here — keeps short-circuiting straight to the answer,
/// and keeps accepting ids the built-in catalog does not list).
#[derive(Debug, Clone, Default)]
pub struct SelectModelOptions {
    /// Resolve to this value without asking. A preset must keep accepting ids
    /// the catalog does not list, exactly as the eve box did.
    pub preset_model: Option<String>,
    /// Pre-select this model in the picker so enter confirms it. Falls back
    /// to [`DEFAULT_AGENT_MODEL_ID`] (or the first catalog entry) when
    /// omitted or absent from the catalog.
    pub default_model: Option<String>,
}

/// THE MODEL BOX. Holds the asker questions are resolved through, exactly as
/// eve's box closed over `options.asker`.
pub struct SelectModel {
    asker: SharedAsker,
    options: SelectModelOptions,
}

impl SelectModel {
    pub fn new(asker: SharedAsker, options: SelectModelOptions) -> Self {
        Self { asker, options }
    }
}

#[async_trait]
impl SetupBox<SetupState, String, String> for SelectModel {
    fn id(&self) -> &str {
        "select-model"
    }

    async fn gather(&self, ctx: GatherCtx<'_, SetupState, String>) -> SetupResult<String> {
        let _ = (ctx.state, ctx.initial, ctx.signal);
        if let Some(preset) = &self.options.preset_model
            && !preset.is_empty()
        {
            return Ok(preset.clone());
        }
        let models = model_options();
        let recommended = self
            .options
            .default_model
            .as_deref()
            .filter(|id| models.iter().any(|option| option.id == *id))
            .or_else(|| {
                models
                    .iter()
                    .any(|option| option.id == DEFAULT_AGENT_MODEL_ID)
                    .then_some(DEFAULT_AGENT_MODEL_ID)
            })
            .or_else(|| models.first().map(|option| option.id.as_str()))
            .map(str::to_string);

        let question = Question::select("model", MODEL_PROMPT_MESSAGE, models)
            .required(true)
            .search(true)
            .placeholder("type to search")
            .maybe_recommended(recommended);
        ask_as::<String>(self.asker.as_ref(), &question).await
    }

    async fn perform(&self, ctx: PerformCtx<'_, SetupState, String>) -> SetupResult<String> {
        Ok(ctx.input.clone())
    }

    fn apply(&self, mut state: SetupState, payload: String) -> SetupState {
        state.model_id = payload;
        state
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn featured_shortlist_leads_in_its_own_order_then_the_rest_newest_first() {
        let options = model_options();
        let featured: Vec<&str> = options
            .iter()
            .take(FEATURED_MODEL_IDS.len())
            .map(|option| option.id.as_str())
            .collect();
        assert_eq!(featured, FEATURED_MODEL_IDS.to_vec());
        assert!(options.iter().take(3).all(|option| option.featured));
        assert!(options.iter().skip(3).all(|option| !option.featured));
    }

    #[test]
    fn every_option_carries_a_provider_hint() {
        for option in model_options() {
            assert!(option.hint.is_some(), "{}", option.id);
        }
    }

    fn ctx(signal: &crate::step::Signal) -> GatherCtx<'_, SetupState, String> {
        GatherCtx {
            state: Box::leak(Box::new(SetupState::default())),
            initial: None,
            signal,
        }
    }

    #[tokio::test]
    async fn a_preset_short_circuits_straight_to_the_answer() {
        let box_ = SelectModel::new(
            crate::ask::headless_asker(),
            SelectModelOptions {
                preset_model: Some("some/unlisted-model".to_string()),
                default_model: None,
            },
        );
        let signal = crate::step::Signal::none();
        let model = box_.gather(ctx(&signal)).await.expect("preset resolves");
        assert_eq!(model, "some/unlisted-model");
    }

    #[tokio::test]
    async fn a_headless_run_without_a_preset_refuses_the_required_question() {
        let box_ = SelectModel::new(crate::ask::headless_asker(), SelectModelOptions::default());
        let signal = crate::step::Signal::none();
        let error = box_.gather(ctx(&signal)).await.expect_err("no preset");
        assert!(matches!(error, crate::SetupError::InteractionRequired(_)));
    }

    #[tokio::test]
    async fn a_pre_supplied_answer_resolves_the_model_question() {
        let mut answers = std::collections::BTreeMap::new();
        answers.insert(
            "model".to_string(),
            serde_json::Value::String(DEFAULT_AGENT_MODEL_ID.to_string()),
        );
        let asker = crate::ask::with_answers(
            crate::ask::headless_asker(),
            answers,
            crate::env::system_env(),
        );
        let box_ = SelectModel::new(asker, SelectModelOptions::default());
        let signal = crate::step::Signal::none();
        let model = box_.gather(ctx(&signal)).await.expect("answered");
        assert_eq!(model, DEFAULT_AGENT_MODEL_ID);
    }

    #[test]
    fn apply_sets_the_model_id_on_state() {
        let box_ = SelectModel::new(crate::ask::headless_asker(), SelectModelOptions::default());
        let state = box_.apply(SetupState::default(), "anthropic/claude-opus-5".to_string());
        assert_eq!(state.model_id, "anthropic/claude-opus-5");
    }
}
