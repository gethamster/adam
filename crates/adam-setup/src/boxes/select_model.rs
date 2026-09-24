//! THE MODEL BOX: pick the default model baked into the scaffolded agent
//! (eve `setup/boxes/select-model.ts`).
//!
//! eve's gather fetches the AI Gateway catalog over the network on every run and falls back to a
//! static shortlist on a failed fetch or an empty filtered result; adam's reads
//! [`crate::models::BUILTIN_CATALOG`] instead, so scaffolding never blocks on a network round
//! trip and never falls back to a stale static list — the "fallback" in this port *is* the
//! catalog. One required "model" select asks through the box's asker, so an interactive stack
//! offers a searchable picker while a headless stack refuses structurally when no preset
//! answered it.
//!
//! adam ports eve's live-fetch, JSON-parsing and fallback-on-failure/empty-catalog semantics
//! separately, at [`adam_model::gateway_models`] and `adam-tui`'s `model_catalog` (which backs
//! the live `/model` command — the one place adam does re-fetch the catalog at runtime, matching
//! eve). So half of `setup/boxes/select-model.test.ts`'s cases are ported outside this file:
//!
//! - "identifies eve when fetching the AI Gateway catalog" → `adam-model`'s
//!   `gateway_models::tests::identifies_eve_when_fetching_the_catalog`
//! - "filters, sorts newest-first behind the featured lead, and marks the shortlist" →
//!   `adam-tui`'s `model_catalog::tests::filters_sorts_newest_first_behind_the_featured_lead_and_marks_the_shortlist`
//! - "falls back to the static shortlist without a catalog or matches" →
//!   `adam-tui`'s `model_catalog::tests::falls_back_to_the_static_shortlist_without_a_catalog_or_matches`
//! - "orders the curated shortlist first, marks it featured, and pre-selects the default" — the
//!   ordering/featured half is `adam-tui`'s `model_catalog::tests::orders_the_curated_shortlist_first`;
//!   the pre-select half is this file's
//!   `pre_selects_the_configured_default_model_when_present_in_the_catalog` (below)
//! - "sorts undated models after dated models with deterministic ties" →
//!   `adam-tui`'s `model_catalog::tests::sorts_undated_models_after_dated_models_with_deterministic_ties`
//! - "skips malformed catalog entries instead of rejecting the whole catalog" → `adam-model`'s
//!   `gateway_models::tests::a_malformed_entry_is_skipped_without_discarding_the_rest`
//! - "keeps a model when only its optional catalog metadata is malformed" → `adam-model`'s
//!   `gateway_models::tests::malformed_optional_fields_fall_back_to_absent`
//! - "rejects a catalog payload without a data array" → `adam-model`'s
//!   `gateway_models::tests::a_malformed_payload_is_rejected`
//! - "falls back to the static shortlist when the catalog fetch fails" — the fetch-failure half
//!   is `adam-model`'s `gateway_models::tests::a_failed_request_is_reported_as_a_network_error`;
//!   the resulting fallback is the same case as "falls back to the static shortlist without a
//!   catalog or matches" above
//! - "falls back to the static shortlist when the filtered catalog is empty" →
//!   `adam-tui`'s `model_catalog::tests::falls_back_to_the_static_shortlist_when_the_filtered_catalog_is_empty`
//!
//! The remaining four cases test this box's own mechanics and are ported below:
//! "short-circuits both runners on a preset model", "offers a searchable picker over the
//! filtered, release-sorted catalog", "pre-selects the configured default model when present in
//! the catalog", and "headless without a preset refuses with InteractionRequired naming the
//! question".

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
    use crate::ask::{Asker, QuestionKind};
    use crate::runner::{RunnerOptions, run_headless, run_interactive};
    use crate::step::{NullSink, erase};
    use async_trait::async_trait;
    use serde_json::Value;
    use std::sync::{Arc, Mutex};

    /// A recording [`crate::ask::Asker`]: captures the [`Question`] it was
    /// asked and answers once (eve's fake-prompter `single` handler, at the
    /// asker seam instead of the prompter seam).
    struct RecordingAsker {
        seen: Mutex<Vec<Question>>,
        answer: Mutex<Option<String>>,
    }

    impl RecordingAsker {
        fn answering(answer: impl Into<String>) -> Self {
            Self {
                seen: Mutex::new(Vec::new()),
                answer: Mutex::new(Some(answer.into())),
            }
        }

        fn request(&self) -> Question {
            self.seen.lock().expect("lock")[0].clone()
        }
    }

    #[async_trait]
    impl Asker for RecordingAsker {
        async fn ask(&self, question: &Question) -> SetupResult<Value> {
            self.seen.lock().expect("lock").push(question.clone());
            Ok(Value::String(
                self.answer.lock().expect("lock").take().expect("answer"),
            ))
        }

        async fn ask_editable(
            &self,
            question: &crate::ask::EditableSelectQuestion,
        ) -> SetupResult<crate::ask::EditableSelectAnswer> {
            panic!(
                "RecordingAsker was asked an editable question \"{}\"",
                question.key
            );
        }

        async fn ask_many(
            &self,
            question: &crate::ask::MultiSelectQuestion,
        ) -> SetupResult<Vec<Value>> {
            panic!(
                "RecordingAsker was asked a many-select question \"{}\"",
                question.key
            );
        }
    }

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

    /// eve: "short-circuits both runners on a preset model" — a preset
    /// resolves through both runners without ever touching the asker. eve's
    /// `untouchableAsker` proves this by throwing if asked; adam's
    /// `headless_asker()` already errors when asked (see the refusal test
    /// below), so reusing it for the interactive run too proves the same
    /// thing: if the asker were touched, the preset would not have resolved.
    #[tokio::test]
    async fn short_circuits_both_runners_on_a_preset_model() {
        let options = SelectModelOptions {
            preset_model: Some("openai/gpt-5-mini".to_string()),
            default_model: None,
        };
        let interactive_box = erase(SelectModel::new(
            crate::ask::headless_asker(),
            options.clone(),
        ));
        let interactive = run_interactive(
            &[interactive_box],
            SetupState::default(),
            &NullSink,
            &RunnerOptions::new(),
        )
        .await
        .expect("interactive run");
        assert_eq!(
            interactive.state().map(|state| state.model_id),
            Some("openai/gpt-5-mini".to_string())
        );

        let headless_box = erase(SelectModel::new(crate::ask::headless_asker(), options));
        let headless = run_headless(
            &[headless_box],
            SetupState::default(),
            &NullSink,
            &RunnerOptions::new(),
        )
        .await
        .expect("headless run");
        assert_eq!(headless.model_id, "openai/gpt-5-mini");
    }

    /// eve: "headless without a preset refuses with InteractionRequired
    /// naming the question".
    #[tokio::test]
    async fn a_headless_run_without_a_preset_refuses_the_required_question() {
        let box_ = SelectModel::new(crate::ask::headless_asker(), SelectModelOptions::default());
        let signal = crate::step::Signal::none();
        let error = box_.gather(ctx(&signal)).await.expect_err("no preset");
        assert!(error.to_string().contains(MODEL_PROMPT_MESSAGE));
        let question = error.question().expect("quotes a question");
        assert_eq!(question.key(), "model");
        assert!(question.required());
    }

    /// eve: "offers a searchable picker over the filtered, release-sorted
    /// catalog".
    #[tokio::test]
    async fn offers_a_searchable_picker_over_the_release_sorted_catalog() {
        let expected = model_options();
        let top_id = expected.first().expect("at least one model").id.clone();
        let recorder = Arc::new(RecordingAsker::answering(top_id.clone()));
        let asker: SharedAsker = recorder.clone();
        let box_ = SelectModel::new(asker, SelectModelOptions::default());
        let signal = crate::step::Signal::none();

        let model = box_.gather(ctx(&signal)).await.expect("answer");
        assert_eq!(model, top_id);

        let request = recorder.request();
        let QuestionKind::Select {
            options, search, ..
        } = &request.kind
        else {
            panic!("expected a select question");
        };
        assert!(search, "the picker must be searchable");
        // The exact same sorted, featured-first list `model_options()` computes.
        assert_eq!(
            options.iter().map(|o| o.id.as_str()).collect::<Vec<_>>(),
            expected.iter().map(|o| o.id.as_str()).collect::<Vec<_>>()
        );
        // Cursor defaults to the top catalog entry when no default is configured.
        assert_eq!(request.recommended, Some(Value::String(top_id)));
    }

    /// eve: "pre-selects the configured default model when present in the
    /// catalog".
    #[tokio::test]
    async fn pre_selects_the_configured_default_model_when_present_in_the_catalog() {
        let catalog = model_options();
        let default = catalog
            .iter()
            .find(|option| !option.featured)
            .expect("a non-featured catalog entry")
            .id
            .clone();
        let recorder = Arc::new(RecordingAsker::answering(default.clone()));
        let asker: SharedAsker = recorder.clone();
        let box_ = SelectModel::new(
            asker,
            SelectModelOptions {
                preset_model: None,
                default_model: Some(default.clone()),
            },
        );
        let signal = crate::step::Signal::none();

        box_.gather(ctx(&signal)).await.expect("answer");

        assert_eq!(recorder.request().recommended, Some(Value::String(default)));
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
