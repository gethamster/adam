//! The single ask channel of the setup contract (eve `setup/ask.ts`).
//!
//! A box owns data acquisition and control flow; every user interaction is a
//! [`Question`] value sent through one injected [`Asker`].
//!
//! The `Asker` is a pure capability in exactly [`crate::prompter::Prompter`]'s
//! architectural slot: constructed once per command, injected at box
//! composition time, carrying no flow knowledge. The resolution ladder is NOT
//! inside the capability; it is a stack of decorators the flow composes around
//! a base:
//!
//! ```text
//! with_answers(flags, with_policy(ConfirmDetected, interactive_asker(prompter)))
//! with_answers(agent_args, headless_asker())
//! with_policy(Assume, headless_asker())
//! ```
//!
//! Boxes only ever see `Asker`. Policies are presence/absence of decorators.

pub mod editable;
pub mod options;
pub mod question;
pub mod wire;

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::env::SharedEnv;
use crate::prompter::{
    MultiSelectOptions, PasswordOptions, PromptOption, Prompter, SelectCommon, SingleSelectOptions,
    TextOptions,
};
use crate::{SetupError, SetupResult};

pub use editable::render_editable_question;
pub use options::{option_by_id, option_by_value, required_option_id};
pub use question::{
    AnyQuestion, EditableSelectAnswer, EditableSelectQuestion, EditableSpec, MultiSelectQuestion,
    Question, QuestionKind, SelectOption, Validate,
};
pub use wire::{SetupWireEditable, SetupWireOption, SetupWireQuestion, setup_question_to_wire};

/// The capability boxes see. Pure and flow-agnostic: `Prompter`'s successor.
///
/// The channel speaks `serde_json::Value` so it stays object-safe; boxes
/// recover their rich types with [`ask_as`] / [`ask_many_as`].
#[async_trait]
pub trait Asker: Send + Sync {
    async fn ask(&self, question: &Question) -> SetupResult<Value>;

    /// A single choice whose one row carries an editable string value.
    async fn ask_editable(
        &self,
        question: &EditableSelectQuestion,
    ) -> SetupResult<EditableSelectAnswer>;

    /// The multi-select channel. Paired with [`Asker::ask`] instead of being a
    /// question kind because the answer type differs from the option type.
    async fn ask_many(&self, question: &MultiSelectQuestion) -> SetupResult<Vec<Value>>;
}

/// A shared asker handle: what a flow composes and a box receives.
pub type SharedAsker = Arc<dyn Asker>;

/// A ladder rung: wraps an asker and resolves (or rewrites) some questions.
pub type AskerDecorator = Arc<dyn Fn(SharedAsker) -> SharedAsker + Send + Sync>;

/// Asks `question` and deserializes the answer into the box's rich type.
pub async fn ask_as<T: DeserializeOwned>(asker: &dyn Asker, question: &Question) -> SetupResult<T> {
    let value = asker.ask(question).await?;
    serde_json::from_value(value)
        .map_err(|error| SetupError::message(format!("Answer for \"{}\": {error}", question.key)))
}

/// Asks `question` and deserializes every chosen value.
pub async fn ask_many_as<T: DeserializeOwned>(
    asker: &dyn Asker,
    question: &MultiSelectQuestion,
) -> SetupResult<Vec<T>> {
    let values = asker.ask_many(question).await?;
    values
        .into_iter()
        .map(|value| {
            serde_json::from_value(value).map_err(|error| {
                SetupError::message(format!("Answer for \"{}\": {error}", question.key))
            })
        })
        .collect()
}

/// How a question got its value, so nothing is silently assumed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ResolutionSource {
    Answer,
    Detected,
    Assumed,
    Asked,
    Skipped,
}

/// One announced question outcome.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Resolution {
    pub key: String,
    pub value: Option<Value>,
    pub source: ResolutionSource,
}

/// Every resolution is announced with its source: nothing is silently assumed.
pub trait AskerEvents: Send + Sync {
    fn on_resolved(&self, resolution: Resolution);
}

/// A shared events handle.
pub type SharedEvents = Option<Arc<dyn AskerEvents>>;

/// Records every resolution, for tests and for the `--json` driver.
#[derive(Debug, Default)]
pub struct RecordingEvents(std::sync::Mutex<Vec<Resolution>>);

impl RecordingEvents {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn resolutions(&self) -> Vec<Resolution> {
        self.0.lock().map(|guard| guard.clone()).unwrap_or_default()
    }
}

impl AskerEvents for RecordingEvents {
    fn on_resolved(&self, resolution: Resolution) {
        if let Ok(mut guard) = self.0.lock() {
            guard.push(resolution);
        }
    }
}

fn announce(
    events: &SharedEvents,
    key: &str,
    value: Option<Value>,
    source: ResolutionSource,
) -> Option<Value> {
    if let Some(events) = events {
        events.on_resolved(Resolution {
            key: key.to_string(),
            value: value.clone(),
            source,
        });
    }
    value
}

fn announce_value(
    events: &SharedEvents,
    key: &str,
    value: Value,
    source: ResolutionSource,
) -> Value {
    announce(events, key, Some(value.clone()), source);
    value
}

// ---------------------------------------------------------------------------
// Coercion
// ---------------------------------------------------------------------------

/// Coerces one external answer (an option id, a boolean, or raw text) into the
/// question's rich value.
pub fn coerce_answer(question: &Question, raw: &Value) -> SetupResult<Value> {
    match &question.kind {
        QuestionKind::Select { options, .. } => {
            let id = value_as_string(raw);
            match option_by_id(options, &id) {
                Some(option) => Ok(option.value.clone()),
                None => {
                    let ids = options
                        .iter()
                        .map(|option| option.id.as_str())
                        .collect::<Vec<_>>()
                        .join(", ");
                    Err(SetupError::invalid_answer(
                        &AnyQuestion::Single(question.clone()),
                        format!(
                            "Invalid answer for \"{}\": {id}. Expected one of: {ids}.",
                            question.key
                        ),
                    ))
                }
            }
        }
        QuestionKind::Confirm => {
            let value = match raw {
                Value::Bool(value) => Some(*value),
                Value::String(text) if text == "true" => Some(true),
                Value::String(text) if text == "false" => Some(false),
                _ => None,
            };
            match value {
                Some(value) => Ok(Value::Bool(value)),
                None => Err(SetupError::invalid_answer(
                    &AnyQuestion::Single(question.clone()),
                    format!(
                        "Invalid answer for \"{}\": expected a boolean.",
                        question.key
                    ),
                )),
            }
        }
        QuestionKind::Text { validate, .. } => {
            let value = value_as_string(raw);
            if let Some(validate) = validate
                && let Some(problem) = validate(&value)
            {
                return Err(SetupError::invalid_answer(
                    &AnyQuestion::Single(question.clone()),
                    problem,
                ));
            }
            Ok(Value::String(value))
        }
    }
}

fn value_as_string(raw: &Value) -> String {
    match raw {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// Coerces an external multi-select answer (an array of option ids) into the
/// rich values. Row availability is enforced here because an external answer
/// bypasses the picker that would otherwise enforce it: a disabled id is
/// refused with its reason, and locked values join the answer whether or not
/// they were named.
pub fn coerce_many_answer(question: &MultiSelectQuestion, raw: &Value) -> SetupResult<Vec<Value>> {
    let any = AnyQuestion::Many(question.clone());
    let Value::Array(items) = raw else {
        return Err(SetupError::invalid_answer(
            &any,
            format!(
                "Invalid answer for \"{}\": expected an array of option ids.",
                question.key
            ),
        ));
    };
    let mut values: Vec<Value> = Vec::new();
    for item in items {
        let id = value_as_string(item);
        let Some(option) = option_by_id(&question.options, &id) else {
            let ids = question
                .options
                .iter()
                .map(|option| option.id.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            return Err(SetupError::invalid_answer(
                &any,
                format!(
                    "Invalid answer for \"{}\": {id}. Expected one of: {ids}.",
                    question.key
                ),
            ));
        };
        if option.disabled {
            let reason = option
                .disabled_reason
                .as_ref()
                .map(|reason| format!(" ({reason})"))
                .unwrap_or_default();
            return Err(SetupError::invalid_answer(
                &any,
                format!(
                    "Invalid answer for \"{}\": {id} is unavailable{reason}.",
                    question.key
                ),
            ));
        }
        if !values.contains(&option.value) {
            values.push(option.value.clone());
        }
    }
    for option in &question.options {
        if option.locked && !values.contains(&option.value) {
            values.push(option.value.clone());
        }
    }
    Ok(values)
}

// ---------------------------------------------------------------------------
// Bases
// ---------------------------------------------------------------------------

fn prompt_options(options: &[SelectOption]) -> Vec<PromptOption> {
    options
        .iter()
        .map(|option| PromptOption {
            value: option.id.clone(),
            label: option.label.clone(),
            hint: option.hint.clone(),
            featured: option.featured,
            disabled: option.disabled,
            disabled_reason: option.disabled_reason.clone(),
            locked: option.locked,
            locked_reason: option.locked_reason.clone(),
            ..PromptOption::default()
        })
        .collect()
}

async fn render_question(prompter: &dyn Prompter, question: &Question) -> SetupResult<Value> {
    match &question.kind {
        QuestionKind::Select {
            options,
            search,
            placeholder,
        } => {
            let preselected = question.detected.as_ref().or(question.recommended.as_ref());
            let initial_value = match preselected {
                Some(value) => Some(required_option_id(
                    &question.key,
                    options,
                    value,
                    if question.detected.is_some() {
                        "detected value"
                    } else {
                        "recommendation"
                    },
                )?),
                None => None,
            };
            // The prompter speaks primitive option values, so the rendered
            // option is the id; `coerce_answer` maps it back to the rich value.
            let chosen = prompter
                .select(SingleSelectOptions {
                    common: SelectCommon {
                        message: question.message.clone(),
                        options: prompt_options(options),
                        search: *search,
                        placeholder: placeholder.clone(),
                        ..SelectCommon::default()
                    },
                    initial_value,
                    search_action: None,
                })
                .await?;
            coerce_answer(question, &Value::String(chosen))
        }
        QuestionKind::Confirm => {
            // The prompter has no confirm primitive; the repo idiom is a
            // yes/no single-select.
            let fallback = question
                .detected
                .as_ref()
                .or(question.recommended.as_ref())
                .and_then(|value| value.as_bool());
            let chosen = prompter
                .select(SingleSelectOptions {
                    common: SelectCommon {
                        message: question.message.clone(),
                        options: vec![
                            PromptOption::new("yes", "Yes"),
                            PromptOption::new("no", "No"),
                        ],
                        ..SelectCommon::default()
                    },
                    initial_value: fallback
                        .map(|value| if value { "yes" } else { "no" }.to_string()),
                    search_action: None,
                })
                .await?;
            coerce_answer(question, &Value::Bool(chosen == "yes"))
        }
        QuestionKind::Text {
            validate,
            placeholder,
            sensitive,
            ..
        } => {
            let validator = validate.clone().map(|validate| {
                Arc::new(move |value: &str| validate(value))
                    as Arc<dyn Fn(&str) -> Option<String> + Send + Sync>
            });
            let raw = if *sensitive {
                prompter
                    .password(PasswordOptions {
                        message: question.message.clone(),
                        validate: validator,
                    })
                    .await?
            } else {
                let prefilled = question
                    .detected
                    .as_ref()
                    .or(question.recommended.as_ref())
                    .map(value_as_string);
                prompter
                    .text(TextOptions {
                        message: question.message.clone(),
                        placeholder: placeholder.clone(),
                        default_value: prefilled,
                        validate: validator,
                        notices: Vec::new(),
                    })
                    .await?
            };
            coerce_answer(question, &Value::String(raw))
        }
    }
}

async fn render_many_question(
    prompter: &dyn Prompter,
    question: &MultiSelectQuestion,
) -> SetupResult<Vec<Value>> {
    let premarked = question.detected.as_ref().or(question.recommended.as_ref());
    let role = if question.detected.is_some() {
        "detected value"
    } else {
        "recommendation"
    };
    let initial_values = match premarked {
        Some(values) => values
            .iter()
            .map(|value| required_option_id(&question.key, &question.options, value, role))
            .collect::<SetupResult<Vec<_>>>()?,
        None => Vec::new(),
    };
    let chosen = prompter
        .select_many(MultiSelectOptions {
            common: SelectCommon {
                message: question.message.clone(),
                options: prompt_options(&question.options),
                search: question.search,
                placeholder: question.placeholder.clone(),
                required: question.require_selection,
                ..SelectCommon::default()
            },
            initial_values,
        })
        .await?;
    // No `coerce_many_answer` here: the picker already enforces row
    // availability, and re-judging its output would move box-level guards
    // behind a different error.
    chosen
        .into_iter()
        .map(|id| match option_by_id(&question.options, &id) {
            Some(option) => Ok(option.value.clone()),
            None => Err(SetupError::invalid_answer(
                &AnyQuestion::Many(question.clone()),
                format!(
                    "Invalid answer for \"{}\": {id} is not an option id.",
                    question.key
                ),
            )),
        })
        .collect()
}

/// The interactive base: renders every question through a [`Prompter`],
/// pre-filled with detected/recommended. A user cancel surfaces as
/// [`SetupError::Cancelled`] and propagates to the runner unchanged.
pub struct InteractiveAsker {
    prompter: Arc<dyn Prompter>,
    events: SharedEvents,
}

impl InteractiveAsker {
    pub fn new(prompter: Arc<dyn Prompter>) -> Self {
        Self {
            prompter,
            events: None,
        }
    }

    #[must_use]
    pub fn with_events(mut self, events: Arc<dyn AskerEvents>) -> Self {
        self.events = Some(events);
        self
    }
}

/// Builds the interactive base as a shared asker.
pub fn interactive_asker(prompter: Arc<dyn Prompter>) -> SharedAsker {
    Arc::new(InteractiveAsker::new(prompter))
}

#[async_trait]
impl Asker for InteractiveAsker {
    async fn ask(&self, question: &Question) -> SetupResult<Value> {
        let value = render_question(self.prompter.as_ref(), question).await?;
        if question.internal {
            return Ok(value);
        }
        Ok(announce_value(
            &self.events,
            &question.key,
            value,
            ResolutionSource::Asked,
        ))
    }

    async fn ask_editable(
        &self,
        question: &EditableSelectQuestion,
    ) -> SetupResult<EditableSelectAnswer> {
        let result = render_editable_question(self.prompter.as_ref(), question).await?;
        announce_value(
            &self.events,
            &question.key,
            result.value.clone(),
            ResolutionSource::Asked,
        );
        if let Some(text) = &result.text {
            announce_value(
                &self.events,
                &question.editable.key,
                Value::String(text.clone()),
                ResolutionSource::Asked,
            );
        }
        Ok(result)
    }

    async fn ask_many(&self, question: &MultiSelectQuestion) -> SetupResult<Vec<Value>> {
        let value = render_many_question(self.prompter.as_ref(), question).await?;
        if question.internal {
            return Ok(value);
        }
        announce(
            &self.events,
            &question.key,
            Some(Value::Array(value.clone())),
            ResolutionSource::Asked,
        );
        Ok(value)
    }
}

/// The base for flag/agent stacks: auto-skips non-required questions (announced
/// as "skipped"), refuses required ones structurally with
/// [`SetupError::InteractionRequired`].
#[derive(Default)]
pub struct HeadlessAsker {
    events: SharedEvents,
}

impl HeadlessAsker {
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with_events(mut self, events: Arc<dyn AskerEvents>) -> Self {
        self.events = Some(events);
        self
    }

    // Refusal and skip are mode decisions, not answer-shape decisions, so both
    // channels share one implementation.
    fn refuse(&self, question: AnyQuestion) -> SetupError {
        if question.required() {
            return SetupError::InteractionRequired(Box::new(question));
        }
        let key = question.key().to_string();
        announce(&self.events, &key, None, ResolutionSource::Skipped);
        SetupError::Skipped(key)
    }
}

/// Builds the headless base as a shared asker.
pub fn headless_asker() -> SharedAsker {
    Arc::new(HeadlessAsker::new())
}

#[async_trait]
impl Asker for HeadlessAsker {
    async fn ask(&self, question: &Question) -> SetupResult<Value> {
        Err(self.refuse(AnyQuestion::Single(question.clone())))
    }

    async fn ask_editable(
        &self,
        question: &EditableSelectQuestion,
    ) -> SetupResult<EditableSelectAnswer> {
        Err(self.refuse(AnyQuestion::Editable(question.clone())))
    }

    async fn ask_many(&self, question: &MultiSelectQuestion) -> SetupResult<Vec<Value>> {
        Err(self.refuse(AnyQuestion::Many(question.clone())))
    }
}

// ---------------------------------------------------------------------------
// Decorators
// ---------------------------------------------------------------------------

/// Pre-answers by question key (flags, config, agent tool args), validated
/// against the question they answer. Unmatched questions fall through.
pub struct WithAnswers {
    inner: SharedAsker,
    answers: BTreeMap<String, Value>,
    events: SharedEvents,
    env: SharedEnv,
}

impl WithAnswers {
    pub fn new(inner: SharedAsker, answers: BTreeMap<String, Value>, env: SharedEnv) -> Self {
        Self {
            inner,
            answers,
            events: None,
            env,
        }
    }

    #[must_use]
    pub fn with_events(mut self, events: Arc<dyn AskerEvents>) -> Self {
        self.events = Some(events);
        self
    }
}

/// Wraps `inner` with pre-supplied answers.
pub fn with_answers(
    inner: SharedAsker,
    answers: BTreeMap<String, Value>,
    env: SharedEnv,
) -> SharedAsker {
    Arc::new(WithAnswers::new(inner, answers, env))
}

#[async_trait]
impl Asker for WithAnswers {
    async fn ask(&self, question: &Question) -> SetupResult<Value> {
        if let Some(raw) = self.answers.get(&question.key) {
            let value = coerce_answer(question, raw)?;
            return Ok(announce_value(
                &self.events,
                &question.key,
                value,
                ResolutionSource::Answer,
            ));
        }
        if question.is_sensitive()
            && let Some(variable) = question.environment()
        {
            if let Some(value) = self.env.var(variable) {
                return coerce_answer(question, &Value::String(value));
            }
            return match self.inner.ask(question).await {
                Err(SetupError::InteractionRequired(_)) => Err(SetupError::PrerequisiteRequired(
                    Box::new(crate::error::SetupPrerequisite::Environment {
                        code: question.key.clone(),
                        message: format!("Set {variable}, then retry setup."),
                        variable: variable.to_string(),
                        sensitive: true,
                    }),
                )),
                other => other,
            };
        }
        self.inner.ask(question).await
    }

    async fn ask_editable(
        &self,
        question: &EditableSelectQuestion,
    ) -> SetupResult<EditableSelectAnswer> {
        let Some(raw) = self.answers.get(&question.key) else {
            return self.inner.ask_editable(question).await;
        };
        let selection = coerce_answer(
            &Question::select(
                question.key.clone(),
                question.message.clone(),
                question.options.clone(),
            ),
            raw,
        )?;
        announce_value(
            &self.events,
            &question.key,
            selection.clone(),
            ResolutionSource::Answer,
        );
        if selection != question.editable.value {
            return Ok(EditableSelectAnswer {
                value: selection,
                text: None,
            });
        }
        let Some(raw_text) = self.answers.get(&question.editable.key) else {
            let label = option_by_value(&question.options, &selection)
                .map(|option| option.label.clone())
                .unwrap_or_else(|| question.message.clone());
            let mut text_question = Question::text(question.editable.key.clone(), label)
                .required(question.required)
                .recommended(question.editable.recommended.clone());
            if let Some(validate) = question.editable.validate.clone()
                && let QuestionKind::Text { validate: slot, .. } = &mut text_question.kind
            {
                *slot = Some(validate);
            }
            let value = self.inner.ask(&text_question).await?;
            return Ok(EditableSelectAnswer {
                value: selection,
                text: Some(value_as_string(&value).trim().to_string()),
            });
        };
        let raw_text = value_as_string(raw_text);
        if let Some(validate) = &question.editable.validate
            && let Some(problem) = validate(&raw_text)
        {
            return Err(SetupError::invalid_answer(
                &AnyQuestion::Single(
                    Question::text(
                        question.editable.key.clone(),
                        question.editable.label.clone(),
                    )
                    .required(question.required),
                ),
                problem,
            ));
        }
        let value = raw_text.trim().to_string();
        announce_value(
            &self.events,
            &question.editable.key,
            Value::String(value.clone()),
            ResolutionSource::Answer,
        );
        Ok(EditableSelectAnswer {
            value: selection,
            text: Some(value),
        })
    }

    async fn ask_many(&self, question: &MultiSelectQuestion) -> SetupResult<Vec<Value>> {
        if let Some(raw) = self.answers.get(&question.key) {
            let value = coerce_many_answer(question, raw)?;
            announce(
                &self.events,
                &question.key,
                Some(Value::Array(value.clone())),
                ResolutionSource::Answer,
            );
            return Ok(value);
        }
        self.inner.ask_many(question).await
    }
}

/// Flow-level opt-in to requiredness by key: the flow declares which questions
/// it cannot proceed without, boxes stay oblivious.
pub struct WithRequired {
    inner: SharedAsker,
    keys: Vec<String>,
}

impl WithRequired {
    pub fn new(inner: SharedAsker, keys: Vec<String>) -> Self {
        Self { inner, keys }
    }

    fn marks(&self, key: &str) -> bool {
        self.keys.iter().any(|candidate| candidate == key)
    }
}

/// Wraps `inner` with a flow-level requiredness opt-in.
pub fn with_required(inner: SharedAsker, keys: Vec<String>) -> SharedAsker {
    Arc::new(WithRequired::new(inner, keys))
}

#[async_trait]
impl Asker for WithRequired {
    async fn ask(&self, question: &Question) -> SetupResult<Value> {
        if !question.required && self.marks(&question.key) {
            let mut promoted = question.clone();
            promoted.required = true;
            return self.inner.ask(&promoted).await;
        }
        self.inner.ask(question).await
    }

    async fn ask_editable(
        &self,
        question: &EditableSelectQuestion,
    ) -> SetupResult<EditableSelectAnswer> {
        if !question.required && self.marks(&question.key) {
            let mut promoted = question.clone();
            promoted.required = true;
            return self.inner.ask_editable(&promoted).await;
        }
        self.inner.ask_editable(question).await
    }

    async fn ask_many(&self, question: &MultiSelectQuestion) -> SetupResult<Vec<Value>> {
        if !question.required && self.marks(&question.key) {
            let mut promoted = question.clone();
            promoted.required = true;
            return self.inner.ask_many(&promoted).await;
        }
        self.inner.ask_many(question).await
    }
}

/// The two detected/recommended rungs of the ladder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnswerPolicy {
    /// Turns a detected value into a one-keystroke confirm.
    ConfirmDetected,
    /// Takes detected or recommended silently but announced, skips the
    /// non-required unknowable, escalates only required unknowables.
    Assume,
}

/// The detected/recommended rungs.
pub struct WithPolicy {
    inner: SharedAsker,
    policy: AnswerPolicy,
    events: SharedEvents,
}

impl WithPolicy {
    pub fn new(inner: SharedAsker, policy: AnswerPolicy) -> Self {
        Self {
            inner,
            policy,
            events: None,
        }
    }

    #[must_use]
    pub fn with_events(mut self, events: Arc<dyn AskerEvents>) -> Self {
        self.events = Some(events);
        self
    }

    async fn confirm_detected(&self, key: &str) -> SetupResult<bool> {
        let confirmation = Question::confirm(
            key.to_string(),
            format!("Use the detected value for \"{key}\"?"),
        )
        .internal(true);
        Ok(self
            .inner
            .ask(&confirmation)
            .await?
            .as_bool()
            .unwrap_or(false))
    }
}

/// Wraps `inner` with a detected/recommended policy.
pub fn with_policy(inner: SharedAsker, policy: AnswerPolicy) -> SharedAsker {
    Arc::new(WithPolicy::new(inner, policy))
}

#[async_trait]
impl Asker for WithPolicy {
    async fn ask(&self, question: &Question) -> SetupResult<Value> {
        if self.policy == AnswerPolicy::Assume {
            if let Some(detected) = &question.detected {
                if let QuestionKind::Select { options, .. } = &question.kind {
                    required_option_id(&question.key, options, detected, "detected value")?;
                }
                return Ok(announce_value(
                    &self.events,
                    &question.key,
                    detected.clone(),
                    ResolutionSource::Detected,
                ));
            }
            if let Some(recommended) = &question.recommended {
                if let QuestionKind::Select { options, .. } = &question.kind {
                    required_option_id(&question.key, options, recommended, "recommendation")?;
                }
                return Ok(announce_value(
                    &self.events,
                    &question.key,
                    recommended.clone(),
                    ResolutionSource::Assumed,
                ));
            }
            // Assume minimizes interaction: the unknowable is skipped when the
            // question allows it, and only required questions reach the inner rung.
            if !question.required {
                announce(&self.events, &question.key, None, ResolutionSource::Skipped);
                return Err(SetupError::Skipped(question.key.clone()));
            }
            return self.inner.ask(question).await;
        }
        if let Some(detected) = &question.detected
            && self.confirm_detected(&question.key).await?
        {
            return Ok(announce_value(
                &self.events,
                &question.key,
                detected.clone(),
                ResolutionSource::Detected,
            ));
        }
        self.inner.ask(question).await
    }

    async fn ask_editable(
        &self,
        question: &EditableSelectQuestion,
    ) -> SetupResult<EditableSelectAnswer> {
        let Some(recommended) = &question.recommended else {
            return self.inner.ask_editable(question).await;
        };
        if self.policy != AnswerPolicy::Assume {
            return self.inner.ask_editable(question).await;
        }
        required_option_id(
            &question.key,
            &question.options,
            &question.editable.value,
            "configured editable value",
        )?;
        required_option_id(
            &question.key,
            &question.options,
            recommended,
            "recommendation",
        )?;
        let result = if *recommended == question.editable.value {
            EditableSelectAnswer {
                value: recommended.clone(),
                text: Some(question.editable.recommended.clone()),
            }
        } else {
            EditableSelectAnswer {
                value: recommended.clone(),
                text: None,
            }
        };
        announce_value(
            &self.events,
            &question.key,
            result.value.clone(),
            ResolutionSource::Assumed,
        );
        if let Some(text) = &result.text {
            announce_value(
                &self.events,
                &question.editable.key,
                Value::String(text.clone()),
                ResolutionSource::Assumed,
            );
        }
        Ok(result)
    }

    async fn ask_many(&self, question: &MultiSelectQuestion) -> SetupResult<Vec<Value>> {
        if self.policy == AnswerPolicy::Assume {
            if let Some(detected) = &question.detected {
                for value in detected {
                    required_option_id(&question.key, &question.options, value, "detected value")?;
                }
                announce(
                    &self.events,
                    &question.key,
                    Some(Value::Array(detected.clone())),
                    ResolutionSource::Detected,
                );
                return Ok(detected.clone());
            }
            if let Some(recommended) = &question.recommended {
                for value in recommended {
                    required_option_id(&question.key, &question.options, value, "recommendation")?;
                }
                announce(
                    &self.events,
                    &question.key,
                    Some(Value::Array(recommended.clone())),
                    ResolutionSource::Assumed,
                );
                return Ok(recommended.clone());
            }
            if !question.required {
                announce(&self.events, &question.key, None, ResolutionSource::Skipped);
                return Err(SetupError::Skipped(question.key.clone()));
            }
            return self.inner.ask_many(question).await;
        }
        if let Some(detected) = &question.detected {
            // The confirm covers the detected SET in one keystroke; declining
            // it falls through to the full picker.
            if self.confirm_detected(&question.key).await? {
                announce(
                    &self.events,
                    &question.key,
                    Some(Value::Array(detected.clone())),
                    ResolutionSource::Detected,
                );
                return Ok(detected.clone());
            }
        }
        self.inner.ask_many(question).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::colors::{NoColors, PromptColors};
    use crate::env::MapEnv;
    use crate::prompter::{
        AcknowledgeOptions, EditableSelectOptions, EditableSelectResult, NoteTone, PrompterLog,
    };
    use serde_json::json;
    use std::sync::Mutex;

    // ---- fakes ---------------------------------------------------------

    /// Proves a rung resolved the question without reaching the rung below
    /// (eve `untouchableAsker`).
    struct UntouchableAsker;

    #[async_trait]
    impl Asker for UntouchableAsker {
        async fn ask(&self, question: &Question) -> SetupResult<Value> {
            panic!("untouchable_asker was asked \"{}\"", question.key)
        }
        async fn ask_editable(
            &self,
            question: &EditableSelectQuestion,
        ) -> SetupResult<EditableSelectAnswer> {
            panic!("untouchable_asker was asked \"{}\"", question.key)
        }
        async fn ask_many(&self, question: &MultiSelectQuestion) -> SetupResult<Vec<Value>> {
            panic!("untouchable_asker was asked \"{}\"", question.key)
        }
    }

    fn untouchable_asker() -> SharedAsker {
        Arc::new(UntouchableAsker)
    }

    fn recording_events() -> Arc<RecordingEvents> {
        Arc::new(RecordingEvents::new())
    }

    fn sources(events: &RecordingEvents) -> Vec<ResolutionSource> {
        events
            .resolutions()
            .into_iter()
            .map(|resolution| resolution.source)
            .collect()
    }

    /// A prompter that replays scripted answers and records every call
    /// (eve `createFakePrompter`).
    #[derive(Default)]
    struct FakePrompter {
        single_answers: Mutex<std::collections::VecDeque<String>>,
        multiple_answers: Mutex<std::collections::VecDeque<Vec<String>>>,
        text_answers: Mutex<std::collections::VecDeque<String>>,
        password_answers: Mutex<std::collections::VecDeque<String>>,
        editable_answers: Mutex<std::collections::VecDeque<EditableSelectResult>>,
        cancel_on_select: bool,
        single_calls: Mutex<Vec<SingleSelectOptions>>,
        multiple_calls: Mutex<Vec<MultiSelectOptions>>,
        text_calls: Mutex<Vec<TextOptions>>,
        password_calls: Mutex<Vec<PasswordOptions>>,
        editable_calls: Mutex<Vec<EditableSelectOptions>>,
        log: FakeLog,
    }

    #[derive(Default)]
    struct FakeLog;

    impl PrompterLog for FakeLog {
        fn message(&self, _text: &str) {}
        fn info(&self, _text: &str) {}
        fn success(&self, _text: &str) {}
        fn warning(&self, _text: &str) {}
        fn error(&self, _text: &str) {}
        fn command_output(&self, _text: &str) {}
    }

    impl FakePrompter {
        fn new() -> Self {
            Self::default()
        }

        fn with_single<I: IntoIterator<Item = S>, S: Into<String>>(mut self, answers: I) -> Self {
            self.single_answers = Mutex::new(answers.into_iter().map(Into::into).collect());
            self
        }

        fn with_multiple(mut self, answers: Vec<Vec<&str>>) -> Self {
            self.multiple_answers = Mutex::new(
                answers
                    .into_iter()
                    .map(|set| set.into_iter().map(str::to_string).collect())
                    .collect(),
            );
            self
        }

        fn with_text<I: IntoIterator<Item = S>, S: Into<String>>(mut self, answers: I) -> Self {
            self.text_answers = Mutex::new(answers.into_iter().map(Into::into).collect());
            self
        }

        fn with_password<I: IntoIterator<Item = S>, S: Into<String>>(mut self, answers: I) -> Self {
            self.password_answers = Mutex::new(answers.into_iter().map(Into::into).collect());
            self
        }

        fn with_editable(mut self, answers: Vec<EditableSelectResult>) -> Self {
            self.editable_answers = Mutex::new(answers.into_iter().collect());
            self
        }

        fn cancelling(mut self) -> Self {
            self.cancel_on_select = true;
            self
        }

        fn single_calls(&self) -> Vec<SingleSelectOptions> {
            self.single_calls.lock().expect("lock").clone()
        }

        fn multiple_calls(&self) -> Vec<MultiSelectOptions> {
            self.multiple_calls.lock().expect("lock").clone()
        }

        fn text_calls(&self) -> Vec<TextOptions> {
            self.text_calls.lock().expect("lock").clone()
        }

        fn password_calls(&self) -> Vec<PasswordOptions> {
            self.password_calls.lock().expect("lock").clone()
        }

        fn editable_calls(&self) -> Vec<EditableSelectOptions> {
            self.editable_calls.lock().expect("lock").clone()
        }
    }

    #[async_trait]
    impl Prompter for FakePrompter {
        async fn text(&self, opts: TextOptions) -> SetupResult<String> {
            self.text_calls.lock().expect("lock").push(opts);
            Ok(self
                .text_answers
                .lock()
                .expect("lock")
                .pop_front()
                .unwrap_or_default())
        }

        async fn password(&self, opts: PasswordOptions) -> SetupResult<String> {
            self.password_calls.lock().expect("lock").push(opts);
            Ok(self
                .password_answers
                .lock()
                .expect("lock")
                .pop_front()
                .unwrap_or_default())
        }

        async fn select(&self, opts: SingleSelectOptions) -> SetupResult<String> {
            if self.cancel_on_select {
                return Err(SetupError::Cancelled);
            }
            self.single_calls.lock().expect("lock").push(opts);
            Ok(self
                .single_answers
                .lock()
                .expect("lock")
                .pop_front()
                .unwrap_or_default())
        }

        async fn select_many(&self, opts: MultiSelectOptions) -> SetupResult<Vec<String>> {
            self.multiple_calls.lock().expect("lock").push(opts);
            Ok(self
                .multiple_answers
                .lock()
                .expect("lock")
                .pop_front()
                .unwrap_or_default())
        }

        async fn select_editable(
            &self,
            opts: EditableSelectOptions,
        ) -> SetupResult<Option<EditableSelectResult>> {
            let answer = self.editable_answers.lock().expect("lock").pop_front();
            self.editable_calls.lock().expect("lock").push(opts);
            Ok(answer)
        }

        async fn acknowledge(&self, _opts: AcknowledgeOptions) -> SetupResult<()> {
            Ok(())
        }

        fn note(&self, _message: &str, _title: Option<&str>, _tone: NoteTone) {}
        fn intro(&self, _title: &str, _subtitle: Option<&str>) {}
        fn outro(&self, _message: &str) {}

        fn log(&self) -> &dyn PrompterLog {
            &self.log
        }
    }

    // ---- fixtures ------------------------------------------------------

    fn red() -> Value {
        json!({ "hex": "#f00" })
    }

    fn blue() -> Value {
        json!({ "hex": "#00f" })
    }

    fn green() -> Value {
        json!({ "hex": "#0f0" })
    }

    fn white() -> Value {
        json!({ "hex": "#fff" })
    }

    fn color_options() -> Vec<SelectOption> {
        vec![
            SelectOption::new("red", "Red", red()).hint("warm"),
            SelectOption::new("blue", "Blue", blue()),
        ]
    }

    fn color_question() -> Question {
        Question::select("color", "Pick a color", color_options())
    }

    fn color_multi_options() -> Vec<SelectOption> {
        vec![
            SelectOption::new("red", "Red", red()).hint("warm"),
            SelectOption::new("blue", "Blue", blue()),
            SelectOption::new("green", "Green", green()).disabled("out of stock"),
            SelectOption::new("white", "White", white()).locked("always included"),
        ]
    }

    fn colors_question() -> MultiSelectQuestion {
        MultiSelectQuestion::new("colors", "Pick colors", color_multi_options())
    }

    fn editable_question() -> EditableSelectQuestion {
        EditableSelectQuestion {
            key: "color".to_string(),
            message: "Pick a color".to_string(),
            options: color_options(),
            recommended: None,
            required: false,
            editable: EditableSpec {
                key: "color-name".to_string(),
                value: red(),
                label: "Name".to_string(),
                recommended: "scarlet".to_string(),
                validate: None,
            },
        }
    }

    // ---- interactive_asker ---------------------------------------------

    mod interactive_asker_tests {
        use super::*;

        #[tokio::test]
        async fn renders_a_select_through_the_prompter_by_option_id_and_maps_back_to_the_rich_value()
         {
            let prompter = Arc::new(FakePrompter::new().with_single(["blue"]));
            let events = recording_events();
            let asker = InteractiveAsker::new(Arc::clone(&prompter) as Arc<dyn Prompter>)
                .with_events(Arc::clone(&events) as Arc<dyn AskerEvents>);

            let value = asker.ask(&color_question()).await.expect("ask");

            assert_eq!(value, blue());
            let call = &prompter.single_calls()[0];
            assert_eq!(call.common.message, "Pick a color");
            assert_eq!(
                call.common
                    .options
                    .iter()
                    .map(|option| (
                        option.value.clone(),
                        option.label.clone(),
                        option.hint.clone()
                    ))
                    .collect::<Vec<_>>(),
                vec![
                    (
                        "red".to_string(),
                        "Red".to_string(),
                        Some("warm".to_string())
                    ),
                    ("blue".to_string(), "Blue".to_string(), None)
                ]
            );
            assert_eq!(
                events.resolutions(),
                vec![Resolution {
                    key: "color".to_string(),
                    value: Some(blue()),
                    source: ResolutionSource::Asked
                }]
            );
        }

        #[tokio::test]
        async fn pre_selects_detected_over_recommended_and_forwards_the_presentation_hints() {
            let prompter = Arc::new(FakePrompter::new().with_single(["red"]));
            let asker = InteractiveAsker::new(Arc::clone(&prompter) as Arc<dyn Prompter>);

            asker
                .ask(
                    &color_question()
                        .detected(blue())
                        .recommended(red())
                        .search(true)
                        .placeholder("filter"),
                )
                .await
                .expect("ask");

            let call = &prompter.single_calls()[0];
            assert_eq!(call.initial_value.as_deref(), Some("blue"));
            assert!(call.common.search);
            assert_eq!(call.common.placeholder.as_deref(), Some("filter"));
        }

        #[tokio::test]
        async fn preserves_an_editable_select_as_one_interactive_prompter_control() {
            let prompter =
                Arc::new(
                    FakePrompter::new().with_editable(vec![EditableSelectResult::Edited {
                        value: "red".to_string(),
                        text: "crimson".to_string(),
                    }]),
                );
            let events = recording_events();
            let asker = InteractiveAsker::new(Arc::clone(&prompter) as Arc<dyn Prompter>)
                .with_events(Arc::clone(&events) as Arc<dyn AskerEvents>);

            let mut question = editable_question();
            question.recommended = Some(red());
            question.required = true;
            let value = asker.ask_editable(&question).await.expect("ask");

            assert_eq!(
                value,
                EditableSelectAnswer {
                    value: red(),
                    text: Some("crimson".to_string())
                }
            );
            let call = &prompter.editable_calls()[0];
            assert_eq!(call.single.common.message, "Pick a color");
            assert_eq!(call.single.initial_value.as_deref(), Some("red"));
            assert_eq!(call.editable_value, "red");
            assert_eq!(call.editable_default, "scarlet");
            assert_eq!(
                events.resolutions(),
                vec![
                    Resolution {
                        key: "color".to_string(),
                        value: Some(red()),
                        source: ResolutionSource::Asked
                    },
                    Resolution {
                        key: "color-name".to_string(),
                        value: Some(Value::String("crimson".to_string())),
                        source: ResolutionSource::Asked
                    }
                ]
            );
        }

        #[tokio::test]
        async fn falls_back_to_select_then_text_when_inline_editing_is_unavailable() {
            let prompter = Arc::new(
                FakePrompter::new()
                    .with_single(["red"])
                    .with_text([" crimson "]),
            );
            let asker = InteractiveAsker::new(prompter as Arc<dyn Prompter>);

            let mut question = editable_question();
            question.recommended = Some(red());
            let value = asker.ask_editable(&question).await.expect("ask");

            assert_eq!(
                value,
                EditableSelectAnswer {
                    value: red(),
                    text: Some("crimson".to_string())
                }
            );
        }

        #[tokio::test]
        async fn rejects_a_select_recommendation_that_is_not_one_of_its_options() {
            let prompter = Arc::new(FakePrompter::new().with_single(["red"]));
            let asker = InteractiveAsker::new(prompter as Arc<dyn Prompter>);

            let error = asker
                .ask(&color_question().recommended(json!({ "hex": "#bad" })))
                .await
                .expect_err("invalid recommendation");
            assert_eq!(
                error.to_string(),
                "Question \"color\" has a recommendation that is not one of its options."
            );
        }

        #[tokio::test]
        async fn renders_a_confirm_as_the_repos_yes_no_select_and_returns_a_boolean() {
            let prompter = Arc::new(FakePrompter::new().with_single(["yes"]));
            let asker = InteractiveAsker::new(Arc::clone(&prompter) as Arc<dyn Prompter>);

            let value = asker
                .ask(&Question::confirm("deploy", "Deploy now?").detected(false))
                .await
                .expect("ask");

            assert_eq!(value, Value::Bool(true));
            let call = &prompter.single_calls()[0];
            assert_eq!(call.common.message, "Deploy now?");
            assert_eq!(
                call.common
                    .options
                    .iter()
                    .map(|option| (option.value.clone(), option.label.clone()))
                    .collect::<Vec<_>>(),
                vec![
                    ("yes".to_string(), "Yes".to_string()),
                    ("no".to_string(), "No".to_string())
                ]
            );
            assert_eq!(call.initial_value.as_deref(), Some("no"));
        }

        #[tokio::test]
        async fn renders_text_with_the_questions_default_and_validate() {
            let prompter = Arc::new(FakePrompter::new().with_text(["valid-name"]));
            let asker = InteractiveAsker::new(Arc::clone(&prompter) as Arc<dyn Prompter>);

            let value = asker
                .ask(
                    &Question::text("name", "Project name?")
                        .recommended("my-agent")
                        .validate(|raw| raw.contains(' ').then(|| "No spaces.".to_string())),
                )
                .await
                .expect("ask");

            assert_eq!(value, Value::String("valid-name".to_string()));
            let call = &prompter.text_calls()[0];
            assert_eq!(call.message, "Project name?");
            assert_eq!(call.default_value.as_deref(), Some("my-agent"));
            assert!(call.validate.is_some());
        }

        #[tokio::test]
        async fn routes_sensitive_text_through_the_password_prompt() {
            let prompter = Arc::new(FakePrompter::new().with_password(["s3cret"]));
            let asker = InteractiveAsker::new(Arc::clone(&prompter) as Arc<dyn Prompter>);

            let value = asker
                .ask(&Question::secret(
                    "apiKey",
                    "Gateway key?",
                    "ADAM_GATEWAY_API_KEY",
                ))
                .await
                .expect("ask");

            assert_eq!(value, Value::String("s3cret".to_string()));
            assert_eq!(prompter.password_calls()[0].message, "Gateway key?");
        }

        #[tokio::test]
        async fn lets_the_prompters_cancel_propagate_unchanged() {
            let prompter = Arc::new(FakePrompter::new().cancelling());
            let asker = InteractiveAsker::new(prompter as Arc<dyn Prompter>);

            let error = asker.ask(&color_question()).await.expect_err("cancelled");
            assert!(error.is_cancellation());
        }

        #[tokio::test]
        async fn renders_a_multi_select_through_the_checklist_and_maps_ids_back_to_rich_values() {
            let prompter = Arc::new(FakePrompter::new().with_multiple(vec![vec!["blue", "white"]]));
            let events = recording_events();
            let asker = InteractiveAsker::new(Arc::clone(&prompter) as Arc<dyn Prompter>)
                .with_events(Arc::clone(&events) as Arc<dyn AskerEvents>);

            let value = asker.ask_many(&colors_question()).await.expect("ask");

            assert_eq!(value, vec![blue(), white()]);
            let call = &prompter.multiple_calls()[0];
            assert_eq!(call.common.message, "Pick colors");
            let options = &call.common.options;
            assert_eq!(options[0].value, "red");
            assert_eq!(options[0].hint.as_deref(), Some("warm"));
            assert_eq!(options[1].value, "blue");
            assert_eq!(options[2].value, "green");
            assert!(options[2].disabled);
            assert_eq!(options[2].disabled_reason.as_deref(), Some("out of stock"));
            assert_eq!(options[3].value, "white");
            assert!(options[3].locked);
            assert_eq!(options[3].locked_reason.as_deref(), Some("always included"));
            assert_eq!(
                events.resolutions(),
                vec![Resolution {
                    key: "colors".to_string(),
                    value: Some(Value::Array(vec![blue(), white()])),
                    source: ResolutionSource::Asked
                }]
            );
        }

        #[tokio::test]
        async fn pre_marks_detected_over_recommended_and_forwards_the_multi_select_hints() {
            let prompter = Arc::new(FakePrompter::new().with_multiple(vec![vec!["red"]]));
            let asker = InteractiveAsker::new(Arc::clone(&prompter) as Arc<dyn Prompter>);

            asker
                .ask_many(
                    &colors_question()
                        .detected(vec![blue()])
                        .recommended(vec![red()])
                        .require_selection(true)
                        .search(true)
                        .placeholder("filter"),
                )
                .await
                .expect("ask");

            let call = &prompter.multiple_calls()[0];
            assert_eq!(call.initial_values, vec!["blue".to_string()]);
            assert!(call.common.required);
            assert!(call.common.search);
            assert_eq!(call.common.placeholder.as_deref(), Some("filter"));
        }
    }

    // ---- headless_asker -------------------------------------------------

    mod headless_asker_tests {
        use super::*;

        #[tokio::test]
        async fn auto_skips_a_non_required_question_with_a_skipped_notice() {
            let events = recording_events();
            let asker =
                HeadlessAsker::new().with_events(Arc::clone(&events) as Arc<dyn AskerEvents>);

            let error = asker.ask(&color_question()).await.expect_err("skipped");
            assert!(matches!(error, SetupError::Skipped(key) if key == "color"));
            assert_eq!(
                events.resolutions(),
                vec![Resolution {
                    key: "color".to_string(),
                    value: None,
                    source: ResolutionSource::Skipped
                }]
            );
        }

        #[tokio::test]
        async fn refuses_a_required_question_with_the_full_question_attached() {
            let question = color_question().required(true);
            let error = HeadlessAsker::new()
                .ask(&question)
                .await
                .expect_err("required");
            assert_eq!(
                error.to_string(),
                "Interaction required for \"color\": Pick a color"
            );
            assert_eq!(error.question(), Some(&AnyQuestion::Single(question)));
        }

        #[tokio::test]
        async fn auto_skips_a_non_required_multi_select_with_a_skipped_notice() {
            let events = recording_events();
            let asker =
                HeadlessAsker::new().with_events(Arc::clone(&events) as Arc<dyn AskerEvents>);

            let error = asker
                .ask_many(&colors_question())
                .await
                .expect_err("skipped");
            assert!(matches!(error, SetupError::Skipped(key) if key == "colors"));
            assert_eq!(
                events.resolutions(),
                vec![Resolution {
                    key: "colors".to_string(),
                    value: None,
                    source: ResolutionSource::Skipped
                }]
            );
        }

        #[tokio::test]
        async fn refuses_a_required_multi_select_with_the_full_question_attached() {
            let question = colors_question().required(true);
            let error = HeadlessAsker::new()
                .ask_many(&question)
                .await
                .expect_err("required");
            assert_eq!(
                error.to_string(),
                "Interaction required for \"colors\": Pick colors"
            );
            assert_eq!(error.question(), Some(&AnyQuestion::Many(question)));
        }
    }

    // ---- with_answers ---------------------------------------------------

    mod with_answers_tests {
        use super::*;

        fn answers(pairs: &[(&str, Value)]) -> BTreeMap<String, Value> {
            pairs
                .iter()
                .map(|(key, value)| ((*key).to_string(), value.clone()))
                .collect()
        }

        fn token_question() -> Question {
            Question::secret("token", "Token", "DISCORD_BOT_TOKEN").required(true)
        }

        #[tokio::test]
        async fn prefers_an_explicit_sensitive_answer_over_its_environment_variable() {
            let env = Arc::new(MapEnv::new().with("DISCORD_BOT_TOKEN", "environment-token"));
            let asker = with_answers(
                headless_asker(),
                answers(&[("token", json!("answer-token"))]),
                env,
            );
            assert_eq!(
                asker.ask(&token_question()).await.expect("ask"),
                Value::String("answer-token".to_string())
            );
        }

        #[tokio::test]
        async fn uses_an_environment_backed_secret_headlessly_and_refuses_when_absent() {
            let present = with_answers(
                headless_asker(),
                BTreeMap::new(),
                Arc::new(MapEnv::new().with("DISCORD_BOT_TOKEN", "environment-token")),
            );
            assert_eq!(
                present.ask(&token_question()).await.expect("ask"),
                Value::String("environment-token".to_string())
            );

            let absent = with_answers(headless_asker(), BTreeMap::new(), Arc::new(MapEnv::new()));
            let error = absent
                .ask(&token_question())
                .await
                .expect_err("prerequisite");
            let SetupError::PrerequisiteRequired(prerequisite) = error else {
                panic!("expected a prerequisite");
            };
            assert!(matches!(
                *prerequisite,
                crate::error::SetupPrerequisite::Environment { ref variable, .. }
                    if variable == "DISCORD_BOT_TOKEN"
            ));
        }

        #[tokio::test]
        async fn resolves_a_matching_key_without_reaching_the_inner_rung() {
            let events = recording_events();
            let asker = Arc::new(
                WithAnswers::new(
                    untouchable_asker(),
                    answers(&[("color", json!("red"))]),
                    Arc::new(MapEnv::new()),
                )
                .with_events(Arc::clone(&events) as Arc<dyn AskerEvents>),
            );

            let value = asker.ask(&color_question()).await.expect("ask");

            assert_eq!(value, red());
            assert_eq!(
                events.resolutions(),
                vec![Resolution {
                    key: "color".to_string(),
                    value: Some(red()),
                    source: ResolutionSource::Answer
                }]
            );
        }

        #[tokio::test]
        async fn rejects_an_answer_the_question_does_not_accept_naming_the_alternatives() {
            let asker = with_answers(
                untouchable_asker(),
                answers(&[("color", json!("green"))]),
                Arc::new(MapEnv::new()),
            );

            let error = asker.ask(&color_question()).await.expect_err("invalid");
            assert_eq!(
                error.to_string(),
                "Invalid answer for \"color\": green. Expected one of: red, blue."
            );
            assert!(matches!(error, SetupError::InvalidAnswer { .. }));
        }

        #[tokio::test]
        async fn coerces_confirm_strings_and_validates_text_answers() {
            let asker = with_answers(
                untouchable_asker(),
                answers(&[("deploy", json!("false")), ("name", json!("has space"))]),
                Arc::new(MapEnv::new()),
            );

            assert_eq!(
                asker
                    .ask(&Question::confirm("deploy", "Deploy now?"))
                    .await
                    .expect("ask"),
                Value::Bool(false)
            );
            let error = asker
                .ask(
                    &Question::text("name", "Project name?")
                        .validate(|raw| raw.contains(' ').then(|| "No spaces.".to_string())),
                )
                .await
                .expect_err("invalid");
            assert_eq!(error.to_string(), "No spaces.");
        }

        #[tokio::test]
        async fn falls_through_on_an_unmatched_key() {
            let asker = with_answers(
                headless_asker(),
                answers(&[("other", json!("x"))]),
                Arc::new(MapEnv::new()),
            );

            assert!(matches!(
                asker.ask(&color_question()).await,
                Err(SetupError::Skipped(_))
            ));
            assert!(matches!(
                asker.ask_many(&colors_question()).await,
                Err(SetupError::Skipped(_))
            ));
        }

        #[tokio::test]
        async fn resolves_a_multi_select_answer_of_option_ids_without_reaching_the_inner_rung() {
            let events = recording_events();
            let asker = Arc::new(
                WithAnswers::new(
                    untouchable_asker(),
                    answers(&[("colors", json!(["blue", "red"]))]),
                    Arc::new(MapEnv::new()),
                )
                .with_events(Arc::clone(&events) as Arc<dyn AskerEvents>),
            );

            let value = asker.ask_many(&colors_question()).await.expect("ask");

            // The locked value joins the answer even though it was not named,
            // exactly as the interactive picker always returns its locked rows.
            assert_eq!(value, vec![blue(), red(), white()]);
            assert_eq!(
                events.resolutions(),
                vec![Resolution {
                    key: "colors".to_string(),
                    value: Some(Value::Array(vec![blue(), red(), white()])),
                    source: ResolutionSource::Answer
                }]
            );
        }

        #[tokio::test]
        async fn resolves_an_editable_selection_and_its_text_from_separate_stable_keys() {
            let events = recording_events();
            let asker = Arc::new(
                WithAnswers::new(
                    untouchable_asker(),
                    answers(&[("color", json!("red")), ("color-name", json!("crimson"))]),
                    Arc::new(MapEnv::new()),
                )
                .with_events(Arc::clone(&events) as Arc<dyn AskerEvents>),
            );

            let mut question = editable_question();
            question.required = true;
            let value = asker.ask_editable(&question).await.expect("ask");

            assert_eq!(
                value,
                EditableSelectAnswer {
                    value: red(),
                    text: Some("crimson".to_string())
                }
            );
            assert_eq!(
                events.resolutions(),
                vec![
                    Resolution {
                        key: "color".to_string(),
                        value: Some(red()),
                        source: ResolutionSource::Answer
                    },
                    Resolution {
                        key: "color-name".to_string(),
                        value: Some(Value::String("crimson".to_string())),
                        source: ResolutionSource::Answer
                    }
                ]
            );
        }

        #[tokio::test]
        async fn refuses_the_editable_text_before_mutation_when_only_its_option_is_answered() {
            let asker = with_answers(
                headless_asker(),
                answers(&[("color", json!("red"))]),
                Arc::new(MapEnv::new()),
            );

            let mut question = editable_question();
            question.required = true;
            let error = asker.ask_editable(&question).await.expect_err("required");
            assert!(matches!(error, SetupError::InteractionRequired(_)));
            assert_eq!(error.question().map(AnyQuestion::key), Some("color-name"));
        }

        #[tokio::test]
        async fn rejects_an_unknown_multi_select_id_naming_the_alternatives_and_a_non_array_answer()
        {
            let asker = with_answers(
                untouchable_asker(),
                answers(&[("colors", json!(["magenta"]))]),
                Arc::new(MapEnv::new()),
            );
            let error = asker
                .ask_many(&colors_question())
                .await
                .expect_err("invalid");
            assert_eq!(
                error.to_string(),
                "Invalid answer for \"colors\": magenta. Expected one of: red, blue, green, white."
            );
            assert!(matches!(error, SetupError::InvalidAnswer { .. }));

            let not_an_array = with_answers(
                untouchable_asker(),
                answers(&[("colors", json!("blue"))]),
                Arc::new(MapEnv::new()),
            );
            assert_eq!(
                not_an_array
                    .ask_many(&colors_question())
                    .await
                    .expect_err("invalid")
                    .to_string(),
                "Invalid answer for \"colors\": expected an array of option ids."
            );
        }

        #[tokio::test]
        async fn rejects_a_disabled_multi_select_id_naming_its_reason() {
            let asker = with_answers(
                untouchable_asker(),
                answers(&[("colors", json!(["green"]))]),
                Arc::new(MapEnv::new()),
            );
            assert_eq!(
                asker
                    .ask_many(&colors_question())
                    .await
                    .expect_err("invalid")
                    .to_string(),
                "Invalid answer for \"colors\": green is unavailable (out of stock)."
            );
        }
    }

    // ---- with_policy ----------------------------------------------------

    mod with_policy_tests {
        use super::*;

        #[tokio::test]
        async fn assume_takes_detected_first_then_recommended_announced_with_their_sources() {
            let events = recording_events();
            let asker = Arc::new(
                WithPolicy::new(untouchable_asker(), AnswerPolicy::Assume)
                    .with_events(Arc::clone(&events) as Arc<dyn AskerEvents>),
            );

            assert_eq!(
                asker
                    .ask(&color_question().detected(blue()))
                    .await
                    .expect("ask"),
                blue()
            );
            assert_eq!(
                asker
                    .ask(&color_question().recommended(red()))
                    .await
                    .expect("ask"),
                red()
            );
            assert_eq!(
                sources(&events),
                vec![ResolutionSource::Detected, ResolutionSource::Assumed]
            );
        }

        #[tokio::test]
        async fn assume_skips_the_non_required_unknowable_and_escalates_only_required_ones() {
            let events = recording_events();
            let asker = Arc::new(
                WithPolicy::new(headless_asker(), AnswerPolicy::Assume)
                    .with_events(Arc::clone(&events) as Arc<dyn AskerEvents>),
            );

            assert!(matches!(
                asker.ask(&color_question()).await,
                Err(SetupError::Skipped(_))
            ));
            assert_eq!(
                events.resolutions(),
                vec![Resolution {
                    key: "color".to_string(),
                    value: None,
                    source: ResolutionSource::Skipped
                }]
            );

            assert!(matches!(
                asker.ask(&color_question().required(true)).await,
                Err(SetupError::InteractionRequired(_))
            ));
        }

        #[tokio::test]
        async fn confirm_detected_synthesizes_an_internal_confirm_through_the_channel() {
            let prompter = Arc::new(FakePrompter::new().with_single(["yes"]));
            let events = recording_events();
            let base: SharedAsker = Arc::new(
                InteractiveAsker::new(Arc::clone(&prompter) as Arc<dyn Prompter>)
                    .with_events(Arc::clone(&events) as Arc<dyn AskerEvents>),
            );
            let asker = Arc::new(
                WithPolicy::new(base, AnswerPolicy::ConfirmDetected)
                    .with_events(Arc::clone(&events) as Arc<dyn AskerEvents>),
            );

            let value = asker
                .ask(&color_question().detected(blue()))
                .await
                .expect("ask");

            assert_eq!(value, blue());
            assert_eq!(prompter.single_calls().len(), 1);
            assert_eq!(
                prompter.single_calls()[0].common.message,
                "Use the detected value for \"color\"?"
            );
            // The synthesized confirm is interaction mechanics: only the
            // policy's own "detected" resolution is announced, never an
            // "asked" for the confirm.
            assert_eq!(
                events.resolutions(),
                vec![Resolution {
                    key: "color".to_string(),
                    value: Some(blue()),
                    source: ResolutionSource::Detected
                }]
            );
        }

        #[tokio::test]
        async fn confirm_detected_falls_through_to_the_real_question_when_declined() {
            let prompter = Arc::new(FakePrompter::new().with_single(["no", "red"]));
            let base: SharedAsker = Arc::new(InteractiveAsker::new(
                Arc::clone(&prompter) as Arc<dyn Prompter>
            ));
            let asker = with_policy(base, AnswerPolicy::ConfirmDetected);

            let value = asker
                .ask(&color_question().detected(blue()))
                .await
                .expect("ask");

            assert_eq!(value, red());
            let calls = prompter.single_calls();
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[1].common.message, "Pick a color");
        }

        #[tokio::test]
        async fn assume_takes_the_detected_set_first_then_recommended_with_their_sources() {
            let events = recording_events();
            let asker = Arc::new(
                WithPolicy::new(untouchable_asker(), AnswerPolicy::Assume)
                    .with_events(Arc::clone(&events) as Arc<dyn AskerEvents>),
            );

            assert_eq!(
                asker
                    .ask_many(&colors_question().detected(vec![blue()]))
                    .await
                    .expect("ask"),
                vec![blue()]
            );
            assert_eq!(
                asker
                    .ask_many(&colors_question().recommended(vec![red()]))
                    .await
                    .expect("ask"),
                vec![red()]
            );
            assert_eq!(
                sources(&events),
                vec![ResolutionSource::Detected, ResolutionSource::Assumed]
            );
        }

        #[tokio::test]
        async fn assume_skips_the_non_required_unknowable_multi_select_and_escalates_required_ones()
        {
            let events = recording_events();
            let asker = Arc::new(
                WithPolicy::new(headless_asker(), AnswerPolicy::Assume)
                    .with_events(Arc::clone(&events) as Arc<dyn AskerEvents>),
            );

            assert!(matches!(
                asker.ask_many(&colors_question()).await,
                Err(SetupError::Skipped(_))
            ));
            assert_eq!(
                events.resolutions(),
                vec![Resolution {
                    key: "colors".to_string(),
                    value: None,
                    source: ResolutionSource::Skipped
                }]
            );
            assert!(matches!(
                asker.ask_many(&colors_question().required(true)).await,
                Err(SetupError::InteractionRequired(_))
            ));
        }

        #[tokio::test]
        async fn confirm_detected_synthesizes_an_internal_confirm_over_the_detected_set() {
            let prompter = Arc::new(FakePrompter::new().with_single(["yes"]));
            let events = recording_events();
            let base: SharedAsker = Arc::new(
                InteractiveAsker::new(Arc::clone(&prompter) as Arc<dyn Prompter>)
                    .with_events(Arc::clone(&events) as Arc<dyn AskerEvents>),
            );
            let asker = Arc::new(
                WithPolicy::new(base, AnswerPolicy::ConfirmDetected)
                    .with_events(Arc::clone(&events) as Arc<dyn AskerEvents>),
            );

            let value = asker
                .ask_many(&colors_question().detected(vec![blue(), red()]))
                .await
                .expect("ask");

            assert_eq!(value, vec![blue(), red()]);
            assert_eq!(prompter.single_calls().len(), 1);
            assert_eq!(
                prompter.single_calls()[0].common.message,
                "Use the detected value for \"colors\"?"
            );
            assert_eq!(
                events.resolutions(),
                vec![Resolution {
                    key: "colors".to_string(),
                    value: Some(Value::Array(vec![blue(), red()])),
                    source: ResolutionSource::Detected
                }]
            );
        }

        #[tokio::test]
        async fn confirm_detected_falls_through_to_the_picker_when_the_detected_set_is_declined() {
            let prompter = Arc::new(
                FakePrompter::new()
                    .with_single(["no"])
                    .with_multiple(vec![vec!["red"]]),
            );
            let base: SharedAsker = Arc::new(InteractiveAsker::new(
                Arc::clone(&prompter) as Arc<dyn Prompter>
            ));
            let asker = with_policy(base, AnswerPolicy::ConfirmDetected);

            let value = asker
                .ask_many(&colors_question().detected(vec![blue()]))
                .await
                .expect("ask");

            assert_eq!(value, vec![red()]);
            assert_eq!(prompter.single_calls().len(), 1);
            assert_eq!(prompter.multiple_calls()[0].common.message, "Pick colors");
        }
    }

    // ---- with_required --------------------------------------------------

    mod with_required_tests {
        use super::*;

        #[tokio::test]
        async fn marks_only_the_listed_keys_required_for_the_rungs_below() {
            let asker = with_required(headless_asker(), vec!["color".to_string()]);

            assert!(matches!(
                asker.ask(&color_question()).await,
                Err(SetupError::InteractionRequired(_))
            ));
            assert!(matches!(
                asker.ask(&Question::confirm("deploy", "Deploy now?")).await,
                Err(SetupError::Skipped(_))
            ));
        }

        #[tokio::test]
        async fn leaves_box_intrinsic_requiredness_in_place() {
            let asker = with_required(headless_asker(), Vec::new());

            assert!(matches!(
                asker.ask(&color_question().required(true)).await,
                Err(SetupError::InteractionRequired(_))
            ));
        }

        #[tokio::test]
        async fn marks_listed_multi_select_keys_required_for_the_rungs_below() {
            let asker = with_required(headless_asker(), vec!["colors".to_string()]);

            assert!(matches!(
                asker.ask_many(&colors_question()).await,
                Err(SetupError::InteractionRequired(_))
            ));
            let mut other = colors_question();
            other.key = "shades".to_string();
            assert!(matches!(
                asker.ask_many(&other).await,
                Err(SetupError::Skipped(_))
            ));
        }
    }

    // ---- decorator stacking ---------------------------------------------

    mod decorator_stacking {
        use super::*;

        #[tokio::test]
        async fn resolves_answers_before_policy_and_policy_before_the_base() {
            let events = recording_events();
            let policy: SharedAsker = Arc::new(
                WithPolicy::new(untouchable_asker(), AnswerPolicy::Assume)
                    .with_events(Arc::clone(&events) as Arc<dyn AskerEvents>),
            );
            let stack = Arc::new(
                WithAnswers::new(
                    policy,
                    [("color".to_string(), json!("red"))].into_iter().collect(),
                    Arc::new(MapEnv::new()),
                )
                .with_events(Arc::clone(&events) as Arc<dyn AskerEvents>),
            );

            // The flag answer outranks the detected value.
            assert_eq!(
                stack
                    .ask(&color_question().detected(blue()))
                    .await
                    .expect("ask"),
                red()
            );
            // Without an answer, the policy resolves before the base is reached.
            assert_eq!(
                stack
                    .ask(
                        &Question::select(
                            "shade",
                            "Shade?",
                            vec![SelectOption::new("dark", "Dark", "dark")]
                        )
                        .detected("dark")
                    )
                    .await
                    .expect("ask"),
                Value::String("dark".to_string())
            );
            assert_eq!(
                sources(&events),
                vec![ResolutionSource::Answer, ResolutionSource::Detected]
            );
        }
    }

    // ---- the wire projection (eve setup-question-wire.test.ts) -----------

    mod setup_question_to_wire_tests {
        use super::*;

        #[test]
        fn projects_a_select_with_its_recommendation_as_an_option_id() {
            let wire = setup_question_to_wire(&AnyQuestion::Single(
                color_question().recommended(blue()).required(true),
            ))
            .expect("wire");
            let SetupWireQuestion::Select {
                key,
                required,
                recommended,
                options,
                ..
            } = wire
            else {
                panic!("expected a select");
            };
            assert_eq!(key, "color");
            assert!(required);
            assert_eq!(recommended.as_deref(), Some("blue"));
            assert_eq!(options.len(), 2);
            assert_eq!(options[0].hint.as_deref(), Some("warm"));
        }

        #[test]
        fn projects_a_confirm_with_its_boolean_recommendation() {
            let wire = setup_question_to_wire(&AnyQuestion::Single(
                Question::confirm("deploy", "Deploy now?").recommended(true),
            ))
            .expect("wire");
            assert!(matches!(
                wire,
                SetupWireQuestion::Confirm {
                    recommended: Some(true),
                    ..
                }
            ));
        }

        #[test]
        fn projects_plain_text_and_keeps_its_placeholder() {
            let wire = setup_question_to_wire(&AnyQuestion::Single(
                Question::text("name", "Project name?").placeholder("my-agent"),
            ))
            .expect("wire");
            let SetupWireQuestion::Text {
                placeholder,
                sensitive,
                ..
            } = wire
            else {
                panic!("expected text");
            };
            assert_eq!(placeholder.as_deref(), Some("my-agent"));
            assert!(!sensitive);
        }

        #[test]
        fn projects_sensitive_text_as_an_environment_question() {
            let wire = setup_question_to_wire(&AnyQuestion::Single(Question::secret(
                "apiKey",
                "Gateway key?",
                "ADAM_GATEWAY_API_KEY",
            )))
            .expect("wire");
            let SetupWireQuestion::Environment {
                variable,
                sensitive,
                ..
            } = wire
            else {
                panic!("expected an environment question");
            };
            assert_eq!(variable, "ADAM_GATEWAY_API_KEY");
            assert!(sensitive);
        }

        #[test]
        fn projects_a_multi_select_with_row_availability_and_recommended_ids() {
            let wire = setup_question_to_wire(&AnyQuestion::Many(
                colors_question().recommended(vec![blue()]),
            ))
            .expect("wire");
            let SetupWireQuestion::MultiSelect {
                recommended,
                options,
                ..
            } = wire
            else {
                panic!("expected a multi-select");
            };
            assert_eq!(recommended, Some(vec!["blue".to_string()]));
            assert_eq!(options[2].disabled, Some(true));
            assert_eq!(options[2].disabled_reason.as_deref(), Some("out of stock"));
            assert_eq!(options[3].locked, Some(true));
        }

        #[test]
        fn projects_an_editable_select_with_its_editable_option_id() {
            let mut question = editable_question();
            question.recommended = Some(red());
            let wire = setup_question_to_wire(&AnyQuestion::Editable(question)).expect("wire");
            let SetupWireQuestion::EditableSelect {
                recommended,
                editable,
                ..
            } = wire
            else {
                panic!("expected an editable select");
            };
            assert_eq!(recommended.as_deref(), Some("red"));
            assert_eq!(editable.key, "color-name");
            assert_eq!(editable.option_id, "red");
            assert_eq!(editable.recommended, "scarlet");
        }

        #[test]
        fn refuses_a_recommendation_that_is_not_one_of_the_options() {
            let error = setup_question_to_wire(&AnyQuestion::Single(
                color_question().recommended(json!({ "hex": "#bad" })),
            ))
            .expect_err("invalid");
            assert!(error.to_string().contains("recommendation"));
        }

        #[test]
        fn a_wire_question_round_trips_through_json() {
            let wire =
                setup_question_to_wire(&AnyQuestion::Single(color_question())).expect("wire");
            let encoded = serde_json::to_string(&wire).expect("encode");
            let decoded: SetupWireQuestion = serde_json::from_str(&encoded).expect("decode");
            assert_eq!(decoded, wire);
        }

        #[test]
        fn projects_selects_to_stable_option_ids_without_runtime_values() {
            let value = json!({ "internal": true });
            let wire = setup_question_to_wire(&AnyQuestion::Single(
                Question::select(
                    "mode",
                    "Mode?",
                    vec![SelectOption::new("managed", "Managed", value.clone())],
                )
                .recommended(value)
                .required(true),
            ))
            .expect("wire");
            assert_eq!(
                wire,
                SetupWireQuestion::Select {
                    key: "mode".to_string(),
                    message: "Mode?".to_string(),
                    required: true,
                    recommended: Some("managed".to_string()),
                    options: vec![SetupWireOption {
                        id: "managed".to_string(),
                        label: "Managed".to_string(),
                        hint: None,
                        disabled: None,
                        disabled_reason: None,
                        locked: None,
                        locked_reason: None,
                    }],
                }
            );
            assert!(
                !serde_json::to_string(&wire)
                    .expect("encode")
                    .contains("internal")
            );
        }

        #[test]
        fn projects_confirms_and_ordinary_text_without_runtime_behavior() {
            let confirm_wire = setup_question_to_wire(&AnyQuestion::Single(
                Question::confirm("deploy", "Deploy?")
                    .recommended(true)
                    .required(true),
            ))
            .expect("wire");
            assert_eq!(
                confirm_wire,
                SetupWireQuestion::Confirm {
                    key: "deploy".to_string(),
                    message: "Deploy?".to_string(),
                    required: true,
                    recommended: Some(true),
                }
            );

            let text_wire = setup_question_to_wire(&AnyQuestion::Single(
                Question::text("name", "Name?").placeholder("my-agent"),
            ))
            .expect("wire");
            assert_eq!(
                text_wire,
                SetupWireQuestion::Text {
                    key: "name".to_string(),
                    message: "Name?".to_string(),
                    required: false,
                    placeholder: Some("my-agent".to_string()),
                    sensitive: false,
                }
            );
        }

        #[test]
        fn projects_editable_selects_to_separate_stable_keys() {
            let standard = json!({ "internal": "standard" });
            let custom = json!({ "internal": "custom" });
            let question = EditableSelectQuestion {
                key: "project".to_string(),
                message: "Project?".to_string(),
                options: vec![
                    SelectOption::new("standard", "Standard", standard),
                    SelectOption::new("custom", "Custom", custom.clone()),
                ],
                recommended: Some(custom.clone()),
                required: true,
                editable: EditableSpec {
                    key: "project-name".to_string(),
                    value: custom,
                    label: "Project name".to_string(),
                    recommended: "my-project".to_string(),
                    validate: None,
                },
            };
            let wire = setup_question_to_wire(&AnyQuestion::Editable(question)).expect("wire");
            assert_eq!(
                wire,
                SetupWireQuestion::EditableSelect {
                    key: "project".to_string(),
                    message: "Project?".to_string(),
                    required: true,
                    recommended: Some("custom".to_string()),
                    options: vec![
                        SetupWireOption {
                            id: "standard".to_string(),
                            label: "Standard".to_string(),
                            hint: None,
                            disabled: None,
                            disabled_reason: None,
                            locked: None,
                            locked_reason: None,
                        },
                        SetupWireOption {
                            id: "custom".to_string(),
                            label: "Custom".to_string(),
                            hint: None,
                            disabled: None,
                            disabled_reason: None,
                            locked: None,
                            locked_reason: None,
                        },
                    ],
                    editable: SetupWireEditable {
                        key: "project-name".to_string(),
                        option_id: "custom".to_string(),
                        label: "Project name".to_string(),
                        recommended: "my-project".to_string(),
                    },
                }
            );
            assert!(
                !serde_json::to_string(&wire)
                    .expect("encode")
                    .contains("internal")
            );
        }

        #[test]
        fn rejects_recommendations_that_are_not_represented_by_an_option_id() {
            let known = json!({ "id": "known" });
            let unknown = json!({ "id": "unknown" });
            let error = setup_question_to_wire(&AnyQuestion::Single(
                Question::select(
                    "mode",
                    "Mode?",
                    vec![SelectOption::new("known", "Known", known)],
                )
                .recommended(unknown),
            ))
            .expect_err("invalid");
            assert_eq!(
                error.to_string(),
                "Question \"mode\" has a recommendation that is not one of its options."
            );
        }

        #[test]
        fn exposes_only_the_environment_name_for_sensitive_questions() {
            let wire = setup_question_to_wire(&AnyQuestion::Single(
                Question::secret("token", "Token", "TOKEN").required(true),
            ))
            .expect("wire");
            assert_eq!(
                wire,
                SetupWireQuestion::Environment {
                    key: "token".to_string(),
                    message: "Token".to_string(),
                    required: true,
                    variable: "TOKEN".to_string(),
                    sensitive: true,
                }
            );
        }
    }

    // ---- option lookup (eve question-options.ts) -------------------------

    mod option_helpers {
        use super::*;

        #[test]
        fn finds_an_option_by_id_and_by_value() {
            let options = color_options();
            assert_eq!(
                option_by_id(&options, "blue").map(|o| o.label.clone()),
                Some("Blue".to_string())
            );
            assert!(option_by_id(&options, "green").is_none());
            assert_eq!(
                option_by_value(&options, &red()).map(|o| o.id.clone()),
                Some("red".to_string())
            );
        }

        #[test]
        fn required_option_id_names_the_role_it_could_not_resolve() {
            let options = color_options();
            assert_eq!(
                required_option_id("color", &options, &red(), "recommendation").expect("id"),
                "red"
            );
            let error = required_option_id("color", &options, &green(), "detected value")
                .expect_err("missing");
            assert_eq!(
                error.to_string(),
                "Question \"color\" has a detected value that is not one of its options."
            );
        }
    }

    #[test]
    fn the_no_colors_palette_renders_plain_text() {
        // The ask tier's rendering is asserted against the identity palette,
        // exactly as eve's tests inject a stub `pc`.
        assert_eq!(NoColors.dim("x"), "x");
    }
}
