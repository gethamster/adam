//! Question values carried by the ask channel (eve `setup/ask.ts` question
//! types and builders, plus `setup/ask-editable.ts`'s question shape).
//!
//! eve's questions are generic in the answer type `T`. Rust's asker must be a
//! trait object (it is injected at box composition time and wrapped by
//! decorators), so the channel speaks `serde_json::Value` and each option
//! carries both its stable `id` and its rich `value`. Boxes recover the rich
//! type with [`crate::ask::ask_as`], which deserializes the answer; the id is
//! what flags, JSON answers and prompters address, exactly as in eve.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// One choice in a select question (`SelectOption`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SelectOption {
    /// Stable handle so external answers (flags, JSON) can address rich values.
    pub id: String,
    pub label: String,
    pub value: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
    /// A leading run of featured options forms a searchable picker's default
    /// viewport. Meaningless without `search`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub featured: bool,
    /// Visible and explained but not pickable. Mutually exclusive with `locked`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub disabled: bool,
    /// Why the row is disabled; shown by pickers and quoted by answer refusals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disabled_reason: Option<String>,
    /// Always selected and cannot be toggled off.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub locked: bool,
    /// Why the row is locked; shown by pickers (e.g. "always available").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locked_reason: Option<String>,
}

impl SelectOption {
    pub fn new(id: impl Into<String>, label: impl Into<String>, value: impl Serialize) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            value: serde_json::to_value(value).unwrap_or(Value::Null),
            hint: None,
            featured: false,
            disabled: false,
            disabled_reason: None,
            locked: false,
            locked_reason: None,
        }
    }

    /// An option whose id is also its value, the common case for string enums.
    pub fn id_valued(id: impl Into<String>, label: impl Into<String>) -> Self {
        let id = id.into();
        Self::new(id.clone(), label, id)
    }

    #[must_use]
    pub fn hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into());
        self
    }

    #[must_use]
    pub fn featured(mut self, featured: bool) -> Self {
        self.featured = featured;
        self
    }

    #[must_use]
    pub fn disabled(mut self, reason: impl Into<String>) -> Self {
        self.disabled = true;
        self.disabled_reason = Some(reason.into());
        self
    }

    #[must_use]
    pub fn locked(mut self, reason: impl Into<String>) -> Self {
        self.locked = true;
        self.locked_reason = Some(reason.into());
        self
    }
}

/// A text question's validator: returns a problem string, or `None` when valid.
pub type Validate = std::sync::Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// The payload half of a [`Question`] (eve's `kind` discriminant).
#[derive(Clone)]
pub enum QuestionKind {
    Select {
        options: Vec<SelectOption>,
        /// Offer the type-ahead filter line in interactive renderers.
        search: bool,
        /// Placeholder for the filter line while it is empty.
        placeholder: Option<String>,
    },
    Confirm,
    Text {
        validate: Option<Validate>,
        /// Presentation hint: ghost text shown while the input is empty.
        placeholder: Option<String>,
        /// A sensitive question is masked and may be answered from `environment`.
        sensitive: bool,
        /// Set for a sensitive question: the environment variable that answers it.
        environment: Option<String>,
    },
}

impl std::fmt::Debug for QuestionKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Select {
                options,
                search,
                placeholder,
            } => f
                .debug_struct("Select")
                .field("options", options)
                .field("search", search)
                .field("placeholder", placeholder)
                .finish(),
            Self::Confirm => f.write_str("Confirm"),
            Self::Text {
                placeholder,
                sensitive,
                environment,
                ..
            } => f
                .debug_struct("Text")
                .field("placeholder", placeholder)
                .field("sensitive", sensitive)
                .field("environment", environment)
                .finish(),
        }
    }
}

impl PartialEq for QuestionKind {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Select {
                    options: a,
                    search: sa,
                    placeholder: pa,
                },
                Self::Select {
                    options: b,
                    search: sb,
                    placeholder: pb,
                },
            ) => a == b && sa == sb && pa == pb,
            (Self::Confirm, Self::Confirm) => true,
            (
                Self::Text {
                    placeholder: pa,
                    sensitive: sa,
                    environment: ea,
                    ..
                },
                Self::Text {
                    placeholder: pb,
                    sensitive: sb,
                    environment: eb,
                    ..
                },
            ) => pa == pb && sa == sb && ea == eb,
            _ => false,
        }
    }
}

/// A keyed question a box sends through the channel. The key is the question's
/// stable identity: decorators match pre-supplied answers and requiredness
/// opt-ins against it, and resolutions are announced under it.
#[derive(Debug, Clone, PartialEq)]
pub struct Question {
    pub key: String,
    pub message: String,
    /// Found in the world (e.g. an on-disk link). Feeds the confirm/assume rungs.
    pub detected: Option<Value>,
    /// A safe assumption (e.g. the most popular model). Used by "assume".
    pub recommended: Option<Value>,
    /// Questions are skippable by default; required is the opt-in.
    pub required: bool,
    /// Synthesized by a decorator: interaction mechanics, not a box value, so
    /// bases render it but do not announce it.
    pub internal: bool,
    pub kind: QuestionKind,
}

impl Question {
    fn base(key: impl Into<String>, message: impl Into<String>, kind: QuestionKind) -> Self {
        Self {
            key: key.into(),
            message: message.into(),
            detected: None,
            recommended: None,
            required: false,
            internal: false,
            kind,
        }
    }

    /// Builds a select question (`select()` in eve).
    pub fn select(
        key: impl Into<String>,
        message: impl Into<String>,
        options: Vec<SelectOption>,
    ) -> Self {
        Self::base(
            key,
            message,
            QuestionKind::Select {
                options,
                search: false,
                placeholder: None,
            },
        )
    }

    /// Builds a confirm question (`confirm()` in eve).
    pub fn confirm(key: impl Into<String>, message: impl Into<String>) -> Self {
        Self::base(key, message, QuestionKind::Confirm)
    }

    /// Builds a text question (`text()` in eve).
    pub fn text(key: impl Into<String>, message: impl Into<String>) -> Self {
        Self::base(
            key,
            message,
            QuestionKind::Text {
                validate: None,
                placeholder: None,
                sensitive: false,
                environment: None,
            },
        )
    }

    /// Builds a sensitive text question answerable from `environment`.
    pub fn secret(
        key: impl Into<String>,
        message: impl Into<String>,
        environment: impl Into<String>,
    ) -> Self {
        Self::base(
            key,
            message,
            QuestionKind::Text {
                validate: None,
                placeholder: None,
                sensitive: true,
                environment: Some(environment.into()),
            },
        )
    }

    #[must_use]
    pub fn detected(mut self, detected: impl Serialize) -> Self {
        self.detected = Some(serde_json::to_value(detected).unwrap_or(Value::Null));
        self
    }

    #[must_use]
    pub fn maybe_detected(mut self, detected: Option<impl Serialize>) -> Self {
        self.detected = detected.map(|v| serde_json::to_value(v).unwrap_or(Value::Null));
        self
    }

    #[must_use]
    pub fn recommended(mut self, recommended: impl Serialize) -> Self {
        self.recommended = Some(serde_json::to_value(recommended).unwrap_or(Value::Null));
        self
    }

    #[must_use]
    pub fn maybe_recommended(mut self, recommended: Option<impl Serialize>) -> Self {
        self.recommended = recommended.map(|v| serde_json::to_value(v).unwrap_or(Value::Null));
        self
    }

    #[must_use]
    pub fn required(mut self, required: bool) -> Self {
        self.required = required;
        self
    }

    #[must_use]
    pub fn internal(mut self, internal: bool) -> Self {
        self.internal = internal;
        self
    }

    #[must_use]
    pub fn search(mut self, enabled: bool) -> Self {
        if let QuestionKind::Select { search, .. } = &mut self.kind {
            *search = enabled;
        }
        self
    }

    #[must_use]
    pub fn placeholder(mut self, text: impl Into<String>) -> Self {
        match &mut self.kind {
            QuestionKind::Select { placeholder, .. } | QuestionKind::Text { placeholder, .. } => {
                *placeholder = Some(text.into());
            }
            QuestionKind::Confirm => {}
        }
        self
    }

    #[must_use]
    pub fn validate(
        mut self,
        validator: impl Fn(&str) -> Option<String> + Send + Sync + 'static,
    ) -> Self {
        if let QuestionKind::Text { validate, .. } = &mut self.kind {
            *validate = Some(std::sync::Arc::new(validator));
        }
        self
    }

    pub fn options(&self) -> &[SelectOption] {
        match &self.kind {
            QuestionKind::Select { options, .. } => options,
            _ => &[],
        }
    }

    pub fn is_sensitive(&self) -> bool {
        matches!(
            self.kind,
            QuestionKind::Text {
                sensitive: true,
                ..
            }
        )
    }

    pub fn environment(&self) -> Option<&str> {
        match &self.kind {
            QuestionKind::Text { environment, .. } => environment.as_deref(),
            _ => None,
        }
    }
}

/// A keyed multi-select question. Its answer is a set while its options carry
/// single values, so it travels through the paired [`crate::ask::Asker::ask_many`]
/// instead of being a [`QuestionKind`].
#[derive(Debug, Clone, PartialEq)]
pub struct MultiSelectQuestion {
    pub key: String,
    pub message: String,
    pub options: Vec<SelectOption>,
    /// Found in the world. Feeds the confirm/assume rungs and pre-marks pickers.
    pub detected: Option<Vec<Value>>,
    /// A safe assumption. Used by "assume"; pre-marks pickers without a detection.
    pub recommended: Option<Vec<Value>>,
    /// Same opt-in as [`Question::required`]: only it may refuse a headless run.
    pub required: bool,
    /// Same as [`Question::internal`]: rendered but never announced.
    pub internal: bool,
    /// Block an empty submission in interactive pickers. Distinct from `required`.
    pub require_selection: bool,
    pub search: bool,
    pub placeholder: Option<String>,
}

impl MultiSelectQuestion {
    pub fn new(
        key: impl Into<String>,
        message: impl Into<String>,
        options: Vec<SelectOption>,
    ) -> Self {
        Self {
            key: key.into(),
            message: message.into(),
            options,
            detected: None,
            recommended: None,
            required: false,
            internal: false,
            require_selection: false,
            search: false,
            placeholder: None,
        }
    }

    #[must_use]
    pub fn detected(mut self, detected: Vec<Value>) -> Self {
        self.detected = Some(detected);
        self
    }

    #[must_use]
    pub fn recommended(mut self, recommended: Vec<Value>) -> Self {
        self.recommended = Some(recommended);
        self
    }

    #[must_use]
    pub fn required(mut self, required: bool) -> Self {
        self.required = required;
        self
    }

    #[must_use]
    pub fn require_selection(mut self, required: bool) -> Self {
        self.require_selection = required;
        self
    }

    #[must_use]
    pub fn search(mut self, enabled: bool) -> Self {
        self.search = enabled;
        self
    }

    #[must_use]
    pub fn placeholder(mut self, text: impl Into<String>) -> Self {
        self.placeholder = Some(text.into());
        self
    }
}

/// The editable row of an [`EditableSelectQuestion`].
#[derive(Clone)]
pub struct EditableSpec {
    pub key: String,
    pub value: Value,
    pub label: String,
    pub recommended: String,
    pub validate: Option<Validate>,
}

impl std::fmt::Debug for EditableSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EditableSpec")
            .field("key", &self.key)
            .field("value", &self.value)
            .field("label", &self.label)
            .field("recommended", &self.recommended)
            .finish()
    }
}

impl PartialEq for EditableSpec {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
            && self.value == other.value
            && self.label == other.label
            && self.recommended == other.recommended
    }
}

/// A single choice whose one row carries an editable string value
/// (`setup/ask-editable.ts`).
#[derive(Debug, Clone, PartialEq)]
pub struct EditableSelectQuestion {
    pub key: String,
    pub message: String,
    pub options: Vec<SelectOption>,
    pub recommended: Option<Value>,
    pub required: bool,
    pub editable: EditableSpec,
}

/// The answer to an [`EditableSelectQuestion`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EditableSelectAnswer {
    pub value: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
}

/// Any question the channel can carry, for signals that quote one
/// (`ask-signals.ts` `AnyQuestion`).
#[derive(Debug, Clone, PartialEq)]
pub enum AnyQuestion {
    Single(Question),
    Many(MultiSelectQuestion),
    Editable(EditableSelectQuestion),
}

impl AnyQuestion {
    pub fn key(&self) -> &str {
        match self {
            Self::Single(q) => &q.key,
            Self::Many(q) => &q.key,
            Self::Editable(q) => &q.key,
        }
    }

    pub fn message(&self) -> &str {
        match self {
            Self::Single(q) => &q.message,
            Self::Many(q) => &q.message,
            Self::Editable(q) => &q.message,
        }
    }

    pub fn required(&self) -> bool {
        match self {
            Self::Single(q) => q.required,
            Self::Many(q) => q.required,
            Self::Editable(q) => q.required,
        }
    }

    pub fn options(&self) -> &[SelectOption] {
        match self {
            Self::Single(q) => q.options(),
            Self::Many(q) => &q.options,
            Self::Editable(q) => &q.options,
        }
    }
}

impl From<Question> for AnyQuestion {
    fn from(question: Question) -> Self {
        Self::Single(question)
    }
}

impl From<MultiSelectQuestion> for AnyQuestion {
    fn from(question: MultiSelectQuestion) -> Self {
        Self::Many(question)
    }
}

impl From<EditableSelectQuestion> for AnyQuestion {
    fn from(question: EditableSelectQuestion) -> Self {
        Self::Editable(question)
    }
}
