//! `harness/semantic-errors/rule.ts`.

use std::sync::Arc;

use regex::Regex;

use crate::semantic_errors::signals::{ErrorLink, ErrorSignals};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SemanticErrorTag {
    Gateway,
    ModelProvider,
    Workflow,
    Sandbox,
    System,
    /// A fixable setup mistake; terminal for the model-call classifier.
    Config,
    /// Expected to clear on retry.
    Transient,
    /// The session remains useful after an external fix.
    Recoverable,
    /// The provider refused this turn's input; remove only its owned request from history.
    Refused,
}

/// A predicate over one extracted cause-chain link.
pub type LinkPredicate = Arc<dyn Fn(&ErrorLink) -> bool + Send + Sync>;

#[derive(Clone)]
pub enum RuleText {
    Fixed(&'static str),
    FromLink(Arc<dyn Fn(&ErrorLink) -> Option<String> + Send + Sync>),
}

impl RuleText {
    fn resolve(&self, link: &ErrorLink) -> Option<String> {
        match self {
            RuleText::Fixed(text) => Some((*text).to_string()),
            RuleText::FromLink(f) => f(link),
        }
    }
}

/// One catalog rule: a stable id, a headline, a predicate, and remediation copy.
#[derive(Clone)]
pub struct SemanticErrorRule {
    pub id: &'static str,
    pub name: &'static str,
    pub tags: Vec<SemanticErrorTag>,
    /// Matches when ANY link on the cause chain satisfies the predicate.
    pub when: LinkPredicate,
    pub message: RuleText,
    pub hint: Option<RuleText>,
}

/// A matched rule projected into a displayable summary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SemanticErrorSummary {
    pub id: String,
    pub name: String,
    pub tags: Vec<SemanticErrorTag>,
    pub message: String,
    pub hint: Option<String>,
}

impl SemanticErrorSummary {
    pub fn has_tag(&self, tag: SemanticErrorTag) -> bool {
        self.tags.contains(&tag)
    }
}

/// Evaluates an ordered rule list against extracted signals; first match wins.
pub fn evaluate_semantic_error_rules(
    rules: &[SemanticErrorRule],
    signals: &ErrorSignals,
) -> Option<SemanticErrorSummary> {
    for rule in rules {
        let Some(link) = signals.chain.iter().find(|link| (rule.when)(link)) else {
            continue;
        };
        let hint = rule
            .hint
            .as_ref()
            .and_then(|hint| hint.resolve(link))
            .filter(|hint| !hint.is_empty());
        return Some(SemanticErrorSummary {
            id: rule.id.to_string(),
            name: rule.name.to_string(),
            tags: rule.tags.clone(),
            message: rule.message.resolve(link).unwrap_or_default(),
            hint,
        });
    }
    None
}

// Predicate combinators.

pub fn name_is(names: &'static [&'static str]) -> LinkPredicate {
    Arc::new(move |link| {
        link.name
            .as_deref()
            .is_some_and(|name| names.contains(&name))
    })
}

pub fn code_is(codes: &'static [&'static str]) -> LinkPredicate {
    Arc::new(move |link| {
        link.code
            .as_deref()
            .is_some_and(|code| codes.contains(&code))
    })
}

pub fn status_code_is(statuses: &'static [u16]) -> LinkPredicate {
    Arc::new(move |link| {
        link.status_code
            .is_some_and(|status| statuses.contains(&status))
    })
}

pub fn type_is(types: &'static [&'static str]) -> LinkPredicate {
    Arc::new(move |link| {
        link.error_type
            .as_deref()
            .is_some_and(|t| types.contains(&t))
    })
}

/// Exact equality after trimming, never containment.
pub fn message_is(messages: &'static [&'static str]) -> LinkPredicate {
    Arc::new(move |link| messages.contains(&link.message.trim()))
}

pub fn message_matches(pattern: &str) -> LinkPredicate {
    let regex = Regex::new(pattern).expect("valid pattern");
    Arc::new(move |link| regex.is_match(&link.message))
}

pub fn all_of(predicates: Vec<LinkPredicate>) -> LinkPredicate {
    Arc::new(move |link| predicates.iter().all(|predicate| predicate(link)))
}

pub fn any_of(predicates: Vec<LinkPredicate>) -> LinkPredicate {
    Arc::new(move |link| predicates.iter().any(|predicate| predicate(link)))
}

pub fn pass_through_message() -> RuleText {
    RuleText::FromLink(Arc::new(|link| Some(link.message.clone())))
}

pub fn pass_through_hint() -> RuleText {
    RuleText::FromLink(Arc::new(|link| link.hint.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{ErrorShape, HarnessError};
    use crate::semantic_errors::signals::extract_error_signals;

    fn rule(
        id: &'static str,
        name: &'static str,
        when: LinkPredicate,
        message: &'static str,
    ) -> SemanticErrorRule {
        SemanticErrorRule {
            id,
            name,
            tags: vec![SemanticErrorTag::System],
            when,
            message: RuleText::Fixed(message),
            hint: None,
        }
    }

    #[test]
    fn evaluates_rules_in_order_first_match_wins_on_any_chain_link() {
        let signals = extract_error_signals(&HarnessError::Shape(ErrorShape {
            message: "outer".into(),
            cause: Some(Box::new(HarnessError::Shape(ErrorShape {
                message: "inner".into(),
                code: Some("X".into()),
                ..Default::default()
            }))),
            ..Default::default()
        }));

        let summary = evaluate_semantic_error_rules(
            &[
                rule("second", "b", code_is(&["X"]), "late"),
                rule("first", "a", code_is(&["X"]), "never wins"),
            ],
            &signals,
        );

        assert_eq!(
            summary,
            Some(SemanticErrorSummary {
                id: "second".into(),
                name: "b".into(),
                tags: vec![SemanticErrorTag::System],
                message: "late".into(),
                hint: None,
            })
        );
    }

    #[test]
    fn all_of_requires_all_predicates_on_the_same_link() {
        // `name` matches the outer link, `message` only the inner one — no single link
        // satisfies both.
        let signals = extract_error_signals(&HarnessError::Shape(ErrorShape {
            name: Some("Split".into()),
            message: "outer".into(),
            cause: Some(Box::new(HarnessError::message("target"))),
            ..Default::default()
        }));

        let rule = rule(
            "x",
            "x",
            all_of(vec![name_is(&["Split"]), message_is(&["target"])]),
            "m",
        );

        assert_eq!(evaluate_semantic_error_rules(&[rule], &signals), None);
    }

    #[test]
    fn any_of_matches_when_either_predicate_holds() {
        let predicate = any_of(vec![name_is(&["A"]), code_is(&["B"])]);
        assert!(predicate(&ErrorLink {
            name: Some("A".into()),
            ..Default::default()
        }));
        assert!(predicate(&ErrorLink {
            code: Some("B".into()),
            ..Default::default()
        }));
        assert!(!predicate(&ErrorLink::default()));
    }
}
