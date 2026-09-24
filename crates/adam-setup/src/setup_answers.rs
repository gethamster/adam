//! Non-interactive setup answers and the headless NDJSON events a coding agent
//! reads back (eve `cli/commands/setup-answers.ts` and
//! `cli/commands/setup-headless.ts`).
//!
//! `--answer key=<JSON value>` is repeatable; each value is JSON so a select id,
//! a boolean confirm and a multi-select array all travel the same way
//! (`mode="portable"`, `enabled=true`, `events=["issues","pull_request"]`). The
//! parsed map feeds [`crate::ask::with_answers`], which validates every answer
//! against the question it answers and raises
//! [`SetupError::InvalidAnswer`] for a bad one.
//!
//! eve silently ignores an answer no question consumed. adam keeps that for
//! flows whose question set is open-ended (registry and integration setups),
//! and adds [`reject_unknown_answer_keys`] for flows whose question set is
//! fixed and known up front (`adam init`, `adam link --target <kind>`), so a
//! typo in a key fails loudly instead of being dropped.

use std::collections::BTreeMap;

use serde::Serialize;
use serde_json::Value;

use crate::ask::{SetupWireQuestion, setup_question_to_wire};
use crate::error::SetupPrerequisite;
use crate::registry_setup::protocol::{RegistrySetupBlocker, RegistrySetupIssue};
use crate::{SetupError, SetupResult};

/// Answers keyed by question key, in the order `BTreeMap` gives them.
pub type SetupAnswerMap = BTreeMap<String, Value>;

/// eve `parseSetupAnswer`: parses one `key=<JSON value>` flag value.
///
/// # Errors
/// The message eve's `InvalidArgumentError` carries: a missing `=`, an empty
/// key, or a value that is not JSON (with a quoting hint for bare strings).
pub fn parse_setup_answer(value: &str) -> Result<(String, Value), String> {
    let separator = value.find('=').filter(|index| *index >= 1);
    let Some(separator) = separator else {
        return Err("Expected \"key=value\".".to_string());
    };
    let key = value[..separator].trim();
    let raw = &value[separator + 1..];
    if key.is_empty() {
        return Err("Setup answer key cannot be empty.".to_string());
    }
    serde_json::from_str::<Value>(raw)
        .map(|answer| (key.to_string(), answer))
        .map_err(|_| {
            format!(
                "Setup answer for \"{key}\" must be JSON; quote string values, for example '{key}=\"value\"'."
            )
        })
}

/// Folds repeated `--answer` flags into one map; a later flag for the same key
/// wins, exactly like eve's `{ ...previous, [key]: answer }` accumulator.
pub fn collect_setup_answers(pairs: impl IntoIterator<Item = (String, Value)>) -> SetupAnswerMap {
    pairs.into_iter().collect()
}

/// Refuses answers whose key no question of a fixed question set asks.
///
/// # Errors
/// [`SetupError::Message`] naming every unknown key and the keys the command
/// does ask.
pub fn reject_unknown_answer_keys(
    answers: &SetupAnswerMap,
    known: &[&str],
    command: &str,
) -> SetupResult<()> {
    let unknown: Vec<&str> = answers
        .keys()
        .map(String::as_str)
        .filter(|key| !known.contains(key))
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    let quoted = unknown
        .iter()
        .map(|key| format!("\"{key}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let expected = if known.is_empty() {
        "it asks no questions".to_string()
    } else {
        format!("expected one of: {}", known.join(", "))
    };
    let noun = if unknown.len() == 1 {
        "answer"
    } else {
        "answers"
    };
    Err(SetupError::message(format!(
        "Unknown setup {noun} {quoted} for `{command}`; {expected}."
    )))
}

/// The command a blocked headless run tells its driver to run next (eve
/// `HeadlessSetupCommand`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HeadlessSetupCommand {
    pub command: String,
    pub args: Vec<String>,
}

/// eve `headlessSetupContinuation`: the `adam add` command that resumes a
/// blocked registry setup, carrying every answer so far plus a placeholder for
/// the question that blocked it. A secret (`environment`) question never puts
/// a placeholder on the command line; its value comes from the environment.
pub fn headless_setup_continuation(
    item: &str,
    installed: bool,
    answers: &SetupAnswerMap,
    question: Option<&SetupWireQuestion>,
) -> HeadlessSetupCommand {
    let mut args = vec![
        "add".to_string(),
        item.to_string(),
        "--non-interactive".to_string(),
    ];
    if installed {
        args.push("--skip-install".to_string());
    }
    for (key, value) in answers {
        args.push("--answer".to_string());
        args.push(format!("{key}={value}"));
    }
    match question {
        None | Some(SetupWireQuestion::Environment { .. }) => {}
        Some(question) => {
            args.push("--answer".to_string());
            args.push(format!("{}=<JSON value>", wire_question_key(question)));
        }
    }
    HeadlessSetupCommand {
        command: "adam".to_string(),
        args,
    }
}

fn wire_question_key(question: &SetupWireQuestion) -> &str {
    match question {
        SetupWireQuestion::Confirm { key, .. }
        | SetupWireQuestion::Text { key, .. }
        | SetupWireQuestion::Environment { key, .. }
        | SetupWireQuestion::Select { key, .. }
        | SetupWireQuestion::MultiSelect { key, .. }
        | SetupWireQuestion::EditableSelect { key, .. } => key,
    }
}

/// eve `HeadlessIntegrationSetupEvent`, minus the external-action pair (which
/// the integration runner emits itself): one NDJSON line a non-interactive
/// `adam integration setup` / `adam link` / `adam init` writes when it
/// finishes, cancels or blocks.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HeadlessIntegrationSetupEvent {
    Completed {
        version: u8,
        item: String,
    },
    Cancelled {
        version: u8,
        item: String,
    },
    Blocked {
        version: u8,
        #[serde(flatten)]
        blocker: Box<HeadlessBlocker>,
    },
}

/// Why a headless run stopped short (eve `RegistrySetupBlocker`).
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum HeadlessBlocker {
    InputRequired {
        question: SetupWireQuestion,
        #[serde(skip_serializing_if = "Option::is_none")]
        issue: Option<RegistrySetupIssue>,
    },
    PrerequisiteRequired {
        prerequisite: SetupPrerequisite,
    },
}

impl HeadlessIntegrationSetupEvent {
    pub fn completed(item: impl Into<String>) -> Self {
        Self::Completed {
            version: 1,
            item: item.into(),
        }
    }

    pub fn cancelled(item: impl Into<String>) -> Self {
        Self::Cancelled {
            version: 1,
            item: item.into(),
        }
    }

    /// eve `serializeHeadlessSetupEvent`.
    pub fn to_line(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }
}

/// eve's `beginExternalAction` pair, inlined in a non-interactive
/// `runIntegrationSetupCommand` rather than in `HeadlessIntegrationSetupEvent`:
/// a blocking notice when the action starts, and its resolution once the
/// driver calls `.complete()` on the handle `begin_external_action` returned.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HeadlessExternalActionEvent {
    ExternalAction {
        version: u8,
        id: String,
        blocking: bool,
        message: String,
        url: String,
        #[serde(rename = "userCode", skip_serializing_if = "Option::is_none")]
        user_code: Option<String>,
    },
    ExternalActionResolved {
        version: u8,
        id: String,
    },
}

impl HeadlessExternalActionEvent {
    /// eve `serializeHeadlessSetupEvent`.
    pub fn to_line(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }
}

impl From<RegistrySetupBlocker> for HeadlessBlocker {
    fn from(blocker: RegistrySetupBlocker) -> Self {
        match blocker {
            RegistrySetupBlocker::InputRequired { question, issue } => {
                Self::InputRequired { question, issue }
            }
            RegistrySetupBlocker::PrerequisiteRequired { prerequisite } => {
                Self::PrerequisiteRequired { prerequisite }
            }
        }
    }
}

/// The registry-setup blocker for the three signals a driver can act on — a
/// required question with no answer (`InteractionRequired`), an answer that
/// failed validation (`InvalidAnswerError`, with an `invalid_answer` issue),
/// and a missing prerequisite (`SetupPrerequisiteRequired`). `None` for every
/// other error, which callers report as a plain failure.
pub fn registry_blocker_for(error: &SetupError) -> Option<RegistrySetupBlocker> {
    Some(match error {
        SetupError::InteractionRequired(question) => RegistrySetupBlocker::InputRequired {
            question: setup_question_to_wire(question).ok()?,
            issue: None,
        },
        SetupError::InvalidAnswer { question, message } => RegistrySetupBlocker::InputRequired {
            question: setup_question_to_wire(question).ok()?,
            issue: Some(RegistrySetupIssue {
                code: "invalid_answer".to_string(),
                message: message.clone(),
            }),
        },
        SetupError::PrerequisiteRequired(prerequisite) => {
            RegistrySetupBlocker::PrerequisiteRequired {
                prerequisite: (**prerequisite).clone(),
            }
        }
        _ => return None,
    })
}

/// The `blocked` event eve's non-interactive setup commands emit for the
/// errors [`registry_blocker_for`] recognizes. `None` for every other error,
/// which the caller reports as a plain failure (exit 1, not 2).
pub fn blocked_event_for(error: &SetupError) -> Option<HeadlessIntegrationSetupEvent> {
    let blocker = registry_blocker_for(error)?;
    Some(HeadlessIntegrationSetupEvent::Blocked {
        version: 1,
        blocker: Box::new(blocker.into()),
    })
}

/// eve `HeadlessSetupEvent`: the NDJSON lines `adam add --non-interactive`
/// writes while it installs a registry item and runs its declared setups
/// (`progress` and `completed` on stdout, `blocked` and `failed` on stderr).
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HeadlessSetupEvent {
    Progress {
        version: u8,
        message: String,
    },
    Completed {
        version: u8,
        item: String,
        #[serde(rename = "completedItems")]
        completed_items: Vec<String>,
        #[serde(rename = "deploymentRequired", skip_serializing_if = "Option::is_none")]
        deployment_required: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        next: Option<HeadlessSetupCommand>,
    },
    Blocked {
        version: u8,
        item: String,
        installed: bool,
        #[serde(rename = "completedItems")]
        completed_items: Vec<String>,
        #[serde(flatten)]
        blocker: Box<HeadlessBlocker>,
        next: HeadlessSetupCommand,
    },
    Failed {
        version: u8,
        item: String,
        #[serde(rename = "completedItems")]
        completed_items: Vec<String>,
        message: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        next: Option<HeadlessSetupCommand>,
        /// Set only for an install (not a declared-setup) failure (eve
        /// `installRegistryItemTransaction`'s `failureCode`); adam has one code
        /// (`dependency_install`), since eve's pnpm-specific `pnpm_build_policy` has no adam
        /// equivalent.
        #[serde(rename = "failureCode", skip_serializing_if = "Option::is_none")]
        failure_code: Option<&'static str>,
        #[serde(rename = "rolledBack", skip_serializing_if = "Option::is_none")]
        rolled_back: Option<bool>,
        #[serde(skip_serializing_if = "Vec::is_empty")]
        changed: Vec<String>,
    },
}

impl HeadlessSetupEvent {
    pub fn progress(message: impl Into<String>) -> Self {
        Self::Progress {
            version: 1,
            message: message.into(),
        }
    }

    /// eve `reportHeadlessSetupCompletion`'s event: a completion that needs a
    /// deploy says so and points at `adam deploy`.
    pub fn completed(item: impl Into<String>, deployment_required: bool) -> Self {
        let item = item.into();
        Self::Completed {
            version: 1,
            completed_items: vec![item.clone()],
            item,
            deployment_required: deployment_required.then_some(true),
            next: deployment_required.then(|| HeadlessSetupCommand {
                command: "adam".to_string(),
                args: vec!["deploy".to_string()],
            }),
        }
    }

    /// A declared setup stopped on `blocker`; `next` resumes it with every
    /// answer so far (eve `runDeclaredSetups`' blocked branch).
    pub fn blocked(
        item: &str,
        installed: bool,
        answers: &SetupAnswerMap,
        blocker: RegistrySetupBlocker,
    ) -> Self {
        let question = match &blocker {
            RegistrySetupBlocker::InputRequired { question, .. } => Some(question.clone()),
            RegistrySetupBlocker::PrerequisiteRequired { .. } => None,
        };
        Self::Blocked {
            version: 1,
            item: item.to_string(),
            installed,
            completed_items: Vec::new(),
            next: headless_setup_continuation(item, installed, answers, question.as_ref()),
            blocker: Box::new(blocker.into()),
        }
    }

    /// A declared setup failed outright (eve `runDeclaredSetups`' catch).
    pub fn failed(item: &str, message: impl Into<String>, answers: &SetupAnswerMap) -> Self {
        Self::Failed {
            version: 1,
            item: item.to_string(),
            completed_items: Vec::new(),
            message: message.into(),
            next: Some(headless_setup_continuation(item, true, answers, None)),
            failure_code: None,
            rolled_back: None,
            changed: Vec::new(),
        }
    }

    /// An item's install transaction failed and was rolled back (fully or partially), before any
    /// declared setup ran (eve `installRegistryItemTransaction`'s catch). Unlike [`Self::failed`]
    /// (a declared setup's own failure), there is no resume command: nothing installed, so
    /// nothing to resume setup for.
    pub fn install_failed(
        item: &str,
        message: impl Into<String>,
        rolled_back: bool,
        changed: Vec<String>,
    ) -> Self {
        Self::Failed {
            version: 1,
            item: item.to_string(),
            completed_items: Vec::new(),
            message: message.into(),
            next: None,
            failure_code: Some("dependency_install"),
            rolled_back: Some(rolled_back),
            changed,
        }
    }

    /// eve `serializeHeadlessSetupEvent`.
    pub fn to_line(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }
}

/// The exit code eve's non-interactive setup commands use for a blocked run.
pub const BLOCKED_EXIT_CODE: i32 = 2;

#[cfg(test)]
mod tests {
    //! Ports eve `cli/commands/setup-answers.test.ts`.

    use super::*;
    use crate::ask::{AnyQuestion, Question, SelectOption};
    use serde_json::json;

    fn parse_all(flags: &[&str]) -> SetupAnswerMap {
        collect_setup_answers(
            flags
                .iter()
                .map(|flag| parse_setup_answer(flag).expect("valid answer")),
        )
    }

    #[test]
    fn accumulates_json_values() {
        let answers = parse_all(&[r#"mode="portable""#, r#"events=["issues","pull_request"]"#]);
        assert_eq!(
            answers,
            collect_setup_answers([
                ("mode".to_string(), json!("portable")),
                ("events".to_string(), json!(["issues", "pull_request"])),
            ])
        );
    }

    #[test]
    fn rejects_unquoted_string_values() {
        let error = parse_setup_answer("mode=portable").expect_err("bare string");
        assert!(error.contains("must be JSON"), "{error}");
        assert!(error.contains(r#"'mode="value"'"#), "{error}");
    }

    #[test]
    fn rejects_a_missing_separator_and_an_empty_key() {
        assert_eq!(
            parse_setup_answer("mode").expect_err("no ="),
            "Expected \"key=value\"."
        );
        assert_eq!(
            parse_setup_answer("=1").expect_err("leading ="),
            "Expected \"key=value\"."
        );
        assert_eq!(
            parse_setup_answer("  =1").expect_err("blank key"),
            "Setup answer key cannot be empty."
        );
    }

    #[test]
    fn keeps_everything_after_the_first_separator_and_trims_the_key() {
        assert_eq!(
            parse_setup_answer(r#" url ="a=b""#).expect("valid"),
            ("url".to_string(), json!("a=b"))
        );
    }

    #[test]
    fn a_later_answer_for_the_same_key_wins() {
        let answers = parse_all(&["enabled=false", "enabled=true"]);
        assert_eq!(answers.get("enabled"), Some(&json!(true)));
    }

    fn text_question(key: &str) -> SetupWireQuestion {
        SetupWireQuestion::Text {
            key: key.to_string(),
            message: "Phone number?".to_string(),
            required: true,
            placeholder: None,
            sensitive: false,
        }
    }

    #[test]
    fn builds_a_resume_command_with_a_non_secret_answer_placeholder() {
        assert_eq!(
            headless_setup_continuation(
                "channel/github",
                true,
                &SetupAnswerMap::new(),
                Some(&text_question("phoneNumber")),
            ),
            HeadlessSetupCommand {
                command: "adam".to_string(),
                args: [
                    "add",
                    "channel/github",
                    "--non-interactive",
                    "--skip-install",
                    "--answer",
                    "phoneNumber=<JSON value>",
                ]
                .map(str::to_string)
                .to_vec(),
            }
        );
    }

    #[test]
    fn preserves_accumulated_answers_in_a_resume_command() {
        let answers = parse_all(&[r#"mode="portable""#, r#"events=["issues","pull_request"]"#]);
        let command = headless_setup_continuation(
            "channel/github",
            true,
            &answers,
            Some(&text_question("team")),
        );
        // `BTreeMap` orders keys; eve keeps insertion order. The set of flags
        // and their JSON encodings are the same.
        assert_eq!(
            command.args,
            [
                "add",
                "channel/github",
                "--non-interactive",
                "--skip-install",
                "--answer",
                r#"events=["issues","pull_request"]"#,
                "--answer",
                r#"mode="portable""#,
                "--answer",
                "team=<JSON value>",
            ]
            .map(str::to_string)
            .to_vec()
        );
    }

    #[test]
    fn does_not_put_a_secret_answer_placeholder_on_the_command_line() {
        let question = SetupWireQuestion::Environment {
            key: "apiKey".to_string(),
            message: "API key?".to_string(),
            required: true,
            variable: "LINEAR_API_KEY".to_string(),
            sensitive: true,
        };
        assert_eq!(
            headless_setup_continuation(
                "connection/linear",
                true,
                &SetupAnswerMap::new(),
                Some(&question)
            )
            .args,
            [
                "add",
                "connection/linear",
                "--non-interactive",
                "--skip-install"
            ]
            .map(str::to_string)
            .to_vec()
        );
    }

    #[test]
    fn unknown_keys_name_the_expected_set() {
        let answers = parse_all(&[r#"hots="me@box""#, r#"path="/srv""#]);
        let error = reject_unknown_answer_keys(&answers, &["host", "path", "port"], "adam link")
            .expect_err("typo");
        assert_eq!(
            error.to_string(),
            "Unknown setup answer \"hots\" for `adam link`; expected one of: host, path, port."
        );
        assert!(reject_unknown_answer_keys(&parse_all(&["port=22"]), &["port"], "x").is_ok());
        let none = reject_unknown_answer_keys(&parse_all(&["a=1", "b=2"]), &[], "adam link")
            .expect_err("no questions");
        assert_eq!(
            none.to_string(),
            "Unknown setup answers \"a\", \"b\" for `adam link`; it asks no questions."
        );
    }

    fn select() -> AnyQuestion {
        AnyQuestion::Single(Question::select(
            "mode",
            "Mode?",
            vec![SelectOption::id_valued("portable", "Portable")],
        ))
    }

    #[test]
    fn a_missing_answer_blocks_with_the_wire_question() {
        let event = blocked_event_for(&SetupError::InteractionRequired(Box::new(select())))
            .expect("blocked");
        let line: Value = serde_json::from_str(&event.to_line()).expect("json");
        assert_eq!(line["version"], json!(1));
        assert_eq!(line["type"], json!("blocked"));
        assert_eq!(line["status"], json!("input_required"));
        assert_eq!(line["question"]["key"], json!("mode"));
        assert_eq!(line["question"]["kind"], json!("select"));
        assert!(line.get("issue").is_none());
    }

    #[test]
    fn an_invalid_answer_blocks_with_an_invalid_answer_issue() {
        let error = SetupError::invalid_answer(&select(), "Invalid answer for \"mode\": x.");
        let line: Value =
            serde_json::from_str(&blocked_event_for(&error).expect("blocked").to_line())
                .expect("json");
        assert_eq!(
            line["issue"],
            json!({ "code": "invalid_answer", "message": "Invalid answer for \"mode\": x." })
        );
    }

    #[test]
    fn a_missing_prerequisite_blocks_with_the_prerequisite() {
        let error = SetupError::PrerequisiteRequired(Box::new(SetupPrerequisite::Command {
            code: "gh_missing".to_string(),
            message: "Install gh.".to_string(),
            command: "gh".to_string(),
        }));
        let line: Value =
            serde_json::from_str(&blocked_event_for(&error).expect("blocked").to_line())
                .expect("json");
        assert_eq!(line["status"], json!("prerequisite_required"));
        assert_eq!(line["prerequisite"]["command"], json!("gh"));
    }

    #[test]
    fn other_errors_are_plain_failures() {
        assert!(blocked_event_for(&SetupError::message("boom")).is_none());
        assert_eq!(
            HeadlessIntegrationSetupEvent::completed("slack").to_line(),
            r#"{"type":"completed","version":1,"item":"slack"}"#
        );
    }

    /// Ports eve `integration-setup.test.ts` "marks external actions as
    /// blocking while the command keeps running"'s event-shape half; the
    /// wiring half is [`crate::integrations::shared::ui::tests::headless_begin_external_action_emits_a_blocking_pair`].
    #[test]
    fn external_action_events_pair_by_id() {
        let started: Value = serde_json::from_str(
            &HeadlessExternalActionEvent::ExternalAction {
                version: 1,
                id: "external-action-1".to_string(),
                blocking: true,
                message: "Authorize Photon".to_string(),
                url: "https://example.com/device".to_string(),
                user_code: Some("ABCD1234".to_string()),
            }
            .to_line(),
        )
        .expect("json");
        assert_eq!(started["type"], json!("external_action"));
        assert_eq!(started["blocking"], json!(true));
        assert_eq!(started["userCode"], json!("ABCD1234"));

        let resolved: Value = serde_json::from_str(
            &HeadlessExternalActionEvent::ExternalActionResolved {
                version: 1,
                id: "external-action-1".to_string(),
            }
            .to_line(),
        )
        .expect("json");
        assert_eq!(
            resolved,
            json!({ "type": "external_action_resolved", "version": 1, "id": "external-action-1" })
        );
    }

    #[test]
    fn registry_completion_names_the_item_and_a_required_deploy() {
        let line: Value =
            serde_json::from_str(&HeadlessSetupEvent::completed("channel/web", false).to_line())
                .expect("json");
        assert_eq!(
            line,
            json!({"version": 1, "type": "completed", "item": "channel/web", "completedItems": ["channel/web"]})
        );
        let line: Value =
            serde_json::from_str(&HeadlessSetupEvent::completed("channel/web", true).to_line())
                .expect("json");
        assert_eq!(
            line,
            json!({
                "version": 1,
                "type": "completed",
                "item": "channel/web",
                "completedItems": ["channel/web"],
                "deploymentRequired": true,
                "next": {"command": "adam", "args": ["deploy"]}
            })
        );
    }

    #[test]
    fn a_blocked_registry_setup_resumes_with_skip_install_and_its_answers() {
        let answers = parse_all(&[r#"mode="portable""#]);
        let blocker = registry_blocker_for(&SetupError::InteractionRequired(Box::new(select())))
            .expect("blocker");
        let line: Value = serde_json::from_str(
            &HeadlessSetupEvent::blocked("channel/web", true, &answers, blocker).to_line(),
        )
        .expect("json");
        assert_eq!(line["type"], json!("blocked"));
        assert_eq!(line["item"], json!("channel/web"));
        assert_eq!(line["installed"], json!(true));
        assert_eq!(line["completedItems"], json!([]));
        assert_eq!(line["status"], json!("input_required"));
        assert_eq!(
            line["next"],
            json!({
                "command": "adam",
                "args": [
                    "add", "channel/web", "--non-interactive", "--skip-install",
                    "--answer", "mode=\"portable\"",
                    "--answer", format!("{}=<JSON value>", line["question"]["key"].as_str().unwrap())
                ]
            })
        );
    }

    #[test]
    fn a_failed_registry_setup_carries_the_message_and_a_resume_command() {
        let line: Value = serde_json::from_str(
            &HeadlessSetupEvent::failed("channel/web", "boom", &SetupAnswerMap::new()).to_line(),
        )
        .expect("json");
        assert_eq!(
            line,
            json!({
                "version": 1,
                "type": "failed",
                "item": "channel/web",
                "completedItems": [],
                "message": "boom",
                "next": {"command": "adam", "args": ["add", "channel/web", "--non-interactive", "--skip-install"]}
            })
        );
        assert_eq!(
            HeadlessSetupEvent::progress("Installed channel/web").to_line(),
            r#"{"type":"progress","version":1,"message":"Installed channel/web"}"#
        );
    }
}
