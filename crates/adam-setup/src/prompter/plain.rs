//! The plain-terminal prompter (eve `setup/prompter.ts` `createPrompter`).
//!
//! It owns every glyph: rails, open/filled triangle bullets per step, and a
//! colored corner below the active prompt, all rendered through
//! [`crate::cli::prompt_ui`]. Logging (including a real spinner) is rendered
//! through [`crate::cli::rail_log`]. The repainting TUI implementation lives
//! in `adam-tui` behind its `SetupBridge` seam and shares the state machines
//! in [`crate::cli`].
//!
//! Selection has two drivers, chosen by whether standard input is a tty:
//! [`crate::cli::select_component`] repaints in place with arrow-key
//! navigation; [`crate::cli::select`] is the line-oriented fallback used over
//! a pipe (CI, a scripted test) or when raw mode cannot be entered.

use std::io::{IsTerminal, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;

use crate::cli::colors::{AnsiColors, NoColors, PromptColors};
use crate::cli::prompt_ui::{self, LeadingRail, PromptState};
use crate::cli::rail_log::{RailLog, RailLogOptions, create_rail_log};
use crate::cli::select_component::{
    RunSelectComponentInput, SelectRunOutcome, run_select_component,
};
use crate::prompter::{
    AcknowledgeOptions, MultiSelectOptions, NoteTone, PasswordOptions, Prompter, PrompterLog,
    SingleSelectOptions, TextOptions,
};
use crate::{SetupError, SetupResult};

/// Where a plain prompter writes. Injected so tests capture the rendering.
pub trait PromptOut: Send + Sync {
    fn write(&self, text: &str);
}

/// Writes to stdout.
#[derive(Debug, Default, Clone, Copy)]
pub struct StdoutOut;

impl PromptOut for StdoutOut {
    fn write(&self, text: &str) {
        let mut stdout = std::io::stdout();
        let _ = stdout.write_all(text.as_bytes());
        let _ = stdout.flush();
    }
}

/// Captures every written chunk, for tests.
#[derive(Debug, Default)]
pub struct RecordingOut(std::sync::Mutex<String>);

impl RecordingOut {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn contents(&self) -> String {
        self.0.lock().map(|guard| guard.clone()).unwrap_or_default()
    }
}

impl PromptOut for RecordingOut {
    fn write(&self, text: &str) {
        if let Ok(mut guard) = self.0.lock() {
            guard.push_str(text);
        }
    }
}

/// Where a plain prompter reads keystrokes and lines from. Injected so a
/// scripted input drives the prompter headlessly in tests.
pub trait PromptInput: Send + Sync {
    /// Reads one line. `None` means end of input, which is a cancel.
    fn read_line(&self) -> Option<String>;
    /// Reads one line without echoing it.
    fn read_secret(&self) -> Option<String> {
        self.read_line()
    }
}

/// Reads lines from stdin.
#[derive(Debug, Default, Clone, Copy)]
pub struct StdinInput;

impl PromptInput for StdinInput {
    fn read_line(&self) -> Option<String> {
        let mut buffer = String::new();
        match std::io::stdin().read_line(&mut buffer) {
            Ok(0) | Err(_) => None,
            Ok(_) => Some(buffer.trim_end_matches(['\r', '\n']).to_string()),
        }
    }
}

/// Replays a scripted answer list, for tests.
#[derive(Debug)]
pub struct ScriptedInput(std::sync::Mutex<std::collections::VecDeque<String>>);

impl ScriptedInput {
    pub fn new<I: IntoIterator<Item = S>, S: Into<String>>(lines: I) -> Self {
        Self(std::sync::Mutex::new(
            lines.into_iter().map(Into::into).collect(),
        ))
    }
}

impl PromptInput for ScriptedInput {
    fn read_line(&self) -> Option<String> {
        self.0.lock().ok().and_then(|mut queue| queue.pop_front())
    }
}

/// The plain-terminal `Prompter`.
pub struct PlainPrompter {
    out: Arc<dyn PromptOut>,
    colors: Arc<dyn PromptColors>,
    log: Arc<RailLog>,
    resolved: AtomicUsize,
    input: Arc<dyn PromptInput>,
    /// Whether both ends are a real terminal capable of raw-mode arrow-key
    /// navigation. `false` routes selects through the line-oriented fallback.
    interactive: bool,
}

impl PlainPrompter {
    /// The prompter used by the CLI: ANSI colors, stdout, stdin. Detects
    /// whether standard input is a tty to decide whether selects repaint
    /// interactively or fall back to the line-oriented picker.
    pub fn stdio() -> Self {
        let interactive = std::io::stdin().is_terminal() && std::io::stdout().is_terminal();
        Self::new(
            Arc::new(StdoutOut),
            Arc::new(AnsiColors),
            Arc::new(StdinInput),
            interactive,
        )
    }

    /// A prompter whose rendering is captured and whose answers are
    /// scripted. Never interactive: a scripted run has no real tty to put in
    /// raw mode, so selects always go through the deterministic
    /// line-oriented fallback.
    pub fn scripted<I: IntoIterator<Item = S>, S: Into<String>>(
        lines: I,
    ) -> (Self, Arc<RecordingOut>) {
        let out = Arc::new(RecordingOut::new());
        let prompter = Self::new(
            Arc::clone(&out) as Arc<dyn PromptOut>,
            Arc::new(NoColors),
            Arc::new(ScriptedInput::new(lines)),
            false,
        );
        (prompter, out)
    }

    pub fn new(
        out: Arc<dyn PromptOut>,
        colors: Arc<dyn PromptColors>,
        input: Arc<dyn PromptInput>,
        interactive: bool,
    ) -> Self {
        let columns = if interactive {
            crossterm::terminal::size()
                .ok()
                .map(|(columns, _rows)| columns as usize)
        } else {
            None
        };
        let log = create_rail_log(RailLogOptions {
            colors: Arc::clone(&colors),
            out: Arc::clone(&out),
            is_tty: interactive,
            columns,
        });
        Self {
            log,
            out,
            colors,
            resolved: AtomicUsize::new(0),
            input,
            interactive,
        }
    }

    fn leading_rail(&self) -> LeadingRail {
        if self.resolved.load(Ordering::SeqCst) == 0 {
            LeadingRail::Reset
        } else {
            LeadingRail::Green
        }
    }

    fn header(&self, message: &str) {
        self.out.write(&prompt_ui::format_prompt_header(
            PromptState::Active,
            message,
            &*self.colors,
            self.leading_rail(),
        ));
    }

    fn submission(&self, message: &str, answer: &str) {
        self.out.write(&format!(
            "{}\n",
            prompt_ui::format_prompt_submission(
                PromptState::Submit,
                message,
                answer,
                &*self.colors,
                self.leading_rail()
            )
        ));
    }

    fn read(&self, secret: bool) -> SetupResult<String> {
        let value = if secret {
            self.input.read_secret()
        } else {
            self.input.read_line()
        };
        self.resolved.fetch_add(1, Ordering::SeqCst);
        value.ok_or(SetupError::Cancelled)
    }
}

#[async_trait]
impl Prompter for PlainPrompter {
    async fn text(&self, opts: TextOptions) -> SetupResult<String> {
        for notice in &opts.notices {
            self.log.message(&notice.text);
        }
        loop {
            let suffix = opts
                .default_value
                .as_ref()
                .map(|value| format!(" {}", self.colors.dim(&format!("({value})"))))
                .unwrap_or_default();
            self.header(&format!("{}{suffix}", opts.message));
            let raw = self.read(false)?;
            let value = if raw.is_empty() {
                opts.default_value.clone().unwrap_or_default()
            } else {
                raw
            };
            if let Some(validate) = &opts.validate
                && let Some(problem) = validate(&value)
            {
                self.log.error(&problem);
                continue;
            }
            self.submission(&opts.message, &value);
            return Ok(value);
        }
    }

    async fn password(&self, opts: PasswordOptions) -> SetupResult<String> {
        loop {
            self.header(&opts.message);
            let value = self.read(true)?;
            if let Some(validate) = &opts.validate
                && let Some(problem) = validate(&value)
            {
                self.log.error(&problem);
                continue;
            }
            // Never echo the secret back, even masked to a fixed width: a
            // fixed-width mask still leaks nothing, but echoing the actual
            // length would.
            self.submission(&opts.message, &self.colors.dim("(hidden)"));
            return Ok(value);
        }
    }

    async fn select(&self, opts: SingleSelectOptions) -> SetupResult<String> {
        let leading = self.leading_rail();
        let result = if self.interactive {
            match run_select_component(
                Arc::clone(&self.colors),
                Arc::clone(&self.out),
                RunSelectComponentInput::from_single(&opts, leading),
            )
            .await?
            {
                SelectRunOutcome::Single(value) => value,
                SelectRunOutcome::Multi(_) => {
                    unreachable!("single select always resolves to one value")
                }
            }
        } else {
            crate::cli::select::run_single_select(
                self.out.as_ref(),
                self.colors.as_ref(),
                self.input.as_ref(),
                &opts,
            )?
        };
        self.resolved.fetch_add(1, Ordering::SeqCst);
        if !self.interactive {
            let label = opts
                .common
                .options
                .iter()
                .find(|option| option.value == result)
                .map(|option| option.label.clone())
                .unwrap_or_else(|| result.clone());
            self.submission(&opts.common.message, &label);
        }
        Ok(result)
    }

    async fn select_many(&self, opts: MultiSelectOptions) -> SetupResult<Vec<String>> {
        let leading = self.leading_rail();
        let result = if self.interactive {
            match run_select_component(
                Arc::clone(&self.colors),
                Arc::clone(&self.out),
                RunSelectComponentInput::from_multi(&opts, leading),
            )
            .await?
            {
                SelectRunOutcome::Multi(values) => values,
                SelectRunOutcome::Single(_) => {
                    unreachable!("multi select always resolves to a list")
                }
            }
        } else {
            crate::cli::select::run_multi_select(
                self.out.as_ref(),
                self.colors.as_ref(),
                self.input.as_ref(),
                &opts,
            )?
        };
        self.resolved.fetch_add(1, Ordering::SeqCst);
        if !self.interactive {
            let labels: Vec<String> = opts
                .common
                .options
                .iter()
                .filter(|option| result.contains(&option.value))
                .map(|option| option.label.clone())
                .collect();
            let answer = if labels.is_empty() {
                self.colors.dim("(none selected)")
            } else {
                labels.join(", ")
            };
            self.submission(&opts.common.message, &answer);
        }
        Ok(result)
    }

    async fn acknowledge(&self, opts: AcknowledgeOptions) -> SetupResult<()> {
        // Printed text persists in CLI scrollback, so there is nothing to hold
        // open — render and resolve.
        let rail = prompt_ui::rail_for(PromptState::Active, &*self.colors);
        self.out
            .write(&format!("{rail}  {}\n", self.colors.bold(&opts.message)));
        for line in &opts.lines {
            self.out
                .write(&format!("{rail}  {}\n", self.colors.dim(line)));
        }
        Ok(())
    }

    fn note(&self, message: &str, title: Option<&str>, tone: NoteTone) {
        let paint = |text: &str| match tone {
            NoteTone::Success => self.colors.green(text),
            NoteTone::Warning => self.colors.red(text),
        };
        let rail = prompt_ui::rail_for(PromptState::Active, &*self.colors);
        if let Some(title) = title {
            self.out
                .write(&format!("{rail}  {}\n", paint(&self.colors.bold(title))));
        }
        for line in message.lines() {
            self.out.write(&format!("{rail}  {}\n", paint(line)));
        }
    }

    fn intro(&self, title: &str, subtitle: Option<&str>) {
        let subtitle = subtitle.unwrap_or(crate::prompter::DEFAULT_INTRO_SUBTITLE);
        self.out.write(&prompt_ui::format_prompt_opener(
            title,
            subtitle,
            &*self.colors,
        ));
    }

    fn outro(&self, message: &str) {
        self.out
            .write(&prompt_ui::format_prompt_outro(message, &*self.colors));
    }

    fn log(&self) -> &dyn PrompterLog {
        self.log.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prompter::{PromptOption, SelectCommon};

    #[tokio::test]
    async fn text_prompt_reads_a_scripted_answer_and_prints_a_submission_line() {
        let (prompter, out) = PlainPrompter::scripted(["test00"]);
        let value = prompter.text(TextOptions::new("Name?")).await.unwrap();
        assert_eq!(value, "test00");
        assert!(out.contents().contains("Name?"));
        assert!(out.contents().contains("test00"));
    }

    #[tokio::test]
    async fn password_prompt_never_echoes_the_secret() {
        let (prompter, out) = PlainPrompter::scripted(["hunter2"]);
        let value = prompter
            .password(PasswordOptions {
                message: "Key?".to_string(),
                validate: None,
            })
            .await
            .unwrap();
        assert_eq!(value, "hunter2");
        assert!(!out.contents().contains("hunter2"));
    }

    #[tokio::test]
    async fn select_falls_back_to_the_line_oriented_picker_when_not_interactive() {
        let (prompter, out) = PlainPrompter::scripted(["1"]);
        let opts = SingleSelectOptions {
            common: SelectCommon {
                message: "Pick".to_string(),
                options: vec![PromptOption::new("a", "A")],
                ..Default::default()
            },
            ..Default::default()
        };
        let value = prompter.select(opts).await.unwrap();
        assert_eq!(value, "a");
        assert!(out.contents().contains("Pick"));
    }

    #[tokio::test]
    async fn cancels_when_scripted_input_runs_out() {
        let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());
        let result = prompter.text(TextOptions::new("Name?")).await;
        assert!(matches!(result, Err(SetupError::Cancelled)));
    }

    #[tokio::test]
    async fn intro_and_outro_render_through_prompt_ui() {
        let (prompter, out) = PlainPrompter::scripted(Vec::<String>::new());
        prompter.intro("adam", Some("subtitle"));
        prompter.outro("Done.");
        let text = out.contents();
        assert!(text.contains("adam"));
        assert!(text.contains("subtitle"));
        assert!(text.contains("Done."));
    }
}
