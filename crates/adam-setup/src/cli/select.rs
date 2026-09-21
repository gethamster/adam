//! Line-oriented select rendering for the plain-terminal prompter.
//!
//! eve's plain prompter drives `@clack/core` in raw mode; adam's plain
//! prompter renders a numbered list and reads one line when there is no tty
//! (a pipe, CI, a scripted test), while the repainting arrow-key rendering
//! lives in [`crate::cli::select_component`]. The selection *semantics* —
//! disabled rows, locked rows, featured viewport, search filtering, the
//! trailing submit row — are shared with the interactive driver and with
//! `adam-tui` through [`super::select_state`], and each row is painted
//! through the same [`super::option_row`] every other surface uses, so a
//! piped run reads consistently with an interactive one.

use crate::cli::colors::PromptColors;
use crate::cli::option_row::{OptionRowInput, UNICODE_ROW_GLYPHS, resolve_option_row_state};
use crate::cli::prompt_ui::render_planner_navigation;
use crate::cli::select_state::filter_options;
use crate::prompter::plain::{PromptInput, PromptOut};
use crate::prompter::{MultiSelectOptions, PromptOption, SingleSelectOptions};
use crate::{SetupError, SetupResult};

fn render_row(
    colors: &dyn PromptColors,
    index: usize,
    option: &PromptOption,
    marked: bool,
) -> String {
    let width = 0i64;
    let row = crate::cli::option_row::render_option_row(OptionRowInput {
        colors,
        glyphs: UNICODE_ROW_GLYPHS,
        label: &option.label,
        hint: option.hint.as_deref(),
        focus_hint: None,
        is_cursor: false,
        state: resolve_option_row_state(option, marked),
        placeholder: true,
        hint_padding: Some(width),
        accent: option.accent,
    });
    format!("{}) {row}", index + 1)
}

fn print_header(
    out: &dyn PromptOut,
    colors: &dyn PromptColors,
    common: &crate::prompter::SelectCommon,
) {
    for notice in &common.notices {
        out.write(&format!("{}  {}\n", colors.dim("\u{2502}"), notice.text));
    }
    out.write(&format!(
        "{}\n{}  {}\n",
        colors.dim("\u{2502}"),
        colors.dim("\u{2502}"),
        common.message
    ));
    if let Some(description) = &common.description {
        out.write(&format!(
            "{}  {}\n",
            colors.dim("\u{2502}"),
            colors.dim(description)
        ));
    }
    for fact in &common.metadata {
        out.write(&format!(
            "{}  {} {}\n",
            colors.dim("\u{2502}"),
            colors.dim(&format!("{}:", fact.label)),
            fact.value
        ));
    }
    if let Some(navigation) = &common.navigation {
        out.write(&render_planner_navigation(
            navigation,
            colors,
            &colors.dim("\u{2502}"),
        ));
    }
}

/// Resolves a typed answer to an option value: a 1-based index, or an exact
/// value/label match.
fn resolve(options: &[PromptOption], raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(index) = trimmed.parse::<usize>()
        && index >= 1
        && let Some(option) = options.get(index - 1)
        && !option.disabled
    {
        return Some(option.value.clone());
    }
    options
        .iter()
        .find(|option| {
            !option.disabled
                && (option.value.eq_ignore_ascii_case(trimmed)
                    || option.label.eq_ignore_ascii_case(trimmed))
        })
        .map(|option| option.value.clone())
}

/// Runs one single-select through a line-oriented terminal.
pub fn run_single_select(
    out: &dyn PromptOut,
    colors: &dyn PromptColors,
    input: &dyn PromptInput,
    opts: &SingleSelectOptions,
) -> SetupResult<String> {
    // A non-empty query pre-filters the list exactly as the interactive
    // searchable picker's default (unfiltered) view would show it, so a
    // piped run and a tty run agree on option order; there is no live
    // re-filtering without a tty, so `search`/`placeholder` only affect the
    // interactive driver.
    let options: Vec<PromptOption> = filter_options(&opts.common.options, "", None);
    if options.is_empty() {
        return Err(SetupError::message(format!(
            "No options to choose from for \"{}\".",
            opts.common.message
        )));
    }
    loop {
        print_header(out, colors, &opts.common);
        for (index, option) in options.iter().enumerate() {
            let marked = opts.initial_value.as_deref() == Some(option.value.as_str());
            out.write(&format!(
                "{}  {}\n",
                colors.dim("\u{2502}"),
                render_row(colors, index, option, marked)
            ));
        }
        let hint = opts
            .initial_value
            .as_deref()
            .map(|value| format!(" [{value}]"))
            .unwrap_or_default();
        out.write(&format!(
            "{}  {}\n",
            colors.dim("\u{2514}"),
            colors.dim(&format!("Choose 1-{}{hint}", options.len()))
        ));
        let Some(raw) = input.read_line() else {
            return Err(SetupError::Cancelled);
        };
        if raw.trim().is_empty()
            && let Some(initial) = &opts.initial_value
        {
            return Ok(initial.clone());
        }
        if let Some(value) = resolve(&options, &raw) {
            return Ok(value);
        }
        out.write(&format!(
            "{}  {}\n",
            colors.dim("\u{2502}"),
            colors.red("Not one of the options.")
        ));
    }
}

/// Runs one multi-select through a line-oriented terminal. Locked rows join
/// every answer; disabled rows are refused.
pub fn run_multi_select(
    out: &dyn PromptOut,
    colors: &dyn PromptColors,
    input: &dyn PromptInput,
    opts: &MultiSelectOptions,
) -> SetupResult<Vec<String>> {
    let options: Vec<PromptOption> = filter_options(&opts.common.options, "", None);
    loop {
        print_header(out, colors, &opts.common);
        for (index, option) in options.iter().enumerate() {
            let marked = opts
                .initial_values
                .iter()
                .any(|value| value == &option.value);
            out.write(&format!(
                "{}  {}\n",
                colors.dim("\u{2502}"),
                render_row(colors, index, option, marked)
            ));
        }
        out.write(&format!(
            "{}  {}\n",
            colors.dim("\u{2514}"),
            colors.dim("Choose with a comma-separated list, or press enter to accept.")
        ));
        let Some(raw) = input.read_line() else {
            return Err(SetupError::Cancelled);
        };
        let mut chosen: Vec<String> = Vec::new();
        if raw.trim().is_empty() {
            chosen.extend(opts.initial_values.iter().cloned());
        } else {
            let mut bad = false;
            for part in raw.split(',') {
                match resolve(&options, part) {
                    Some(value) if !chosen.contains(&value) => chosen.push(value),
                    Some(_) => {}
                    None => {
                        bad = true;
                        break;
                    }
                }
            }
            if bad {
                out.write(&format!(
                    "{}  {}\n",
                    colors.dim("\u{2502}"),
                    colors.red("Not one of the options.")
                ));
                continue;
            }
        }
        for option in &options {
            if option.locked && !chosen.contains(&option.value) {
                chosen.push(option.value.clone());
            }
        }
        if opts.common.required && chosen.is_empty() {
            out.write(&format!(
                "{}  {}\n",
                colors.dim("\u{2502}"),
                colors.red("Choose at least one.")
            ));
            continue;
        }
        return Ok(chosen);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::colors::NoColors;
    use crate::prompter::plain::{RecordingOut, ScriptedInput};
    use crate::prompter::{PromptOption, SelectCommon};

    fn common(options: Vec<PromptOption>) -> SelectCommon {
        SelectCommon {
            message: "Pick one".to_string(),
            options,
            ..Default::default()
        }
    }

    #[test]
    fn resolves_a_numbered_answer() {
        let out = RecordingOut::new();
        let input = ScriptedInput::new(["2"]);
        let opts = SingleSelectOptions {
            common: common(vec![
                PromptOption::new("a", "A"),
                PromptOption::new("b", "B"),
            ]),
            ..Default::default()
        };
        let result = run_single_select(&out, &NoColors, &input, &opts).unwrap();
        assert_eq!(result, "b");
    }

    #[test]
    fn resolves_a_label_answer_case_insensitively() {
        let out = RecordingOut::new();
        let input = ScriptedInput::new(["b"]);
        let opts = SingleSelectOptions {
            common: common(vec![
                PromptOption::new("a", "A"),
                PromptOption::new("b", "B"),
            ]),
            ..Default::default()
        };
        let result = run_single_select(&out, &NoColors, &input, &opts).unwrap();
        assert_eq!(result, "b");
    }

    #[test]
    fn falls_back_to_the_initial_value_on_an_empty_line() {
        let out = RecordingOut::new();
        let input = ScriptedInput::new([""]);
        let opts = SingleSelectOptions {
            common: common(vec![
                PromptOption::new("a", "A"),
                PromptOption::new("b", "B"),
            ]),
            initial_value: Some("b".to_string()),
            ..Default::default()
        };
        let result = run_single_select(&out, &NoColors, &input, &opts).unwrap();
        assert_eq!(result, "b");
    }

    #[test]
    fn reprompts_on_an_unresolvable_answer() {
        let out = RecordingOut::new();
        let input = ScriptedInput::new(["zzz", "1"]);
        let opts = SingleSelectOptions {
            common: common(vec![PromptOption::new("a", "A")]),
            ..Default::default()
        };
        let result = run_single_select(&out, &NoColors, &input, &opts).unwrap();
        assert_eq!(result, "a");
        assert!(out.contents().contains("Not one of the options."));
    }

    #[test]
    fn cancels_on_end_of_input() {
        let out = RecordingOut::new();
        let input = ScriptedInput::new(Vec::<String>::new());
        let opts = SingleSelectOptions {
            common: common(vec![PromptOption::new("a", "A")]),
            ..Default::default()
        };
        assert!(matches!(
            run_single_select(&out, &NoColors, &input, &opts),
            Err(SetupError::Cancelled)
        ));
    }

    #[test]
    fn refuses_an_empty_option_list() {
        let out = RecordingOut::new();
        let input = ScriptedInput::new(Vec::<String>::new());
        let opts = SingleSelectOptions {
            common: common(Vec::new()),
            ..Default::default()
        };
        assert!(run_single_select(&out, &NoColors, &input, &opts).is_err());
    }

    #[test]
    fn multi_select_parses_a_comma_separated_list() {
        let out = RecordingOut::new();
        let input = ScriptedInput::new(["a, c"]);
        let opts = MultiSelectOptions {
            common: common(vec![
                PromptOption::new("a", "A"),
                PromptOption::new("b", "B"),
                PromptOption::new("c", "C"),
            ]),
            ..Default::default()
        };
        let result = run_multi_select(&out, &NoColors, &input, &opts).unwrap();
        assert_eq!(result, vec!["a".to_string(), "c".to_string()]);
    }

    #[test]
    fn multi_select_always_includes_locked_options() {
        let out = RecordingOut::new();
        let input = ScriptedInput::new(["a"]);
        let opts = MultiSelectOptions {
            common: common(vec![
                PromptOption::new("a", "A"),
                PromptOption {
                    locked: true,
                    ..PromptOption::new("b", "B")
                },
            ]),
            ..Default::default()
        };
        let result = run_multi_select(&out, &NoColors, &input, &opts).unwrap();
        assert_eq!(result, vec!["a".to_string(), "b".to_string()]);
    }

    #[test]
    fn multi_select_defaults_to_initial_values_on_an_empty_line() {
        let out = RecordingOut::new();
        let input = ScriptedInput::new([""]);
        let opts = MultiSelectOptions {
            common: common(vec![
                PromptOption::new("a", "A"),
                PromptOption::new("b", "B"),
            ]),
            initial_values: vec!["b".to_string()],
        };
        let result = run_multi_select(&out, &NoColors, &input, &opts).unwrap();
        assert_eq!(result, vec!["b".to_string()]);
    }

    #[test]
    fn multi_select_requires_at_least_one_choice_when_required() {
        let out = RecordingOut::new();
        let input = ScriptedInput::new(["", "a"]);
        let opts = MultiSelectOptions {
            common: SelectCommon {
                required: true,
                ..common(vec![PromptOption::new("a", "A")])
            },
            ..Default::default()
        };
        let result = run_multi_select(&out, &NoColors, &input, &opts).unwrap();
        assert_eq!(result, vec!["a".to_string()]);
        assert!(out.contents().contains("Choose at least one."));
    }
}
