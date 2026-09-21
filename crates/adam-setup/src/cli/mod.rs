//! The terminal presentation tier (eve `setup/cli/*`).
//!
//! Everything here is pure rendering and pure state: the rail glyphs, the
//! option row, the searchable select state machine, the rail log. The
//! [`crate::prompter::PlainPrompter`] composes them into the plain-terminal
//! `Prompter`; `adam-tui` composes the same state machines into its panel.

pub mod channel_setup_prompter;
pub mod colors;
pub mod command_output;
pub mod option_row;
pub mod prompt_ui;
pub mod rail_log;
pub mod select;
pub mod select_component;
pub mod select_option_codec;
pub mod select_state;
pub mod whimsy;

pub use colors::{AnsiColors, NoColors, PromptColors, strip_ansi};

// Re-exports mirroring eve `setup/cli/index.ts`.
pub use channel_setup_prompter::{
    ChannelSetupAction, ChannelSetupAwaitChoice, ChannelSetupChoice, ChannelSetupChoiceOptions,
    ChannelSetupLog, ConnectionSelectOption, DisabledChannelReasons, with_phase,
};
pub use command_output::{PromptCommandLog, create_prompt_command_output};
pub use prompt_ui::{
    CORNER, LeadingRail, PromptState, RAIL, bullet_for, corner_for, format_prompt_cancellation,
    format_prompt_header, format_prompt_opener, format_prompt_outro, format_prompt_submission,
    format_rail_line, rail_for, render_multiselect_prompt, render_planner_navigation,
    render_searchable_select, render_select_prompt,
};
pub use rail_log::{RailLog, RailLogOptions, create_rail_log};
pub use select_component::{
    RunSelectComponentInput, SelectComponent, SelectGuard, SelectRunOutcome, run_select_component,
};
pub use select_option_codec::{SelectOptionCodec, create_select_option_codec};
pub use whimsy::{WhimsyTask, whimsy_for, whimsy_pool};
