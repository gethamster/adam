//! Two-stage Escape-to-quit state for an interactive prompt
//! (eve `setup/quit-guard.ts`).
//!
//! The wizard collects several answers in a row, so quitting on the very first
//! Escape is easy to trigger by accident. Instead the first Escape "arms" a
//! quit hint, the second Escape quits, and any other key disarms.

use crate::cli::colors::PromptColors;

/// True after a single Escape, when the next Escape will quit the wizard.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QuitGuardState {
    pub armed: bool,
}

/// Nothing armed yet: the starting state for every prompt.
pub const fn initial_quit_guard_state() -> QuitGuardState {
    QuitGuardState { armed: false }
}

/// Key intents the guard distinguishes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuitGuardEvent {
    Escape,
    OtherKey,
}

/// Side effect the prompt wiring should perform after the transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuitGuardAction {
    None,
    Arm,
    Quit,
    Disarm,
}

/// Advances the guard for a single keypress.
///
/// - Escape while disarmed arms the guard and surfaces the quit hint.
/// - Escape while armed quits.
/// - Any other key while armed disarms (the user kept going), clearing the hint.
pub fn reduce_quit_guard(
    state: QuitGuardState,
    event: QuitGuardEvent,
) -> (QuitGuardState, QuitGuardAction) {
    match event {
        QuitGuardEvent::Escape => {
            if state.armed {
                (state, QuitGuardAction::Quit)
            } else {
                (QuitGuardState { armed: true }, QuitGuardAction::Arm)
            }
        }
        QuitGuardEvent::OtherKey => {
            if state.armed {
                (initial_quit_guard_state(), QuitGuardAction::Disarm)
            } else {
                (state, QuitGuardAction::None)
            }
        }
    }
}

/// The status note shown on the prompt's corner line while the guard is armed.
pub fn quit_hint_note(state: QuitGuardState, colors: &dyn PromptColors) -> Option<String> {
    if !state.armed {
        return None;
    }
    Some(format!(
        "{} {} {}",
        colors.dim("Press"),
        colors.yellow("Esc"),
        colors.dim("again to quit, or any key to continue")
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::colors::NoColors;

    mod reduce_quit_guard {
        use super::*;

        #[test]
        fn arms_on_the_first_escape_without_quitting() {
            let (state, action) =
                reduce_quit_guard(initial_quit_guard_state(), QuitGuardEvent::Escape);
            assert_eq!(action, QuitGuardAction::Arm);
            assert!(state.armed);
        }

        #[test]
        fn quits_on_the_second_consecutive_escape() {
            let (armed, _) = reduce_quit_guard(initial_quit_guard_state(), QuitGuardEvent::Escape);
            let (_, action) = reduce_quit_guard(armed, QuitGuardEvent::Escape);
            assert_eq!(action, QuitGuardAction::Quit);
        }

        #[test]
        fn disarms_when_any_other_key_follows_the_first_escape() {
            let (armed, _) = reduce_quit_guard(initial_quit_guard_state(), QuitGuardEvent::Escape);
            let (state, action) = reduce_quit_guard(armed, QuitGuardEvent::OtherKey);
            assert_eq!(action, QuitGuardAction::Disarm);
            assert!(!state.armed);
        }

        #[test]
        fn does_nothing_for_other_keys_while_disarmed() {
            let (state, action) =
                reduce_quit_guard(initial_quit_guard_state(), QuitGuardEvent::OtherKey);
            assert_eq!(action, QuitGuardAction::None);
            assert_eq!(state, initial_quit_guard_state());
        }

        #[test]
        fn re_arms_after_disarming_so_a_fresh_double_press_still_quits() {
            let (armed, _) = reduce_quit_guard(initial_quit_guard_state(), QuitGuardEvent::Escape);
            let (disarmed, _) = reduce_quit_guard(armed, QuitGuardEvent::OtherKey);
            let (re_armed, action) = reduce_quit_guard(disarmed, QuitGuardEvent::Escape);
            assert_eq!(action, QuitGuardAction::Arm);
            assert_eq!(
                reduce_quit_guard(re_armed, QuitGuardEvent::Escape).1,
                QuitGuardAction::Quit
            );
        }
    }

    mod quit_hint_note {
        use super::*;

        #[test]
        fn returns_nothing_while_disarmed() {
            assert_eq!(quit_hint_note(initial_quit_guard_state(), &NoColors), None);
        }

        #[test]
        fn mentions_pressing_escape_again_to_quit_while_armed() {
            let note = quit_hint_note(QuitGuardState { armed: true }, &NoColors).expect("note");
            assert!(note.contains("Esc"));
            assert!(note.contains("quit"));
        }
    }
}
