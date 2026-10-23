use std::cell::Cell;
use std::path::Path;
use std::process::ExitStatus;

#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
#[cfg(windows)]
use std::os::windows::process::ExitStatusExt;

use super::{InitOptions, hand_off_with};

fn options(non_interactive: bool) -> InitOptions {
    InitOptions {
        root: ".".to_string(),
        target: Some("agent".to_string()),
        model: None,
        reasoning: None,
        name: None,
        adam_path: None,
        non_interactive,
        with_web_chat: false,
        agents: None,
        answers: Vec::new(),
    }
}

fn no_spawn(_: &Path, _: bool) -> std::io::Result<ExitStatus> {
    panic!("this handoff must not spawn development")
}

#[test]
fn source3596_explicit_non_interactive_never_spawns_in_an_interactive_terminal() {
    for fresh in [true, false] {
        let result = hand_off_with(
            &options(true),
            Path::new("fixture-agent"),
            fresh,
            false,
            || true,
            no_spawn,
        );
        assert_eq!(result.unwrap(), 0);
    }
}

#[test]
fn source3596_default_interactive_handoff_preserves_spawn_target_and_onboarding() {
    for fresh in [true, false] {
        let called = Cell::new(false);
        let target = Path::new("fixture-agent");
        let result = hand_off_with(
            &options(false),
            target,
            fresh,
            false,
            || true,
            |path, onboard| {
                called.set(true);
                assert_eq!(path, target);
                assert_eq!(onboard, fresh);
                Ok(ExitStatus::from_raw(0))
            },
        );
        assert_eq!(result.unwrap(), 0);
        assert!(called.get());
    }
}

#[test]
fn no_terminal_preserves_the_text_handoff() {
    assert_eq!(
        hand_off_with(
            &options(false),
            Path::new("fixture-agent"),
            true,
            false,
            || false,
            no_spawn
        )
        .unwrap(),
        0
    );
}

#[test]
fn coding_agent_handoff_never_queries_the_terminal_or_spawns() {
    assert_eq!(
        hand_off_with(
            &options(false),
            Path::new("fixture-agent"),
            true,
            true,
            || panic!("coding-agent handoff does not query a terminal"),
            no_spawn,
        )
        .unwrap(),
        0
    );
}

#[test]
fn failed_development_status_remains_an_error() {
    let error = hand_off_with(
        &options(false),
        Path::new("fixture-agent"),
        false,
        false,
        || true,
        |_, _| Ok(ExitStatus::from_raw(256)),
    )
    .unwrap_err();
    assert!(format!("{error:#}").contains("Development server exited unsuccessfully"));
    assert!(error.to_string().contains("exit status:"));
}

#[test]
fn spawn_failure_preserves_target_context_and_the_underlying_error() {
    let error = hand_off_with(
        &options(false),
        Path::new("fixture-agent"),
        true,
        false,
        || true,
        |_, _| {
            Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "fixture denied spawn",
            ))
        },
    )
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("could not start `adam dev` in fixture-agent")
    );
    assert!(format!("{error:#}").contains("fixture denied spawn"));
}
