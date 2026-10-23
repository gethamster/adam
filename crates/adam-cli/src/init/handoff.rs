//! Init's development handoff, with the terminal and child-spawn dependencies named explicitly.
//! The CLI still re-executes its own Adam binary, never a project's development script.

use std::path::Path;
use std::process::ExitStatus;

use anyhow::anyhow;

use super::InitOptions;

/// A coding agent receives its ready summary; an explicit non-interactive invocation or a
/// non-terminal receives the existing dev command. A human terminal hands off to `adam dev`.
pub(super) fn hand_off(
    options: &InitOptions,
    target: &Path,
    fresh_scaffold: bool,
) -> anyhow::Result<i32> {
    hand_off_with(
        options,
        target,
        fresh_scaffold,
        adam_setup::primitives::in_coding_agent(adam_setup::env::system_env().as_ref()),
        super::has_interactive_terminal,
        super::spawn_dev,
    )
}

fn hand_off_with(
    options: &InitOptions,
    target: &Path,
    fresh_scaffold: bool,
    agent_launched: bool,
    has_interactive_terminal: impl FnOnce() -> bool,
    spawn: impl FnOnce(&Path, bool) -> std::io::Result<ExitStatus>,
) -> anyhow::Result<i32> {
    let dev_command = "adam dev";
    if agent_launched {
        println!(
            "{}",
            adam_setup::init_agent_ready_summary(
                options.model.as_deref(),
                target,
                options.agents.is_some()
            )
        );
        println!(
            "{}",
            adam_setup::init_agent_dev_handoff(target, dev_command)
        );
        return Ok(0);
    }

    let interactive = !options.non_interactive && has_interactive_terminal();
    if !interactive {
        println!(
            "{}",
            adam_setup::init_agent_dev_handoff(target, dev_command)
        );
        return Ok(0);
    }

    println!();
    match spawn(target, fresh_scaffold) {
        Ok(status) if status.success() => Ok(0),
        Ok(status) => Err(anyhow!(
            "Development server exited unsuccessfully in {}.",
            target.display()
        )
        .context(format!("exit status: {status}"))),
        Err(error) => Err(anyhow!(error).context(format!(
            "could not start `adam dev` in {}",
            target.display()
        ))),
    }
}

#[cfg(test)]
mod tests;
