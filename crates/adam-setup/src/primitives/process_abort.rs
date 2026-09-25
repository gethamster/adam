//! Coupling a parent cancel to a child process (eve
//! `setup/primitives/process-abort.ts`).
//!
//! eve's "removes the abort listener when the child has already closed" is
//! **adapted**: that test guards eve's event-listener architecture against
//! double-firing after a normal exit. [`wait_with_abort`] is a polling loop
//! that returns as soon as it observes a normal exit and holds no listener
//! afterward, so there is structurally no listener to leak.

use std::time::Duration;

use tokio::process::Child;

use crate::step::Signal;

/// How long a child gets to exit after the polite terminate before it is
/// killed outright.
pub const ABORT_KILL_GRACE: Duration = Duration::from_secs(5);

/// How often the signal is polled while waiting on a child.
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Couples a cancellation signal to a child process and guarantees eventual
/// termination, then resolves with the child's exit status.
///
/// eve attaches an `abort` listener and escalates `SIGTERM` to `SIGKILL` after
/// a grace period. Rust has no listener to attach to, so the same guarantee is
/// produced by racing the child against a poll of the signal.
pub async fn wait_with_abort(child: &mut Child, signal: &Signal) -> std::io::Result<AbortableExit> {
    loop {
        if let Some(status) = child.try_wait()? {
            return Ok(AbortableExit::Exited(status));
        }
        if signal.aborted() {
            return terminate(child).await.map(|()| AbortableExit::Aborted);
        }
        // Polling is the whole mechanism here; the workspace lint targets
        // durable workflow bodies, which a child-process wait is not.
        #[allow(clippy::disallowed_methods)]
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

/// How an abortable wait ended.
#[derive(Debug)]
pub enum AbortableExit {
    Exited(std::process::ExitStatus),
    Aborted,
}

impl AbortableExit {
    pub fn is_aborted(&self) -> bool {
        matches!(self, Self::Aborted)
    }
}

/// Terminates a child politely, escalating to a kill after
/// [`ABORT_KILL_GRACE`].
pub async fn terminate(child: &mut Child) -> std::io::Result<()> {
    #[cfg(unix)]
    if let Some(id) = child.id() {
        // SIGTERM first: a package manager or deploy CLI gets to clean up.
        unsafe_send_sigterm(id);
    }
    #[cfg(not(unix))]
    let _ = child.start_kill();

    let deadline = ABORT_KILL_GRACE;
    let mut waited = Duration::ZERO;
    while waited < deadline {
        if child.try_wait()?.is_some() {
            return Ok(());
        }
        // See the note above: this is a grace period, not a workflow body.
        #[allow(clippy::disallowed_methods)]
        tokio::time::sleep(POLL_INTERVAL).await;
        waited += POLL_INTERVAL;
    }
    child.start_kill()?;
    Ok(())
}

#[cfg(unix)]
fn unsafe_send_sigterm(id: u32) {
    // `libc` is not a dependency of this crate, so the terminate is delegated
    // to `kill(1)`, which every supported host has. A failure here simply
    // falls through to the kill escalation above.
    let _ = std::process::Command::new("kill")
        .arg("-TERM")
        .arg(id.to_string())
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn returns_the_exit_status_of_a_child_that_finishes() {
        let mut child = tokio::process::Command::new("true")
            .spawn()
            .expect("spawn true");
        let exit = wait_with_abort(&mut child, &Signal::none())
            .await
            .expect("wait");
        match exit {
            AbortableExit::Exited(status) => assert!(status.success()),
            AbortableExit::Aborted => panic!("expected an exit"),
        }
    }

    #[tokio::test]
    async fn terminates_a_child_when_the_signal_is_already_aborted() {
        let (signal, aborter) = Signal::new();
        aborter.abort();
        let mut child = tokio::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("spawn sleep");
        let exit = wait_with_abort(&mut child, &signal).await.expect("wait");
        assert!(exit.is_aborted());
        let status = child.wait().await.expect("reap");
        assert!(!status.success());
    }

    #[tokio::test]
    async fn terminates_a_child_when_the_signal_aborts_mid_wait() {
        let (signal, aborter) = Signal::new();
        let mut child = tokio::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("spawn sleep");
        tokio::spawn(async move {
            // See the note above: pacing a test, not a workflow body.
            #[allow(clippy::disallowed_methods)]
            tokio::time::sleep(Duration::from_millis(100)).await;
            aborter.abort();
        });
        let exit = wait_with_abort(&mut child, &signal).await.expect("wait");
        assert!(exit.is_aborted());
        let _ = child.wait().await;
    }

    /// eve: "terminates on abort and escalates a child that does not close"
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn escalates_to_sigkill_when_the_child_ignores_sigterm() {
        let mut child = tokio::process::Command::new("sh")
            .arg("-c")
            .arg("trap '' TERM; sleep 30")
            .spawn()
            .expect("spawn sh");
        let handle = tokio::spawn(async move {
            terminate(&mut child).await.expect("terminate");
            child.wait().await.expect("reap")
        });
        tokio::time::advance(ABORT_KILL_GRACE + POLL_INTERVAL).await;
        let status = handle.await.expect("join");
        assert!(!status.success());
    }
}
