//! Bound the producer's output without buffering a shell pipeline or masking its status.
use std::sync::Arc;

use adam_definitions::BoxError;
use adam_definitions::sandbox::SandboxProcess;
use futures::StreamExt;

use crate::truncate_output::MAX_OUTPUT_BYTES;

pub(super) const MAX_DIAGNOSTIC_BYTES: usize = 8192;

pub(super) struct CapturedSearch {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
    pub fenced: bool,
}

struct OwnedSearch {
    process: Arc<dyn SandboxProcess>,
    reaped: bool,
}

impl Drop for OwnedSearch {
    fn drop(&mut self) {
        if self.reaped {
            return;
        }
        let process = self.process.clone();
        // Cancellation, reader failure and dropped tool futures retain ownership until
        // kill + wait complete. No wait future holds the backend's child mutex here.
        tokio::spawn(async move {
            if let Err(error) = process.kill().await {
                tracing::warn!(%error, "could not stop owned grep process");
            }
            if let Err(error) = process.wait().await {
                tracing::warn!(%error, "could not reap owned grep process");
            }
        });
    }
}

pub(super) async fn capture_search(
    process: Box<dyn SandboxProcess>,
    limit: u64,
) -> Result<CapturedSearch, BoxError> {
    let mut owned = OwnedSearch {
        process: Arc::from(process),
        reaped: false,
    };
    // Both pipes must progress, even after the diagnostic retention budget is full.
    let ((stdout, fenced), stderr) = futures::try_join!(
        collect_stdout(&*owned.process, limit),
        collect_stderr(&*owned.process),
    )?;
    // Start wait only after capture/kill: some backends serialize kill and wait
    // with the same mutex, so racing a pending wait against kill deadlocks.
    let exit_code = owned.process.wait().await?;
    owned.reaped = true;
    Ok(CapturedSearch {
        exit_code,
        stdout,
        stderr,
        fenced,
    })
}

async fn collect_stdout(
    process: &dyn SandboxProcess,
    limit: u64,
) -> Result<(String, bool), BoxError> {
    let mut stream = process.stdout();
    let mut retained = Vec::new();
    let mut lines = 0;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        for &byte in &chunk {
            retained.push(byte);
            lines += u64::from(byte == b'\n');
            if lines >= limit || retained.len() >= MAX_OUTPUT_BYTES {
                process.kill().await?;
                return Ok((bounded_utf8(&retained, MAX_OUTPUT_BYTES), true));
            }
        }
    }
    Ok((bounded_utf8(&retained, MAX_OUTPUT_BYTES), false))
}

async fn collect_stderr(process: &dyn SandboxProcess) -> Result<String, BoxError> {
    let mut stream = process.stderr();
    let mut retained = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        let take = chunk.len().min(MAX_DIAGNOSTIC_BYTES - retained.len());
        retained.extend_from_slice(&chunk[..take]);
        // Continue draining, rather than head -c closing stderr and SIGPIPE-killing
        // a search before it can emit its useful matches.
    }
    Ok(bounded_utf8(&retained, MAX_DIAGNOSTIC_BYTES))
}

pub(super) fn bounded_utf8(bytes: &[u8], max: usize) -> String {
    let mut text = String::from_utf8_lossy(&bytes[..bytes.len().min(max)]).into_owned();
    let mut end = max.min(text.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    text
}
