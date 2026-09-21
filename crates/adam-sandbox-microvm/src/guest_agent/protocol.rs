//! Wire protocol between the backend and the guest agent, over one dedicated connection per call
//! (mirroring [`crate::vm::client`]'s one-request-per-connection Firecracker API transport, and
//! `adam-sandbox-docker`'s `docker exec` attach stream for the `Run` byte-stream shape).
//!
//! Every call opens a fresh connection (real vsock in production; an in-process
//! `tokio::io::duplex` pair in tests, see [`crate::guest_agent::client::GuestConnector`]) and:
//!
//! 1. the client writes one newline-delimited JSON [`GuestRequest`] line;
//! 2. for [`GuestRequest::Run`] only, the client then writes **raw, unframed** stdin bytes and
//!    shuts its write half down when stdin closes (exactly how `docker exec`'s hijacked stream
//!    takes stdin — there is only one input stream, so it needs no framing);
//! 3. the server replies with one or more newline-delimited JSON [`GuestFrame`] lines: exactly one
//!    for `read_file`/`write_file`/`remove_path`/`ping`, or a `Stdout`/`Stderr` sequence followed
//!    by exactly one `Exit` for `run`.
//!
//! File payloads are base64 inside the JSON so the newline-delimited framing never has to worry
//! about binary data containing a raw `\n`.

use std::collections::BTreeMap;

use adam_definitions::BoxError;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum GuestRequest {
    /// Starts a process; `cmd`/`args` mirror `SandboxSpawnOptions`. Stdin (if any) follows as raw
    /// bytes on the same connection, per this module's doc comment.
    Run {
        cmd: String,
        args: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        env: BTreeMap<String, String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout_ms: Option<u64>,
    },
    ReadFile {
        path: String,
    },
    WriteFile {
        path: String,
        /// Base64-encoded file contents.
        data: String,
    },
    RemovePath {
        path: String,
        #[serde(default)]
        recursive: bool,
        #[serde(default)]
        force: bool,
    },
    Ping,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum GuestFrame {
    /// Base64-encoded stdout chunk (`Run` only, zero or more).
    Stdout {
        data: String,
    },
    /// Base64-encoded stderr chunk (`Run` only, zero or more).
    Stderr {
        data: String,
    },
    /// Terminal frame for `Run`: the process's exit code.
    Exit {
        code: i32,
    },
    /// `Some(base64)` file contents, or `None` when the path did not exist (`ReadFile`).
    FileData {
        data: Option<String>,
    },
    /// Success with no payload (`WriteFile`, `RemovePath`).
    Ok,
    /// A request failed before/without producing an `Exit` frame (spawn failure, I/O error, an
    /// unresolvable or escaping path).
    Error {
        message: String,
    },
    Pong,
}

/// Writes one JSON value as a single newline-delimited frame.
pub async fn write_frame<W, T>(writer: &mut W, value: &T) -> Result<(), BoxError>
where
    W: tokio::io::AsyncWrite + Unpin,
    T: Serialize,
{
    let mut encoded = serde_json::to_vec(value)?;
    encoded.push(b'\n');
    writer.write_all(&encoded).await?;
    writer.flush().await?;
    Ok(())
}

/// Reads one newline-delimited JSON frame. Returns `Ok(None)` on a clean EOF before any bytes of
/// a new frame arrive (the connection closed between calls, not mid-frame).
pub async fn read_frame<R, T>(reader: &mut BufReader<R>) -> Result<Option<T>, BoxError>
where
    R: tokio::io::AsyncRead + Unpin,
    T: for<'de> Deserialize<'de>,
{
    let mut line = String::new();
    let bytes_read = reader.read_line(&mut line).await?;
    if bytes_read == 0 {
        return Ok(None);
    }
    let trimmed = line.trim_end_matches(['\n', '\r']);
    Ok(Some(serde_json::from_str(trimmed)?))
}

#[cfg(test)]
mod tests {
    use tokio::io::BufReader;

    use super::*;

    #[tokio::test]
    async fn round_trips_a_request_over_a_duplex_pair() {
        let (mut a, b) = tokio::io::duplex(4096);
        let mut b = BufReader::new(b);
        write_frame(
            &mut a,
            &GuestRequest::ReadFile {
                path: "/workspace/foo.txt".into(),
            },
        )
        .await
        .unwrap();
        let decoded: GuestRequest = read_frame(&mut b).await.unwrap().unwrap();
        assert_eq!(
            decoded,
            GuestRequest::ReadFile {
                path: "/workspace/foo.txt".into()
            }
        );
    }

    #[tokio::test]
    async fn reads_multiple_frames_in_order() {
        let (mut a, b) = tokio::io::duplex(4096);
        let mut b = BufReader::new(b);
        write_frame(
            &mut a,
            &GuestFrame::Stdout {
                data: "aGk=".into(),
            },
        )
        .await
        .unwrap();
        write_frame(&mut a, &GuestFrame::Exit { code: 0 })
            .await
            .unwrap();
        drop(a);
        let first: GuestFrame = read_frame(&mut b).await.unwrap().unwrap();
        let second: GuestFrame = read_frame(&mut b).await.unwrap().unwrap();
        assert_eq!(
            first,
            GuestFrame::Stdout {
                data: "aGk=".into()
            }
        );
        assert_eq!(second, GuestFrame::Exit { code: 0 });
    }

    #[tokio::test]
    async fn eof_before_a_frame_reads_as_none() {
        let (a, b) = tokio::io::duplex(4096);
        drop(a);
        let mut b = BufReader::new(b);
        let frame: Option<GuestFrame> = read_frame(&mut b).await.unwrap();
        assert_eq!(frame, None);
    }
}
