//! Connecting to a guest port through Firecracker's vsock device.
//!
//! Firecracker's *host* side of vsock is itself a Unix domain socket at the `uds_path` given to
//! `PUT /vsock` (see `vm::types::VsockDevice`): a host process connects to that socket and writes
//! `CONNECT <port>\n`; Firecracker replies `OK <assigned-host-port>\n` and the same connection
//! becomes a raw byte tunnel to whatever is listening on that port inside the guest's `AF_VSOCK`
//! namespace (the [`guest_agent`](crate::guest_agent) there). Only the *guest*-resident process
//! needs a real `AF_VSOCK` socket; the host side this module implements is plain
//! `tokio::net::UnixStream`, so it needs no vsock-specific dependency and is exercised the same
//! way the rest of this crate's host-side transports are.

use std::path::PathBuf;

use adam_definitions::{BoxError, BoxFuture};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

use crate::guest_agent::{GuestConnector, GuestDuplex};

/// Longest handshake reply line accepted before giving up (Firecracker's replies are a few
/// bytes; this only guards against a runaway read on a misbehaving peer).
const MAX_HANDSHAKE_LINE: usize = 256;

/// A [`GuestConnector`] that opens the vsock handshake against a live Firecracker instance's
/// `uds_path`, for guest port `guest_port` (the port `MicrovmConfig::guest_agent_port` configures
/// the guest agent to listen on).
pub struct FirecrackerVsockConnector {
    pub uds_path: PathBuf,
    pub guest_port: u32,
}

impl GuestConnector for FirecrackerVsockConnector {
    fn connect(&self) -> BoxFuture<'_, Result<Box<dyn GuestDuplex>, BoxError>> {
        let uds_path = self.uds_path.clone();
        let guest_port = self.guest_port;
        Box::pin(async move {
            let mut stream = UnixStream::connect(&uds_path)
                .await
                .map_err(|error| -> BoxError {
                    format!(
                        "connecting to the Firecracker vsock socket at {}: {error}",
                        uds_path.display()
                    )
                    .into()
                })?;
            stream
                .write_all(format!("CONNECT {guest_port}\n").as_bytes())
                .await?;
            let reply = read_handshake_line(&mut stream).await?;
            if !reply.starts_with("OK ") {
                return Err(format!(
                    "vsock CONNECT to guest port {guest_port} was refused: \"{reply}\""
                )
                .into());
            }
            Ok(Box::new(stream) as Box<dyn GuestDuplex>)
        })
    }
}

/// Reads exactly one `\n`-terminated line, one byte at a time, so no bytes belonging to the
/// tunnel that starts immediately after the handshake are accidentally consumed into a buffer
/// (ruling out the use of `AsyncBufReadExt::read_line`, whose internal buffer would over-read).
async fn read_handshake_line(stream: &mut UnixStream) -> Result<String, BoxError> {
    let mut line = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        let n = stream.read(&mut byte).await?;
        if n == 0 {
            return Err("connection closed before the vsock handshake reply arrived".into());
        }
        if byte[0] == b'\n' {
            break;
        }
        line.push(byte[0]);
        if line.len() > MAX_HANDSHAKE_LINE {
            return Err("vsock handshake reply exceeded the expected length".into());
        }
    }
    Ok(String::from_utf8_lossy(&line)
        .trim_end_matches('\r')
        .to_string())
}

#[cfg(test)]
mod tests {
    use tokio::net::UnixListener;

    use super::*;

    /// A fake Firecracker vsock UDS: accepts one connection, reads the `CONNECT <port>\n` line
    /// one byte at a time (matching the real connector's own reader, avoiding a `BufReader`
    /// over-read), replies `OK <port>\n`, then echoes the "tunnel" so the test can assert bytes
    /// flow through the very same connection unmodified.
    async fn spawn_fake_vsock_uds(dir: &std::path::Path) -> PathBuf {
        let uds_path = dir.join("vsock.sock");
        let listener = UnixListener::bind(&uds_path).unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut line = Vec::new();
            let mut byte = [0u8; 1];
            loop {
                stream.read_exact(&mut byte).await.unwrap();
                if byte[0] == b'\n' {
                    break;
                }
                line.push(byte[0]);
            }
            let request = String::from_utf8(line).unwrap();
            let port = request.trim().strip_prefix("CONNECT ").unwrap();
            stream
                .write_all(format!("OK {port}\n").as_bytes())
                .await
                .unwrap();
            let mut buf = [0u8; 64];
            loop {
                let n = stream.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                stream.write_all(&buf[..n]).await.unwrap();
            }
        });
        uds_path
    }

    #[tokio::test]
    async fn connect_performs_the_handshake_and_returns_a_usable_tunnel() {
        let dir = tempfile::tempdir().unwrap();
        let uds_path = spawn_fake_vsock_uds(dir.path()).await;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

        let connector = FirecrackerVsockConnector {
            uds_path,
            guest_port: 52,
        };
        let mut tunnel = connector.connect().await.unwrap();
        tunnel.write_all(b"ping").await.unwrap();
        let mut buf = [0u8; 4];
        tunnel.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ping");
    }

    #[tokio::test]
    async fn connect_to_a_missing_socket_errors_instead_of_hanging() {
        let connector = FirecrackerVsockConnector {
            uds_path: PathBuf::from("/no/such/vsock.sock"),
            guest_port: 52,
        };
        assert!(connector.connect().await.is_err());
    }
}
