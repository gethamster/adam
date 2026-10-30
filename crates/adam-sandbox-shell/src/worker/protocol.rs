//! Length-delimited messages. Shell output is always data inside a frame, never protocol text.

use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub(crate) const VERSION: u32 = 1;
const MAX_FRAME: usize = 16 * 1024 * 1024;
pub(crate) const CHUNK: usize = 16 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(crate) enum Request {
    Initialize {
        version: u32,
        parent_pid: u32,
        root: PathBuf,
        linux_root: PathBuf,
        env: BTreeMap<String, String>,
    },
    Begin {
        cmd: String,
        args: Vec<String>,
        cwd: Option<String>,
        env: BTreeMap<String, String>,
    },
    Input {
        data: Vec<u8>,
    },
    Execute,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(crate) enum Response {
    Ready { version: u32 },
    Output { stderr: bool, data: Vec<u8> },
    Complete { code: i32 },
    Error { message: String },
}

fn encoded<T: Serialize>(message: &T) -> io::Result<Vec<u8>> {
    let bytes = serde_json::to_vec(message)?;
    if bytes.len() > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "shell IPC frame exceeds limit",
        ));
    }
    Ok(bytes)
}

fn length(bytes: [u8; 4]) -> io::Result<usize> {
    let length = u32::from_be_bytes(bytes) as usize;
    if length > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "shell IPC frame exceeds limit",
        ));
    }
    Ok(length)
}

pub(crate) fn read<T: serde::de::DeserializeOwned>(reader: &mut impl Read) -> io::Result<T> {
    let mut size = [0; 4];
    reader.read_exact(&mut size)?;
    let mut bytes = vec![0; length(size)?];
    reader.read_exact(&mut bytes)?;
    Ok(serde_json::from_slice(&bytes)?)
}

pub(crate) fn write<T: Serialize>(writer: &mut impl Write, value: &T) -> io::Result<()> {
    let bytes = encoded(value)?;
    writer.write_all(&(bytes.len() as u32).to_be_bytes())?;
    writer.write_all(&bytes)?;
    writer.flush()
}

pub(crate) async fn read_async<T: serde::de::DeserializeOwned>(
    reader: &mut (impl AsyncRead + Unpin),
) -> io::Result<T> {
    let mut size = [0; 4];
    reader.read_exact(&mut size).await?;
    let mut bytes = vec![0; length(size)?];
    reader.read_exact(&mut bytes).await?;
    Ok(serde_json::from_slice(&bytes)?)
}

pub(crate) async fn write_async<T: Serialize>(
    writer: &mut (impl AsyncWrite + Unpin),
    value: &T,
) -> io::Result<()> {
    let bytes = encoded(value)?;
    writer
        .write_all(&(bytes.len() as u32).to_be_bytes())
        .await?;
    writer.write_all(&bytes).await?;
    writer.flush().await
}
