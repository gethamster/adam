//! Owned upload inputs are separate from durable attachment wire types.
use std::collections::BTreeMap;
use std::pin::Pin;
use std::time::SystemTime;

use crate::ModelResult;
use adam_definitions::BoxFuture;
use adam_definitions::context::CancelToken;
use adam_protocol::{JsonObject, JsonValue};
use bytes::Bytes;
use futures::Stream;

/// A one-shot, owned file source. Dropping an abandoned upload releases its source.
pub enum UploadData {
    Bytes(Bytes),
    Base64(String),
    Text(String),
    Stream(Pin<Box<dyn Stream<Item = ModelResult<Bytes>> + Send + 'static>>),
}
impl UploadData {
    pub fn stream(stream: impl Stream<Item = ModelResult<Bytes>> + Send + 'static) -> Self {
        Self::Stream(Box::pin(stream))
    }
}
impl From<Bytes> for UploadData {
    fn from(value: Bytes) -> Self {
        Self::Bytes(value)
    }
}
impl From<Vec<u8>> for UploadData {
    fn from(value: Vec<u8>) -> Self {
        Self::Bytes(value.into())
    }
}
impl From<String> for UploadData {
    fn from(value: String) -> Self {
        Self::Base64(value)
    }
}
impl std::fmt::Debug for UploadData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Bytes(_) => "UploadData::Bytes(<redacted>)",
            Self::Base64(_) => "UploadData::Base64(<redacted>)",
            Self::Text(_) => "UploadData::Text(<redacted>)",
            Self::Stream(_) => "UploadData::Stream(..)",
        })
    }
}

/// Caller's upload request. No Clone implementation: streams cannot be replayed.
pub struct UploadFileOptions {
    pub data: UploadData,
    pub media_type: Option<String>,
    pub filename: Option<String>,
    pub headers: BTreeMap<String, String>,
    pub provider_options: Option<JsonObject>,
    pub abort: Option<CancelToken>,
}
impl UploadFileOptions {
    pub fn new(data: impl Into<UploadData>) -> Self {
        Self {
            data: data.into(),
            media_type: None,
            filename: None,
            headers: BTreeMap::new(),
            provider_options: None,
            abort: None,
        }
    }
}

/// Provider upload call after core media-type resolution.
pub struct UploadFileCall {
    pub data: UploadData,
    pub media_type: String,
    pub filename: Option<String>,
    pub headers: BTreeMap<String, String>,
    pub provider_options: Option<JsonObject>,
    pub abort: Option<CancelToken>,
}

/// Provider reference and optional upload metadata. Times have millisecond precision.
#[derive(Clone, Debug, Default)]
pub struct UploadFileResult {
    pub provider_reference: BTreeMap<String, String>,
    pub media_type: Option<String>,
    pub filename: Option<String>,
    pub byte_size: Option<f64>,
    pub created_at: Option<SystemTime>,
    pub expires_at: Option<SystemTime>,
    pub provider_metadata: Option<JsonObject>,
    pub warnings: Vec<JsonValue>,
}

/// Required Files upload capability. Optional lifecycle operations are a separate port.
pub trait FilesApi: Send + Sync {
    fn provider(&self) -> &str;
    fn upload_file<'a>(
        &'a self,
        call: UploadFileCall,
    ) -> BoxFuture<'a, ModelResult<UploadFileResult>>;
}
/// Explicit native seam for a provider exposing an optional Files capability.
pub trait FilesProvider: Send + Sync {
    fn files(&self) -> Option<&dyn FilesApi>;
}
pub enum UploadApi<'a> {
    Files(&'a dyn FilesApi),
    Provider(&'a dyn FilesProvider),
}

// A provider may retain its input wrapper after rejecting a call. Keep a separate
// disposal handle so failure or cancellation still releases the original source.
type Source = Pin<Box<dyn Stream<Item = ModelResult<Bytes>> + Send + 'static>>;
struct SharedState {
    source: parking_lot::Mutex<Option<Source>>,
    writer: futures::task::AtomicWaker,
}
type SharedSource = std::sync::Arc<SharedState>;

struct SharedUploadStream(SharedSource);
impl Stream for SharedUploadStream {
    type Item = ModelResult<Bytes>;
    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.0.writer.register(cx.waker());
        let mut source = self.0.source.lock();
        match source.as_mut() {
            Some(source) => source.as_mut().poll_next(cx),
            None => std::task::Poll::Ready(None),
        }
    }
}

pub(crate) struct UploadSourceGuard(Option<SharedSource>);
impl UploadSourceGuard {
    pub(crate) fn wrap(data: UploadData) -> (UploadData, Self) {
        match data {
            UploadData::Stream(source) => {
                let shared = std::sync::Arc::new(SharedState {
                    source: parking_lot::Mutex::new(Some(source)),
                    writer: futures::task::AtomicWaker::new(),
                });
                (
                    UploadData::stream(SharedUploadStream(shared.clone())),
                    Self(Some(shared)),
                )
            }
            other => (other, Self(None)),
        }
    }
    pub(crate) fn disarm(&mut self) {
        self.0 = None;
    }
}
impl Drop for UploadSourceGuard {
    fn drop(&mut self) {
        if let Some(shared) = &self.0 {
            let source = shared.source.lock().take();
            // Drop caller code outside the lock, including its own Drop hook.
            drop(source);
            // A retained HTTP writer may have last returned Pending. Disposal
            // must notify it so its next poll observes the terminal None.
            shared.writer.wake();
        }
    }
}
