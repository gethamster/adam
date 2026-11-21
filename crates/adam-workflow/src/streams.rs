//! Per-run byte streams: absolute chunk indices, tail-relative reads, and live tailing.

use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures::Stream;
use futures::future::BoxFuture;
use tokio::sync::broadcast;

use crate::error::WorldError;
use crate::store::{SharedStore, StoreNotice};

/// The stream name a run's default stream uses (`getWorkflowRunStreamId(runId)`).
pub fn stream_name(namespace: Option<&str>) -> String {
    match namespace {
        Some(namespace) if !namespace.is_empty() => namespace.to_string(),
        _ => "default".to_string(),
    }
}

/// Writer for one named stream of a run.
#[derive(Clone)]
pub struct RunWritable {
    store: SharedStore,
    run_id: String,
    name: String,
    owner: Option<crate::store::ExecutionOwner>,
}

impl std::fmt::Debug for RunWritable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunWritable")
            .field("run_id", &self.run_id)
            .field("name", &self.name)
            .finish()
    }
}

impl RunWritable {
    pub fn new(store: SharedStore, run_id: String, namespace: Option<&str>) -> Self {
        Self {
            store,
            run_id,
            name: stream_name(namespace),
            owner: None,
        }
    }

    /// Captures native execution authority without changing this transport's run or namespace.
    pub fn with_owner(&self, owner: crate::store::ExecutionOwner) -> Result<Self, WorldError> {
        if owner.lease.run_id != self.run_id {
            return Err(WorldError::ExecutionOwnershipLost);
        }
        if let Some(existing) = &self.owner
            && existing != &owner
        {
            return Err(WorldError::ExecutionOwnershipLost);
        }
        Ok(Self {
            owner: Some(owner),
            ..self.clone()
        })
    }

    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Appends one chunk; returns its absolute index.
    pub async fn write(&self, chunk: impl Into<Bytes>) -> Result<u64, WorldError> {
        self.write_many(vec![chunk.into()]).await
    }

    pub async fn write_many(&self, chunks: Vec<Bytes>) -> Result<u64, WorldError> {
        if let Some(owner) = &self.owner {
            return self
                .store
                .stream_write_owned(&self.run_id, &self.name, chunks, owner)
                .await;
        }
        if chunks.is_empty() {
            let info = self.store.stream_info(&self.run_id, &self.name).await?;
            return Ok((info.tail_index + 1) as u64);
        }
        self.store
            .stream_write(&self.run_id, &self.name, chunks)
            .await
    }

    pub fn supports_atomic_publication(&self) -> bool {
        self.store.supports_atomic_publication()
    }

    /// Uses only this writer's captured native step owner; an unowned writer cannot publish.
    pub async fn publish_owned(
        &self,
        request: crate::store::OwnedPublication,
    ) -> Result<crate::store::PublicationReceipt, WorldError> {
        let owner = self
            .owner
            .as_ref()
            .ok_or(WorldError::ExecutionOwnershipLost)?;
        self.store.publish_owned(&self.run_id, request, owner).await
    }

    pub async fn close(&self) -> Result<(), WorldError> {
        if let Some(owner) = &self.owner {
            return self
                .store
                .stream_close_owned(&self.run_id, &self.name, owner)
                .await;
        }
        self.store.stream_close(&self.run_id, &self.name).await
    }

    pub async fn tail_index(&self) -> Result<i64, WorldError> {
        Ok(self
            .store
            .stream_info(&self.run_id, &self.name)
            .await?
            .tail_index)
    }

    /// Reads a bounded page from this writer's already-bound run and namespace.
    pub async fn read_chunks(
        &self,
        start_index: u64,
        limit: usize,
    ) -> Result<crate::model::StreamChunks, WorldError> {
        self.store
            .stream_chunks(&self.run_id, &self.name, start_index, limit)
            .await
    }
}

/// Options for [`RunReadable`].
#[derive(Clone, Debug, Default)]
pub struct RunReadableOptions {
    pub namespace: Option<String>,
    /// Absolute start (0-based). Negative values are relative to the tail (`-3` = last three).
    pub start_index: Option<i64>,
    /// Fallback poll interval when notifications are missed.
    pub poll_interval: Option<Duration>,
}

enum ReadState {
    Resolving(BoxFuture<'static, Result<u64, WorldError>>),
    Fetching(BoxFuture<'static, Result<crate::model::StreamChunks, WorldError>>),
    Waiting(Pin<Box<tokio::time::Sleep>>),
    Done,
}

/// A live reader over one named stream of a run.
pub struct RunReadable {
    store: SharedStore,
    run_id: String,
    name: String,
    next_index: u64,
    buffered: std::collections::VecDeque<Bytes>,
    notices: broadcast::Receiver<StoreNotice>,
    state: ReadState,
    poll_interval: Duration,
}

impl RunReadable {
    pub fn new(store: SharedStore, run_id: String, options: RunReadableOptions) -> Self {
        let name = stream_name(options.namespace.as_deref());
        let notices = store.subscribe();
        let start = options.start_index.unwrap_or(0);
        let state = if start < 0 {
            let store = store.clone();
            let run_id_owned = run_id.clone();
            let name_owned = name.clone();
            ReadState::Resolving(Box::pin(async move {
                let info = store.stream_info(&run_id_owned, &name_owned).await?;
                let count = info.tail_index + 1;
                Ok((count + start).max(0) as u64)
            }))
        } else {
            ReadState::Done
        };
        let mut readable = Self {
            store,
            run_id,
            name,
            next_index: start.max(0) as u64,
            buffered: Default::default(),
            notices,
            state,
            poll_interval: options.poll_interval.unwrap_or(Duration::from_millis(500)),
        };
        if matches!(readable.state, ReadState::Done) {
            readable.state = readable.fetch();
        }
        readable
    }

    /// Index of the last known chunk (`-1` when empty).
    pub async fn get_tail_index(&self) -> Result<i64, WorldError> {
        Ok(self
            .store
            .stream_info(&self.run_id, &self.name)
            .await?
            .tail_index)
    }

    fn fetch(&self) -> ReadState {
        let store = self.store.clone();
        let run_id = self.run_id.clone();
        let name = self.name.clone();
        let index = self.next_index;
        ReadState::Fetching(Box::pin(async move {
            store.stream_chunks(&run_id, &name, index, 256).await
        }))
    }
}

impl Stream for RunReadable {
    type Item = Result<Bytes, WorldError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Some(chunk) = self.buffered.pop_front() {
                return Poll::Ready(Some(Ok(chunk)));
            }
            if matches!(self.state, ReadState::Waiting(_)) {
                // Wake on a relevant notice or the poll interval, whichever comes first.
                let mut woke = false;
                loop {
                    let this = &mut *self;
                    let mut recv = Box::pin(this.notices.recv());
                    match recv.as_mut().poll(cx) {
                        Poll::Ready(Ok(StoreNotice::StreamChunk { run_id, name, .. }))
                        | Poll::Ready(Ok(StoreNotice::StreamClosed { run_id, name })) => {
                            if run_id == this.run_id && name == this.name {
                                woke = true;
                                break;
                            }
                        }
                        Poll::Ready(Ok(_)) => continue,
                        Poll::Ready(Err(broadcast::error::RecvError::Lagged(_))) => {
                            woke = true;
                            break;
                        }
                        Poll::Ready(Err(broadcast::error::RecvError::Closed)) => break,
                        Poll::Pending => break,
                    }
                }
                if woke {
                    self.state = self.fetch();
                    continue;
                }
                let ReadState::Waiting(sleep) = &mut self.state else {
                    unreachable!()
                };
                match sleep.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(()) => {
                        self.state = self.fetch();
                        continue;
                    }
                }
            }
            match &mut self.state {
                ReadState::Done => return Poll::Ready(None),
                ReadState::Waiting(_) => unreachable!("handled above"),
                ReadState::Resolving(future) => match future.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(error)) => {
                        self.state = ReadState::Done;
                        return Poll::Ready(Some(Err(error)));
                    }
                    Poll::Ready(Ok(index)) => {
                        self.next_index = index;
                        self.state = self.fetch();
                    }
                },
                ReadState::Fetching(future) => match future.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(error)) => {
                        self.state = ReadState::Done;
                        return Poll::Ready(Some(Err(error)));
                    }
                    Poll::Ready(Ok(page)) => {
                        if !page.chunks.is_empty() {
                            self.next_index += page.chunks.len() as u64;
                            self.buffered.extend(page.chunks);
                            self.state = self.fetch();
                            continue;
                        }
                        if page.done {
                            self.state = ReadState::Done;
                            return Poll::Ready(None);
                        }
                        // Drain notices that arrived while fetching; a relevant one means fetch again.
                        let mut relevant = false;
                        loop {
                            match self.notices.try_recv() {
                                Ok(StoreNotice::StreamChunk { run_id, name, .. })
                                | Ok(StoreNotice::StreamClosed { run_id, name }) => {
                                    if run_id == self.run_id && name == self.name {
                                        relevant = true;
                                    }
                                }
                                Ok(_) => continue,
                                Err(broadcast::error::TryRecvError::Lagged(_)) => relevant = true,
                                Err(_) => break,
                            }
                        }
                        if relevant {
                            self.state = self.fetch();
                            continue;
                        }
                        let interval = self.poll_interval;
                        self.state = ReadState::Waiting(Box::pin(tokio::time::sleep(interval)));
                    }
                },
            }
        }
    }
}
