//! An observational source closes at its durable terminal tail even without StreamClosed.
use adam_channel::BoxError;
use adam_workflow::{SharedStore, store::StoreNotice};
use bytes::Bytes;
use futures::stream::BoxStream;
use std::{collections::VecDeque, time::Duration};
use tokio::sync::broadcast::{Receiver, error::RecvError};

#[allow(
    clippy::disallowed_methods,
    reason = "wall-clock polling is an external history observer, outside durable workflow bodies"
)]
async fn wait(notices: &mut Option<Receiver<StoreNotice>>, id: &str, name: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
    loop {
        let Some(receiver) = notices.as_mut() else {
            tokio::time::sleep_until(deadline).await;
            return;
        };
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => return,
            notice = receiver.recv() => match notice {
                Ok(StoreNotice::RunEvent {run_id,..}) | Ok(StoreNotice::RunDue {run_id}) if run_id==id => return,
                Ok(StoreNotice::StreamChunk {run_id,name:stream,..}) | Ok(StoreNotice::StreamClosed {run_id,name:stream}) if run_id==id && stream==name => return,
                Err(RecvError::Lagged(_)) => return,
                Err(RecvError::Closed) => *notices=None,
                _=>{},
            },
        }
    }
}

pub(super) fn chunks(
    store: SharedStore,
    id: String,
) -> BoxStream<'static, Result<Bytes, BoxError>> {
    let notices = Some(store.subscribe());
    let name = adam_workflow::stream_name(None);
    let state = (store, id, name, notices, 0_u64, VecDeque::new(), None);
    Box::pin(futures::stream::try_unfold(
        state,
        |(store, id, name, mut notices, mut next, mut buffered, mut terminal_cut)| async move {
            loop {
                if let Some(chunk) = buffered.pop_front() {
                    return Ok(Some((
                        chunk,
                        (store, id, name, notices, next, buffered, terminal_cut),
                    )));
                }
                if terminal_cut.is_none() && store.get_run(&id).await?.status.is_terminal() {
                    let tail = store.stream_info(&id, &name).await?.tail_index;
                    terminal_cut = Some(
                        u64::try_from(tail.checked_add(1).ok_or("Invalid history tail.")?)
                            .map_err(|_| "Invalid history tail.")?,
                    );
                }
                let limit = if let Some(cut) = terminal_cut {
                    if next >= cut {
                        return Ok(None);
                    }
                    (cut - next).min(256)
                } else {
                    256
                };
                let page = store
                    .stream_chunks(&id, &name, next, limit as usize)
                    .await?;
                if page.start_index != next || page.chunks.len() as u64 > limit {
                    return Err("Committed history prefix is unavailable.".into());
                }
                if !page.chunks.is_empty() {
                    next = next
                        .checked_add(page.chunks.len() as u64)
                        .ok_or("History position overflow.")?;
                    buffered.extend(page.chunks);
                    continue;
                }
                if terminal_cut.is_some() {
                    return Err("Committed terminal history prefix is unavailable.".into());
                }
                if page.done {
                    return Ok(None);
                }
                wait(&mut notices, &id, &name).await;
            }
        },
    ))
}
