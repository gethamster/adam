//! Write-ahead usage evidence for new attempts. A partial receipt is evidence of an unknown
//! provider outcome, never permission to replay an effect or assume zero spend.
use super::{MAX_RECORD_BYTES, Record, invalid};
use crate::error::SessionResult;
use adam_harness::usage_handoff::{MAX_CONTRIBUTIONS, UsageCheckpointer};
use adam_workflow::StepCtx;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

const NAMESPACE: &str = "eve.internal.session-attempt-checkpoint.v2";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    version: u32,
    ordinal: u64,
    observation: Record,
}

pub(super) fn checkpointer(
    step: &StepCtx,
    input_sha256: &str,
    manual_compaction: bool,
) -> SessionResult<UsageCheckpointer> {
    let writer = step.writable(Some(&format!(
        "{NAMESPACE}.{}.{}",
        step.step_id, step.attempt
    )))?;
    let step = step.clone();
    let digest = input_sha256.to_owned();
    let serialization = Arc::new(tokio::sync::Mutex::new(()));
    Ok(Arc::new(move |snapshot| {
        let writer = writer.clone();
        let step = step.clone();
        let digest = digest.clone();
        let serialization = serialization.clone();
        Box::pin(async move {
            let write = async move {
                let _guard = serialization.lock().await;
                writer.write_many(Vec::new()).await?;
                let tail = writer.tail_index().await?;
                let ordinal = u64::try_from(tail + 1).map_err(|_| invalid())?;
                // One opening, admission and usage receipt per bounded provider observation.
                if ordinal > (MAX_CONTRIBUTIONS * 2) as u64 {
                    return Err(invalid());
                }
                let observation =
                    Record::from_snapshot(&step, &digest, manual_compaction, snapshot);
                let checkpoint = Checkpoint {
                    version: 2,
                    ordinal,
                    observation,
                };
                let bytes = serde_json::to_vec(&checkpoint)?;
                if bytes.len() > MAX_RECORD_BYTES {
                    return Err(invalid());
                }
                let append = writer.write(bytes.clone()).await;
                if matches!(
                    append,
                    Err(adam_workflow::WorldError::ExecutionOwnershipLost)
                ) {
                    return Err(adam_workflow::WorldError::ExecutionOwnershipLost.into());
                }
                let saved = writer.read_chunks(ordinal, 2).await?;
                if saved.start_index != ordinal
                    || saved.chunks.len() != 1
                    || saved.chunks[0].as_ref() != bytes.as_slice()
                {
                    return Err(invalid());
                }
                writer.write_many(Vec::new()).await?;
                Ok::<_, crate::error::SessionError>(())
            }
            .await;
            write.map_err(|error| adam_harness::HarnessError::from_box(Box::new(error)))
        })
    }))
}
