//! A modern delivery facade over the existing agent-store transport and lifecycle core.

use std::sync::Arc;

use adam_protocol::delivery::{DeliveryReceipt, DeliverySessionState};
use adam_protocol::session_lines::{SessionStreamFact, StoredSessionLine};
use adam_protocol::user_content::UserContent;
use serde::{Deserialize, Serialize};

use crate::client::SessionContext;
use crate::delivery::Delivery;
use crate::delivery_session::{
    DeliveryAnswer, DeliveryCancelTarget, DeliveryCommandOptions, DeliveryDispatchError,
    DeliveryRespondOptions, DeliverySendOptions,
};
use crate::delivery_stream::DeliveryObservationError;
use crate::eve_agent_store::{AgentStore, EveAgentStoreStatus, PrepareSend};
use crate::message_reducer_types::EveMessageData;

/// One consumed source slot or a transport coverage marker, retained for cold hydration.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeliverySavedLine {
    pub line: Option<u64>,
    pub stored: Option<StoredSessionLine>,
    pub next_line: u64,
}

#[derive(Clone, Default)]
pub struct DeliveryStoreInit {
    pub session: Option<DeliverySessionState>,
    pub lines: Vec<DeliverySavedLine>,
}

/// Snapshot coverage belongs to this store's completed folds, never another reader's handle.
#[derive(Clone)]
pub struct DeliveryStoreSnapshot {
    pub session: Option<DeliverySessionState>,
    pub lines: Vec<DeliverySavedLine>,
    pub facts: Vec<SessionStreamFact>,
    pub error: Option<String>,
    pub status: EveAgentStoreStatus,
}

pub(crate) enum DeliveryStoreCommand {
    Send(UserContent, DeliverySendOptions),
    Respond(Vec<DeliveryAnswer>, DeliveryRespondOptions),
    Cancel(DeliveryCancelTarget, DeliveryCommandOptions),
    Clear(DeliveryCommandOptions),
    Compact(DeliveryCommandOptions),
    End(Option<String>, DeliveryCommandOptions),
}

impl DeliveryStoreCommand {
    pub(crate) fn with_lifetime(self, signal: crate::cancel::CancelSignal) -> Self {
        fn combine(options: &mut DeliveryCommandOptions, lifetime: crate::cancel::CancelSignal) {
            options.signal = Some(crate::cancel::CancelSignal::any(
                options
                    .signal
                    .take()
                    .into_iter()
                    .chain(std::iter::once(lifetime)),
            ));
        }
        match self {
            Self::Send(message, mut options) => {
                options.options.signal = Some(crate::cancel::CancelSignal::any(
                    options
                        .options
                        .signal
                        .take()
                        .into_iter()
                        .chain(std::iter::once(signal)),
                ));
                Self::Send(message, options)
            }
            Self::Respond(answers, mut options) => {
                combine(&mut options.command, signal);
                Self::Respond(answers, options)
            }
            Self::Cancel(target, mut options) => {
                combine(&mut options, signal);
                Self::Cancel(target, options)
            }
            Self::Clear(mut options) => {
                combine(&mut options, signal);
                Self::Clear(options)
            }
            Self::Compact(mut options) => {
                combine(&mut options, signal);
                Self::Compact(options)
            }
            Self::End(reason, mut options) => {
                combine(&mut options, signal);
                Self::End(reason, options)
            }
        }
    }
}

/// Selects modern commands and a modern source fold without creating a second store runtime.
#[derive(Clone)]
pub struct DeliveryStore {
    core: Arc<AgentStore<EveMessageData>>,
}

impl DeliveryStore {
    pub fn new(
        context: SessionContext,
        init: DeliveryStoreInit,
    ) -> Result<Self, DeliveryObservationError> {
        Ok(Self {
            core: AgentStore::new_delivery(context, init)?,
        })
    }
    pub fn snapshot(&self) -> DeliveryStoreSnapshot {
        self.core.delivery_snapshot()
    }
    pub fn subscribe(&self, callback: impl Fn() + Send + Sync + 'static) -> u64 {
        self.core.subscribe(callback)
    }
    pub fn unsubscribe(&self, id: u64) {
        self.core.unsubscribe(id);
    }
    pub fn set_prepare_send(&self, prepare: Option<PrepareSend>) {
        self.core.delivery_set_prepare(prepare);
    }
    pub fn attach(&self) {
        self.core.delivery_attach();
    }
    pub fn detach(&self) {
        self.core.detach();
    }
    /// Abandons local observation and explicitly starts a new store-owned session on next send.
    pub fn new_session(&self) {
        self.core.reset();
    }
    pub async fn resume(&self) -> Result<(), DeliveryObservationError> {
        self.core.delivery_wait_caught_up().await
    }
    pub fn follow(&self, receipt: DeliveryReceipt) -> Result<Delivery, DeliveryObservationError> {
        self.core.delivery_follow(receipt)
    }
    pub async fn send(
        &self,
        message: UserContent,
        options: DeliverySendOptions,
    ) -> Result<Delivery, DeliveryDispatchError> {
        self.core
            .delivery_dispatch(DeliveryStoreCommand::Send(message, options))
            .await
    }
    pub async fn respond(
        &self,
        answers: Vec<DeliveryAnswer>,
        options: DeliveryRespondOptions,
    ) -> Result<Delivery, DeliveryDispatchError> {
        self.core
            .delivery_dispatch(DeliveryStoreCommand::Respond(answers, options))
            .await
    }
    pub async fn cancel(
        &self,
        target: DeliveryCancelTarget,
        options: DeliveryCommandOptions,
    ) -> Result<Delivery, DeliveryDispatchError> {
        self.core
            .delivery_dispatch(DeliveryStoreCommand::Cancel(target, options))
            .await
    }
    pub async fn clear(
        &self,
        options: DeliveryCommandOptions,
    ) -> Result<Delivery, DeliveryDispatchError> {
        self.core
            .delivery_dispatch(DeliveryStoreCommand::Clear(options))
            .await
    }
    pub async fn compact(
        &self,
        options: DeliveryCommandOptions,
    ) -> Result<Delivery, DeliveryDispatchError> {
        self.core
            .delivery_dispatch(DeliveryStoreCommand::Compact(options))
            .await
    }
    pub async fn end(
        &self,
        reason: Option<String>,
        options: DeliveryCommandOptions,
    ) -> Result<Delivery, DeliveryDispatchError> {
        self.core
            .delivery_dispatch(DeliveryStoreCommand::End(reason, options))
            .await
    }
}
