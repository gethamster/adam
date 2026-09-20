//! The session provider (`context/providers/session.ts`): derives [`Session`] from seed keys.

use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::{JsonObject, SessionAuth, SessionTurn};

use crate::container::SharedContext;
use crate::emission_state::get_harness_emission_state;
use crate::key::ContextReaderExt;
use crate::keys::{
    AUTH_KEY, INITIATOR_AUTH_KEY, PARENT_SESSION_KEY, SESSION_ID_KEY, SESSION_KEY, Session,
};
use crate::provider::{FrameworkContextProvider, ProviderResult};

/// Harness sessions expose their durable state map to providers.
pub trait SessionStateAccess {
    fn state(&self) -> Option<&JsonObject>;
}

/// Builds the [`Session`] value from durable seed values and the emission state. Runs first:
/// later providers may read it through the unified context view.
#[derive(Clone, Copy, Debug, Default)]
pub struct SessionProvider;

impl<S: SessionStateAccess + Send + Sync + 'static, R: Send + 'static>
    FrameworkContextProvider<S, R> for SessionProvider
{
    fn key_name(&self) -> &str {
        SESSION_KEY.name()
    }

    fn create<'a>(
        &'a self,
        ctx: &'a SharedContext,
        session: &'a S,
    ) -> BoxFuture<'a, Result<Option<ProviderResult<S>>, BoxError>> {
        Box::pin(async move {
            let value = derive_session(ctx, session.state())?;
            ctx.lock().set_virtual_context(&SESSION_KEY, value);
            Ok(Some(ProviderResult::created()))
        })
    }
}

/// The session projection for the current step (`sessionProvider.create`).
pub fn derive_session(
    ctx: &SharedContext,
    state: Option<&JsonObject>,
) -> Result<Session, BoxError> {
    let guard = ctx.lock();
    let current_auth = guard.require(&AUTH_KEY)?.clone();
    let emission = get_harness_emission_state(state);
    let turn_id = if emission.turn_id.is_empty() {
        format!("turn_{}", emission.sequence)
    } else {
        emission.turn_id.clone()
    };
    Ok(Session {
        auth: SessionAuth {
            initiator: guard
                .get(&INITIATOR_AUTH_KEY)
                .cloned()
                .unwrap_or_else(|| current_auth.clone()),
            current: current_auth,
        },
        parent: guard.get(&PARENT_SESSION_KEY).cloned(),
        session_id: guard.require(&SESSION_ID_KEY)?.clone(),
        turn: SessionTurn {
            id: turn_id,
            sequence: emission.sequence,
        },
    })
}
