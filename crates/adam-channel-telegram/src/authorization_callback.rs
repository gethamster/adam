//! Dispatch for the "requester confirms authorization" callback posted to group chats (eve
//! `telegram/authorization-callback.ts`).

use adam_channel::adapter_context::SharedAdapterState;
use adam_channel::channel_operations::ChannelResolveSession;
use adam_channel::session::Session;
use adam_protocol::{AuthorizationRequiredData, GetEventStreamOptions, StreamEventBody};
use futures::StreamExt;

use crate::BoxError;
use crate::api::TelegramMessageBody;
use crate::authorization::{
    TELEGRAM_AUTHORIZATION_CALLBACK_PREFIX, render_telegram_authorization_prompt,
};
use crate::channel::{TelegramContext, TelegramHandle, TelegramMessageInput};
use crate::inbound::TelegramCallbackQuery;
use crate::state::read_state;

/// Inputs for [`dispatch_telegram_authorization_callback`].
pub struct DispatchTelegramAuthorizationCallbackInput {
    pub continuation_token: String,
    pub query: TelegramCallbackQuery,
    pub resolve_session: ChannelResolveSession,
    pub state: SharedAdapterState,
    pub telegram: TelegramContext,
}

/// Handles a tap on the shared "Authorize" button posted to a group/supergroup chat: only the
/// original requester may use it, and it privately re-sends the current authorization prompt.
pub async fn dispatch_telegram_authorization_callback(
    input: DispatchTelegramAuthorizationCallbackInput,
) {
    let expected_user_id = input
        .query
        .data
        .as_deref()
        .and_then(|data| data.strip_prefix(TELEGRAM_AUTHORIZATION_CALLBACK_PREFIX));
    if expected_user_id != Some(input.query.from.id.as_str()) {
        if let Err(error) = input
            .telegram
            .telegram
            .answer_callback_query(
                &input.query.id,
                Some(true),
                Some("Only the requester can authorize this connection."),
            )
            .await
        {
            tracing::warn!(error = %error, "Telegram authorization mismatch acknowledgement failed");
        }
        return;
    }

    let current = read_state(&input.state);
    if input.query.message.is_none() || current.chat_id.is_none() {
        return;
    }

    let result: Result<(), BoxError> = handle_authorized_requester(&input).await;
    if let Err(error) = result {
        tracing::error!(error = %error, "Telegram authorization callback delivery failed");
    }
}

async fn handle_authorized_requester(
    input: &DispatchTelegramAuthorizationCallbackInput,
) -> Result<(), BoxError> {
    let Some(session) = (input.resolve_session)(&input.continuation_token).await? else {
        return inactive_authorization(&input.telegram.telegram, &input.query.id).await;
    };
    let Some(authorization) = find_pending_authorization(&session).await? else {
        return inactive_authorization(&input.telegram.telegram, &input.query.id).await;
    };

    let prompt = render_telegram_authorization_prompt(&authorization);
    input
        .telegram
        .telegram
        .post_ephemeral(
            &input.query.from.id,
            TelegramMessageInput::Body(TelegramMessageBody {
                text: prompt.text,
                reply_markup: prompt.reply_markup,
                ..Default::default()
            }),
            Some(&input.query.id),
        )
        .await?;
    input
        .telegram
        .telegram
        .answer_callback_query(
            &input.query.id,
            None,
            Some("Sign-in prompt sent privately."),
        )
        .await?;
    Ok(())
}

async fn inactive_authorization(
    telegram: &TelegramHandle,
    callback_query_id: &str,
) -> Result<(), BoxError> {
    telegram
        .answer_callback_query(
            callback_query_id,
            Some(true),
            Some("This authorization request is no longer active."),
        )
        .await?;
    Ok(())
}

/// Scans the session's durable stream up to its current tail for the most recent
/// `authorization.required` event that is not scoped to an approval candidate.
async fn find_pending_authorization(
    session: &Session,
) -> Result<Option<AuthorizationRequiredData>, BoxError> {
    let tail_index = session.get_stream_tail_index().await?;
    if tail_index < 0 {
        return Ok(None);
    }
    let mut stream = session
        .get_event_stream(GetEventStreamOptions {
            start_index: Some(0),
        })
        .await?;
    let mut authorization = None;
    let mut index: i64 = 0;
    while index <= tail_index {
        let Some(next) = stream.next().await else {
            break;
        };
        let event = next?;
        if let StreamEventBody::AuthorizationRequired(data) = &event.body
            && data.candidate_id.is_none()
        {
            authorization = Some(data.clone());
        }
        index += 1;
    }
    Ok(authorization)
}
