//! `agent/channels/eve.ts`: four deterministic principals for the background-task fixture's own
//! evals (`session-initiator`, `later-parent-caller`, `remote-http-child`, and a catch-all
//! `eval-driver`), plus an `on_message` hook that drops the caller's principal to anonymous when
//! `x-eve-fixture-anonymous-task-creator: 1` is set (used by the anonymous-task-creator evals).

use std::collections::BTreeMap;

use adam::Export;
use adam::channels::auth::AuthFn;
use adam::channels::eve::channel::eve_channel;
use adam::channels::eve::types::{EveChannelInput, EveMessageContext, EveMessageResult};
use adam_protocol::session::SessionAuthContext;

const SESSION_INITIATOR_AUTHORIZATION: &str = "Bearer e2e-task-session-initiator";
const LATER_PARENT_CALLER_AUTHORIZATION: &str = "Bearer e2e-task-later-parent-caller";
const REMOTE_CHILD_AUTHORIZATION: &str = "Bearer e2e-task-remote-loopback";
const ANONYMOUS_TASK_CREATOR_HEADER: &str = "x-eve-fixture-anonymous-task-creator";

fn principal(principal_id: &str) -> SessionAuthContext {
    SessionAuthContext {
        attributes: BTreeMap::new(),
        authenticator: "e2e-task-fixture".to_string(),
        issuer: Some("e2e".to_string()),
        principal_id: principal_id.to_string(),
        principal_type: "user".to_string(),
        subject: Some(principal_id.to_string()),
    }
}

fn header(request: &adam_channel::http::ChannelRequest, name: &str) -> Option<String> {
    request
        .headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
}

fn authenticate_session_initiator() -> AuthFn {
    AuthFn::new(|request| async move {
        Ok(
            if header(&request, "authorization").as_deref() == Some(SESSION_INITIATOR_AUTHORIZATION)
            {
                Some(principal("session-initiator"))
            } else {
                None
            },
        )
    })
}

fn authenticate_later_parent_caller() -> AuthFn {
    AuthFn::new(|request| async move {
        Ok(
            if header(&request, "authorization").as_deref()
                == Some(LATER_PARENT_CALLER_AUTHORIZATION)
            {
                Some(principal("later-parent-caller"))
            } else {
                None
            },
        )
    })
}

fn authenticate_remote_child() -> AuthFn {
    AuthFn::new(|request| async move {
        Ok(
            if header(&request, "authorization").as_deref() == Some(REMOTE_CHILD_AUTHORIZATION) {
                Some(principal("remote-http-child"))
            } else {
                None
            },
        )
    })
}

fn authenticate_eval_driver() -> AuthFn {
    AuthFn::new(|_request| async move { Ok(Some(principal("eval-driver"))) })
}

pub fn __adam_default() -> Export {
    eve_channel(
        EveChannelInput::new(vec![
            authenticate_session_initiator(),
            authenticate_later_parent_caller(),
            authenticate_remote_child(),
            authenticate_eval_driver(),
        ])
        .on_message(|ctx: EveMessageContext, _message| async move {
            let anonymous = header(&ctx.eve.request, ANONYMOUS_TASK_CREATOR_HEADER).as_deref()
                == Some("1");
            Ok::<_, adam::channels::eve::BoxError>(EveMessageResult {
 history: None,
                auth: if anonymous { None } else { ctx.eve.caller },
                context: None,
                title: None,
            })
        }),
    )
    .into_export()
}
