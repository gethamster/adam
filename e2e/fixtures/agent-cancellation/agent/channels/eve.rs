//! Port of eve's `agent/channels/eve.ts` for `turn-cancellation.scenario.test.ts`'s "cancels
//! racing local and authenticated remote children then continues the parent": adds one bearer
//! authenticator for the `remote-sleeper` loopback hop on top of the framework's own default auth
//! walk (`adam::channels::default_eve_auth`, `local_dev`/`dev_server_auth`/`placeholder_auth`), so
//! every other eval in this fixture keeps its existing (local-dev) access unchanged.

use std::collections::BTreeMap;

use adam::Export;
use adam::channels::auth::AuthFn;
use adam::channels::eve::channel::eve_channel;
use adam::channels::eve::types::EveChannelInput;
use adam_protocol::session::SessionAuthContext;

const REMOTE_SLEEPER_AUTHORIZATION: &str = "Bearer e2e-cancellation-remote-sleeper";

fn authorization(request: &adam::channel::http::ChannelRequest) -> Option<&str> {
    request
        .headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
}

fn authenticate_remote_sleeper() -> AuthFn {
    AuthFn::new(|request| async move {
        Ok(
            (authorization(&request) == Some(REMOTE_SLEEPER_AUTHORIZATION)).then(|| {
                SessionAuthContext {
                    attributes: BTreeMap::new(),
                    authenticator: "e2e-bearer".to_string(),
                    issuer: None,
                    principal_id: "remote-sleeper-router".to_string(),
                    principal_type: "service".to_string(),
                    subject: None,
                }
            }),
        )
    })
}

pub fn __adam_default() -> Export {
    let mut auth = adam::channels::default_eve_auth();
    let insert_at = auth.len().saturating_sub(1);
    auth.insert(insert_at, authenticate_remote_sleeper());
    eve_channel(EveChannelInput::new(auth)).into_export()
}
