//! The outbound remote contract, independently of the public Session stream version.

use adam_protocol::JsonValue;
use serde::{Deserialize, Serialize};

pub const REMOTE_AGENT_PROTOCOL_VERSION: u8 = 3;
pub const EARLIER_REMOTE_AGENT_PROTOCOL_VERSION: u8 = 2;

/// The physical contract sent by a create attempt, retained in the private binding log.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RemoteCreateRequestContract {
    #[default]
    NativeUnversioned,
    Protocol2,
    Protocol3,
}

impl RemoteCreateRequestContract {
    pub fn version(self) -> Option<u8> {
        match self {
            Self::NativeUnversioned => None,
            Self::Protocol2 => Some(EARLIER_REMOTE_AGENT_PROTOCOL_VERSION),
            Self::Protocol3 => Some(REMOTE_AGENT_PROTOCOL_VERSION),
        }
    }
}

/// An invocation-local boundary that must be acknowledged before the next physical effect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteStartDispatch {
    NativeRequested,
    Requested {
        version: u8,
    },
    RefusedBeforeAdmission {
        requested_version: u8,
        receiver_version: u8,
    },
}

/// A lower number alone is not proof that the receiver refused admission.
pub(crate) fn refused_before_admission(status: u16, body: &JsonValue) -> bool {
    status == 409
        && body.get("code").and_then(JsonValue::as_str) == Some("REMOTE_AGENT_PROTOCOL_MISMATCH")
        && body.get("ok") == Some(&JsonValue::Bool(false))
        && body.get("sessionId").is_none()
        && body.get("protocolVersion").and_then(JsonValue::as_f64) == Some(2.0)
}

pub(crate) fn callback_url(url: &str, version: u8) -> Result<String, url::ParseError> {
    let mut url = url::Url::parse(url)?;
    let pairs = url
        .query_pairs()
        .filter(|(key, _)| key != "eveRemoteProtocol")
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect::<Vec<_>>();
    url.set_query(None);
    url.query_pairs_mut()
        .extend_pairs(pairs)
        .append_pair("eveRemoteProtocol", &version.to_string());
    Ok(url.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn downgrade_requires_exact_pre_admission_refusal() {
        let refusal =
            json!({"ok":false,"code":"REMOTE_AGENT_PROTOCOL_MISMATCH","protocolVersion":2});
        assert!(refused_before_admission(409, &refusal));
        for patch in [
            json!({"sessionId":null}),
            json!({"sessionId":""}),
            json!({"sessionId":"named"}),
            json!({"ok":true}),
            json!({"protocolVersion":"2"}),
            json!({"protocolVersion":1}),
            json!({"protocolVersion":4}),
            json!({"protocolVersion":2.1}),
            json!({"code":"other"}),
        ] {
            let mut body = refusal.clone();
            body.as_object_mut()
                .unwrap()
                .extend(patch.as_object().unwrap().clone());
            assert!(!refused_before_admission(409, &body), "{body}");
        }
        assert!(!refused_before_admission(200, &refusal));
        assert!(!refused_before_admission(503, &refusal));
    }

    #[test]
    fn marker_replacement_preserves_other_query_coordinates() {
        let marked = callback_url(
            "https://parent.example/eve/v1/callback/token?x=keep&eveRemoteProtocol=3",
            2,
        )
        .unwrap();
        let url = url::Url::parse(&marked).unwrap();
        assert_eq!(url.path(), "/eve/v1/callback/token");
        assert_eq!(
            url.query_pairs().collect::<Vec<_>>(),
            vec![
                ("x".into(), "keep".into()),
                ("eveRemoteProtocol".into(), "2".into())
            ]
        );
    }
}
