//! Personal sign-in challenges and authenticated private invoke reveals (vercel/eve#4846).
use crate::api::{TeamsAttachment, TeamsMessageBody};
use crate::hitl::{TEAMS_ADAPTIVE_CARD_CONTENT_TYPE, teams_invoke_response};
use crate::inbound::TeamsInvokeActivity;
use adam_channel::session::Session;
use adam_protocol::{
    AuthorizationRequiredData, GetEventStreamOptions, SessionAuthContext, StreamEventBody,
};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Reveal {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_activity_id: Option<String>,
}

pub(crate) fn read_reveal(activity: &TeamsInvokeActivity) -> Option<Reveal> {
    let value = activity
        .value
        .as_ref()?
        .get("action")?
        .get("data")?
        .get("eve_authorization")?;
    serde_json::from_value(value.clone()).ok()
}

pub(crate) fn render_authorization(
    event: &AuthorizationRequiredData,
    version: &str,
    requester: Option<&str>,
    reply_to: Option<&str>,
    personal: bool,
) -> TeamsMessageBody {
    let display = event
        .authorization
        .as_ref()
        .and_then(|a| a.display_name.clone())
        .unwrap_or_else(|| crate::defaults::format_connection_display_name(&event.name));
    let mut lines = Vec::new();
    let actions = if personal {
        let url = event.authorization.as_ref().and_then(|a| a.url.as_ref());
        lines.push(
            url.map(|url| format!("Authorization required for {display}: {url}"))
                .unwrap_or_else(|| format!("Authorization required for {display}.")),
        );
        if let Some(instructions) = event
            .authorization
            .as_ref()
            .and_then(|a| a.instructions.as_ref())
        {
            lines.push(instructions.clone())
        }
        if let Some(code) = event
            .authorization
            .as_ref()
            .and_then(|a| a.user_code.as_ref())
        {
            lines.push(format!(
                "If {display} asks for a confirmation code, enter {code}."
            ))
        }
        url.map(|url|vec![json!({"title":format!("Sign in with {display}"),"type":"Action.OpenUrl","url":url})]).unwrap_or_default()
    } else {
        lines.push(format!("Authorization required for {display}."));
        lines.push(
            requester
                .map(|name| {
                    format!("{name} must sign in to continue. Only they can open the sign-in.")
                })
                .unwrap_or_else(|| "Only the person who needs to sign in can open it.".into()),
        );
        vec![
            json!({"type":"Action.Execute","title":"Sign in","verb":"eve.authorization.reveal","data":{"eve_authorization":Reveal{name:event.name.clone(),attempt_id:event.attempt_id.clone(),reply_to_activity_id:reply_to.map(str::to_owned)}}}),
        ]
    };
    let mut body = vec![
        json!({"type":"TextBlock","text":format!("Authorization required for {display}"),"weight":"Bolder","wrap":true}),
    ];
    body.extend(
        lines
            .iter()
            .skip(1)
            .map(|line| json!({"type":"TextBlock","text":line,"wrap":true})),
    );
    TeamsMessageBody{text:Some(lines.join(" ")),attachments:Some(vec![TeamsAttachment{content_type:TEAMS_ADAPTIVE_CARD_CONTENT_TYPE.into(),content:json!({"$schema":"http://adaptivecards.io/schemas/adaptive-card.json","type":"AdaptiveCard","version":version,"actions":actions,"body":body}).as_object().cloned(),..Default::default()}]),..Default::default()}
}

pub(crate) async fn answer_reveal(
    session: Option<Session>,
    auth: Option<&SessionAuthContext>,
    reveal: &Reveal,
    version: &str,
    presser: &str,
) -> Value {
    let denied = || {
        teams_invoke_response(
            Some("Only the person who needs to sign in can open this sign-in."),
            None,
        )
    };
    let Some(auth) = auth else { return denied() };
    let Some(session) = session else {
        return teams_invoke_response(Some("This sign-in is no longer active."), None);
    };
    let lookup = async {
        let mut stream = session
            .get_event_stream(GetEventStreamOptions {
                start_index: Some(-500),
            })
            .await?;
        let mut pending = None;
        while let Some(event) = stream.next().await {
            match event?.body {
                StreamEventBody::AuthorizationRequired(event)
                    if event.name == reveal.name && event.attempt_id == reveal.attempt_id =>
                {
                    pending = Some(event)
                }
                StreamEventBody::AuthorizationCompleted(event)
                    if event.name == reveal.name && event.attempt_id == reveal.attempt_id =>
                {
                    pending = None
                }
                _ => {}
            }
        }
        Ok::<_, crate::BoxError>(pending)
    };
    let pending = match tokio::time::timeout(std::time::Duration::from_secs(5), lookup).await {
        Ok(Ok(pending)) => pending,
        _ => None,
    };
    let Some(event) = pending else {
        return teams_invoke_response(Some("This sign-in is no longer active."), None);
    };
    if event.principal_id.as_deref() != Some(auth.principal_id.as_str()) {
        return denied();
    }
    let prompt = render_authorization(&event, version, Some(presser), None, true);
    json!({"statusCode":200,"type":TEAMS_ADAPTIVE_CARD_CONTENT_TYPE,"value":prompt.attachments.and_then(|a|a.into_iter().next()).and_then(|a|a.content)})
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn shared_card_contains_no_challenge_credentials_or_instructions() {
        let event:AuthorizationRequiredData=serde_json::from_value(json!({"description":"connect","name":"notion","sequence":0,"stepIndex":0,"turnId":"turn","attemptId":"attempt","principalId":"owner","authorization":{"url":"https://secret.example/credential","userCode":"secret-code","instructions":"secret-instructions"}})).unwrap();
        let shared = serde_json::to_string(&render_authorization(
            &event,
            "1.5",
            Some("Ada"),
            Some("root"),
            false,
        ))
        .unwrap();
        for secret in ["secret.example", "secret-code", "secret-instructions"] {
            assert!(!shared.contains(secret), "{secret}")
        }
        assert!(shared.contains("Action.Execute"));
        assert!(shared.contains("attempt"));
        let personal = serde_json::to_string(&render_authorization(
            &event,
            "1.5",
            Some("Ada"),
            None,
            true,
        ))
        .unwrap();
        assert!(personal.contains("secret.example"));
        assert!(personal.contains("secret-code"));
    }
}
