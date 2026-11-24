//! Historical questions, approvals, and sign-ins preserve their recorded subject and child origin.

use super::state::{Family, HistoryState, Status};
use super::translate::Translator;
use super::{fact, field, fields, str_field, string};
use serde_json::{Value, json};

pub(super) fn requested(t: &mut Translator, data: &Value, state: &HistoryState) -> Vec<Value> {
    let Some(requests) = data["requests"].as_array() else {
        return Vec::new();
    };
    let relayed = string(data, "callId");
    let task = string(data, "taskId");
    let turn = string(data, "turnId");
    requests.iter().filter_map(|request|{
        let interaction=string(request,"requestId")?;if state.introduced(Family::Interaction,interaction){return None;}
        let action=&request["action"];let call=relayed.or_else(||string(action,"callId"));
        let subject=call.filter(|id|state.row(Family::Call,id).is_some()).map(|id|json!({"callId":id}))
            .or_else(||task.filter(|id|state.row(Family::Task,id).is_some()).map(|id|json!({"taskId":id})))
            .or_else(||turn.map(|id|json!({"turnId":id})))?;
        let origin=origin(t,interaction,action,relayed,task,state);
        if string(request,"kind")==Some("tool-approval")&&origin.is_none()&&let Some(call)=call{t.interaction_calls.insert(interaction.into(),call.into());}
        Some(fact("interaction.opened",fields(json!({"interactionId":interaction,"request":interaction_request(request),"subject":subject}),[("origin",origin)])))
    }).collect()
}
fn origin(
    t: &Translator,
    interaction: &str,
    action: &Value,
    relayed: Option<&str>,
    task: Option<&str>,
    state: &HistoryState,
) -> Option<Value> {
    let asked = string(action, "callId")?;
    let serving = relayed.or_else(|| state.row(Family::Task, task?)?.started_by.as_deref())?;
    if asked == serving {
        return None;
    }
    let served_task = task.or_else(|| state.row(Family::Call, serving)?.task_id.as_deref());
    let session = t
        .children
        .get(&format!("call:{serving}"))
        .or_else(|| t.children.get(&format!("task:{}", served_task?)))?;
    Some(
        json!({"call":fields(json!({"callId":asked,"name":string(action,"toolName").or_else(||string(action,"name")).unwrap_or("tool")}),[("input",field(action,"input"))]),"interactionId":interaction,"sessionId":session}),
    )
}
pub(super) fn waiting(data: &Value, state: &HistoryState) -> Vec<Value> {
    let Some(turn) = string(data, "turnId") else {
        return Vec::new();
    };
    if string(data, "on") != Some("input") || !state.status(Family::Turn, turn, Status::Running) {
        return Vec::new();
    }
    let awaiting: Vec<_> = state
        .ids(Family::Interaction, Status::Open)
        .into_iter()
        .map(|id| json!({"interactionId":id}))
        .collect();
    if awaiting.is_empty() {
        return Vec::new();
    }
    let mut facts = vec![fact(
        "turn.paused",
        json!({"awaiting":awaiting,"turnId":turn}),
    )];
    for id in state.ids(Family::Delivery, Status::Consumed) {
        if state
            .row(Family::Delivery, &id)
            .and_then(|r| r.turn_id.as_deref())
            == Some(turn)
        {
            facts.push(fact(
                "delivery.settled",
                json!({"deliveryId":id,"outcome":"awaiting-input","turnId":turn}),
            ));
        }
    }
    facts
}
pub(super) fn resolved(
    t: &mut Translator,
    data: &Value,
    meta: &Value,
    id: &str,
    state: &HistoryState,
) -> Vec<Value> {
    let Some(resolutions) = data["resolutions"].as_array() else {
        return Vec::new();
    };
    let turn = string(data, "turnId").or(t.turn_id.as_deref());
    let delivery = t.unadmitted(meta, &format!("{id}_answers"), state);
    let mut facts = t.admit(&delivery, state);
    let mut answered = false;
    for (index, resolution) in resolutions.iter().enumerate() {
        let Some(interaction) = string(resolution, "requestId") else {
            continue;
        };
        if !state.status(Family::Interaction, interaction, Status::Open) {
            continue;
        }
        let answer = &resolution["response"];
        let value = fields(
            json!({}),
            [
                ("optionId", str_field(answer, "optionId")),
                ("text", str_field(answer, "text")),
            ],
        );
        let outcome = match string(resolution, "outcome") {
            Some("answered" | "approved") => "accepted",
            Some("denied") => "declined",
            Some("invalid") => "invalid",
            _ => "withdrawn",
        };
        let response = format!("response_{delivery}_{index}");
        answered = true;
        facts.extend([fact("response.submitted",json!({"deliveryId":delivery,"interactionId":interaction,"responseId":response,"value":value})),fact("response.admitted",json!({"responseId":response})),fact("response.settled",json!({"responseId":response,"outcome":"applied"})),fact("interaction.settled",fields(json!({"cause":{"responseId":response},"interactionId":interaction,"outcome":outcome}),[("response",value.as_object().is_some_and(|o|!o.is_empty()).then_some(value))]))]);
        if let Some(call) = t.interaction_calls.get(interaction) {
            t.approvals.insert(call.clone(), interaction.into());
        }
    }
    if !answered {
        return Vec::new();
    }
    if let Some(turn) = turn
        && state.status(Family::Turn, turn, Status::Running)
    {
        facts.push(fact(
            "delivery.consumed",
            json!({"deliveryId":delivery,"parts":[],"turnId":turn}),
        ));
    }
    facts
}
pub(super) fn authorization_required(data: &Value, id: &str, state: &HistoryState) -> Vec<Value> {
    let interaction = string(data, "attemptId").unwrap_or(id);
    if state.introduced(Family::Interaction, interaction) {
        return Vec::new();
    }
    let subject = string(data, "taskId")
        .filter(|id| state.row(Family::Task, id).is_some())
        .map(|id| json!({"taskId":id}))
        .or_else(|| string(data, "turnId").map(|id| json!({"turnId":id})));
    let Some(subject) = subject else {
        return Vec::new();
    };
    vec![fact(
        "interaction.opened",
        fields(
            json!({"interactionId":interaction,"request":sign_in(data),"subject":subject}),
            [(
                "audience",
                string(data, "principalId").map(|id| json!({"principalIds":[id]})),
            )],
        ),
    )]
}
pub(super) fn authorization_completed(data: &Value, state: &HistoryState) -> Vec<Value> {
    let Some(id) = string(data, "attemptId") else {
        return Vec::new();
    };
    if !state.status(Family::Interaction, id, Status::Open) {
        return Vec::new();
    }
    let outcome = match string(data, "outcome") {
        Some("authorized") => "accepted",
        Some("declined") => "declined",
        Some("timed-out") => "expired",
        _ => "failed",
    };
    vec![fact(
        "interaction.settled",
        fields(
            json!({"interactionId":id,"outcome":outcome}),
            [("reason", str_field(data, "reason"))],
        ),
    )]
}
fn interaction_request(request: &Value) -> Value {
    let kind = match string(request, "kind") {
        Some("tool-approval") => "approval",
        Some("session-limit") => "budget",
        _ => "question",
    };
    let options = request["options"].as_array().map(|options| {
        json!(
            options
                .iter()
                .filter_map(|option| {
                    let id = string(option, "id")?;
                    let label = string(option, "label")?;
                    Some(fields(
                        json!({"id":id,"label":label}),
                        [
                            ("description", str_field(option, "description")),
                            (
                                "style",
                                string(option, "style")
                                    .filter(|s| matches!(*s, "primary" | "danger" | "default"))
                                    .map(|s| json!(s)),
                            ),
                        ],
                    ))
                })
                .collect::<Vec<_>>()
        )
    });
    fields(
        json!({"kind":kind,"prompt":string(request,"prompt").unwrap_or("")}),
        [
            (
                "allowFreeform",
                request
                    .get("allowFreeform")
                    .filter(|v| v.is_boolean())
                    .cloned(),
            ),
            (
                "display",
                string(request, "display")
                    .filter(|s| matches!(*s, "confirmation" | "select" | "text"))
                    .map(|s| json!(s)),
            ),
            ("options", options),
        ],
    )
}
fn sign_in(data: &Value) -> Value {
    let challenge = &data["authorization"];
    let name = string(data, "name").unwrap_or("sign-in");
    let url = str_field(challenge, "url");
    let principal = string(&data["principal"], "type").map(|kind| {
        fields(
            json!({"type":kind}),
            [
                ("id", str_field(&data["principal"], "id")),
                ("issuer", str_field(&data["principal"], "issuer")),
            ],
        )
    });
    let detail = fields(
        json!({"name":name}),
        [
            ("callbackUrl", str_field(data, "webhookUrl")),
            ("displayName", str_field(challenge, "displayName")),
            ("expiresAt", str_field(challenge, "expiresAt")),
            ("grant", str_field(data, "grant")),
            ("instructions", str_field(challenge, "instructions")),
            ("principal", principal),
            ("url", url.clone()),
            ("userCode", str_field(challenge, "userCode")),
        ],
    );
    fields(
        json!({"kind":"sign-in","prompt":string(data,"description").map(str::to_owned).unwrap_or_else(||format!("Sign in to {name}.")),"signIn":detail}),
        [("link", url.map(|url| json!({"url":url})))],
    )
}
