//! Slack native-plan-stream activity renderer (`public/channels/slack/activity-plan.ts`).
//!
//! eve iterates `Object.values(snapshot.work)` / builds `new Set(...)` over that insertion-ordered
//! walk; adam's [`ActivitySnapshotV1`] stores work/actions/blockers in `BTreeMap`s keyed by id, so
//! [`project`]'s `parents`/`entities` (and the per-root-turn iteration order in
//! [`SlackPlanRenderer::render`]) walk in id order rather than eve's temporal order. None of the
//! ported `activity-plan.test.ts` assertions depend on that order (they assert membership via
//! `.toContain`, not positional equality), so this is a cosmetic difference only.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use adam_channel::activity_renderer::{
    ActivityDisposeInput, ActivityRenderInput, ChannelActivityRenderer,
};
use adam_protocol::JsonValue;
use adam_protocol::activity::{
    ActivityActionPhase, ActivityBlockerPhase, ActivitySnapshotV1, ActivityWorkKind,
    ActivityWorkPhase, ActivityWorkStateV1,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::api::{
    CallSlackApiInput, SlackBotToken, SlackBotTokenContext, SlackTransport, call_slack_api,
};
use crate::chat_adapter_slack::api::SlackApiResponse;
use crate::{BoxError, BoxFuture};

/// `SLACK_ACTIVITY_PLAN_RENDERER_ID`.
pub const SLACK_ACTIVITY_PLAN_RENDERER_ID: &str = "slack.experimental.plan.v1";

/// Unified phase vocabulary eve's `Phase` type union spans across work/action/blocker states.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PlanPhase {
    Running,
    Completed,
    Failed,
    Rejected,
    Cancelled,
    Blocked,
}

impl From<ActivityWorkPhase> for PlanPhase {
    fn from(phase: ActivityWorkPhase) -> Self {
        match phase {
            ActivityWorkPhase::Running => PlanPhase::Running,
            ActivityWorkPhase::Completed => PlanPhase::Completed,
            ActivityWorkPhase::Failed => PlanPhase::Failed,
            ActivityWorkPhase::Cancelled => PlanPhase::Cancelled,
        }
    }
}
impl From<ActivityActionPhase> for PlanPhase {
    fn from(phase: ActivityActionPhase) -> Self {
        match phase {
            ActivityActionPhase::Running => PlanPhase::Running,
            ActivityActionPhase::Completed => PlanPhase::Completed,
            ActivityActionPhase::Failed => PlanPhase::Failed,
            ActivityActionPhase::Rejected => PlanPhase::Rejected,
            ActivityActionPhase::Cancelled => PlanPhase::Cancelled,
        }
    }
}
impl From<ActivityBlockerPhase> for PlanPhase {
    fn from(phase: ActivityBlockerPhase) -> Self {
        match phase {
            ActivityBlockerPhase::Blocked => PlanPhase::Blocked,
            ActivityBlockerPhase::Completed => PlanPhase::Completed,
            ActivityBlockerPhase::Cancelled => PlanPhase::Cancelled,
            ActivityBlockerPhase::Failed => PlanPhase::Failed,
        }
    }
}

/// `Phase` raw string, as JS's template-literal comparisons and JSON payload strings see it.
fn plan_phase_str(phase: PlanPhase) -> &'static str {
    match phase {
        PlanPhase::Running => "running",
        PlanPhase::Completed => "completed",
        PlanPhase::Failed => "failed",
        PlanPhase::Rejected => "rejected",
        PlanPhase::Cancelled => "cancelled",
        PlanPhase::Blocked => "blocked",
    }
}

/// `status(phase)`.
fn plan_status(phase: PlanPhase) -> &'static str {
    match phase {
        PlanPhase::Running | PlanPhase::Blocked => "in_progress",
        PlanPhase::Completed => "complete",
        PlanPhase::Failed | PlanPhase::Rejected | PlanPhase::Cancelled => "error",
    }
}

/// `icon(phase)`.
fn plan_icon(phase: PlanPhase) -> &'static str {
    match phase {
        PlanPhase::Running | PlanPhase::Blocked => "•",
        PlanPhase::Completed => "✓",
        PlanPhase::Cancelled => "–",
        PlanPhase::Failed | PlanPhase::Rejected => "✗",
    }
}

/// `safeId`.
fn safe_id(id: &str) -> String {
    let sanitized: String = id
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
                ch
            } else {
                '_'
            }
        })
        .collect();
    let start = sanitized.len().saturating_sub(200);
    sanitized[start..].to_string()
}

/// One descendant entity in a [`View`] (`Entity`).
struct Entity {
    id: String,
    name: String,
    phase: PlanPhase,
    parent: String,
}

/// `entityVersion`.
fn entity_version(entity: &Entity) -> String {
    format!("{}:{}", plan_phase_str(entity.phase), entity.name)
}

/// A root turn's plan projection (`View`).
struct View {
    parents: Vec<ActivityWorkStateV1>,
    entities: Vec<Entity>,
    settled: bool,
}

/// `owner`.
fn plan_owner<'a>(
    work: &'a [ActivityWorkStateV1],
    parents: &'a [ActivityWorkStateV1],
    work_id: &str,
) -> Option<&'a ActivityWorkStateV1> {
    let mut item = work
        .iter()
        .find(|candidate| candidate.identity.id == work_id);
    while let Some(current) = item {
        let in_parents = parents
            .iter()
            .any(|parent| parent.identity.id == current.identity.id);
        let Some(parent_id) = &current.identity.parent_id else {
            break;
        };
        if in_parents {
            break;
        }
        item = work
            .iter()
            .find(|candidate| &candidate.identity.id == parent_id);
    }
    let current = item?;
    parents
        .iter()
        .find(|parent| parent.identity.id == current.identity.id)
}

/// `project`.
fn project(snapshot: &ActivitySnapshotV1, root_turn_id: &str) -> View {
    let work: Vec<ActivityWorkStateV1> = snapshot
        .work
        .values()
        .filter(|item| item.identity.root_turn_id == root_turn_id)
        .cloned()
        .collect();
    let roots: Vec<ActivityWorkStateV1> = work
        .iter()
        .filter(|item| item.identity.kind == ActivityWorkKind::RootTurn)
        .cloned()
        .collect();
    let root_ids: std::collections::HashSet<String> =
        roots.iter().map(|item| item.identity.id.clone()).collect();
    let mut parents: Vec<ActivityWorkStateV1> = work
        .iter()
        .filter(|item| {
            item.identity
                .parent_id
                .as_deref()
                .is_some_and(|parent_id| root_ids.contains(parent_id))
        })
        .cloned()
        .collect();
    if parents.is_empty() {
        parents = roots;
    }

    let mut entities: Vec<Entity> = Vec::new();
    for child in &work {
        let is_parent = parents
            .iter()
            .any(|parent| parent.identity.id == child.identity.id);
        if is_parent || root_ids.contains(child.identity.id.as_str()) {
            continue;
        }
        if let Some(owner) = plan_owner(&work, &parents, &child.identity.id) {
            entities.push(Entity {
                id: child.identity.id.clone(),
                name: child
                    .identity
                    .name
                    .clone()
                    .unwrap_or_else(|| "Agent work".to_string()),
                phase: child.phase.into(),
                parent: owner.identity.id.clone(),
            });
        }
    }
    for action in snapshot
        .actions
        .values()
        .filter(|action| action.identity.root_turn_id == root_turn_id)
    {
        if let Some(owner) = plan_owner(&work, &parents, &action.identity.parent_work_id) {
            entities.push(Entity {
                id: action.identity.id.clone(),
                name: action
                    .label
                    .clone()
                    .unwrap_or_else(|| action.identity.name.clone()),
                phase: action.phase.into(),
                parent: owner.identity.id.clone(),
            });
        }
    }
    for blocker in snapshot
        .blockers
        .values()
        .filter(|blocker| blocker.identity.root_turn_id == root_turn_id)
    {
        if let Some(owner) = plan_owner(&work, &parents, &blocker.identity.parent_work_id) {
            entities.push(Entity {
                id: blocker.identity.id.clone(),
                name: blocker
                    .identity
                    .label
                    .clone()
                    .unwrap_or_else(|| "Waiting".to_string()),
                phase: blocker.phase.into(),
                parent: owner.identity.id.clone(),
            });
        }
    }

    let work_unsettled = work
        .iter()
        .any(|item| item.phase == ActivityWorkPhase::Running);
    let actions_unsettled = snapshot.actions.values().any(|action| {
        action.identity.root_turn_id == root_turn_id && action.phase == ActivityActionPhase::Running
    });
    let blockers_unsettled = snapshot.blockers.values().any(|blocker| {
        blocker.identity.root_turn_id == root_turn_id
            && blocker.phase == ActivityBlockerPhase::Blocked
    });
    let settled = !(work_unsettled || actions_unsettled || blockers_unsettled);

    View {
        parents,
        entities,
        settled,
    }
}

/// `taskChunk`.
fn task_chunk(work: &ActivityWorkStateV1) -> JsonValue {
    let title = if work.identity.kind == ActivityWorkKind::RootTurn {
        "Agent turn".to_string()
    } else {
        work.identity
            .label
            .clone()
            .or_else(|| work.identity.name.clone())
            .unwrap_or_else(|| "Agent work".to_string())
    };
    json!({
        "type": "task_update",
        "id": safe_id(&work.identity.id),
        "title": title,
        "status": plan_status(work.phase.into()),
    })
}

/// `detailUpdates`.
fn detail_updates(view: &View, seen: &BTreeMap<String, String>) -> Vec<JsonValue> {
    let mut updates: Vec<JsonValue> = view
        .parents
        .iter()
        .filter(|parent| {
            seen.get(&parent.identity.id).map(String::as_str)
                != Some(plan_phase_str(parent.phase.into()))
        })
        .map(task_chunk)
        .collect();
    for entity in &view.entities {
        if seen.get(&entity.id).map(String::as_str) == Some(entity_version(entity).as_str()) {
            continue;
        }
        let parent_work = view
            .parents
            .iter()
            .find(|parent| parent.identity.id == entity.parent);
        let title = parent_work.map(|parent| {
            parent
                .identity
                .name
                .clone()
                .unwrap_or_else(|| "Agent work".to_string())
        });
        let status = plan_status(
            parent_work
                .map(|parent| parent.phase.into())
                .unwrap_or(PlanPhase::Running),
        );
        updates.push(json!({
            "type": "task_update",
            "id": safe_id(&entity.parent),
            "title": title.unwrap_or_else(|| "Agent work".to_string()),
            "status": status,
            "details": format!("{} {}\n", plan_icon(entity.phase), entity.name),
        }));
    }
    updates
}

/// State stored by [`SlackPlanRenderer`] (`PlanState`).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct PlanStreamState {
    ts: String,
    seen: BTreeMap<String, String>,
    stopped: bool,
}

/// `isState`.
fn parse_plan_state(value: &JsonValue) -> BTreeMap<String, PlanStreamState> {
    value
        .as_object()
        .and_then(|object| object.get("streams"))
        .filter(|streams| streams.is_object())
        .and_then(|streams| serde_json::from_value(streams.clone()).ok())
        .unwrap_or_default()
}

/// `api`.
async fn plan_api_call(
    operation: &str,
    body: JsonValue,
    bot_token: Option<SlackBotToken>,
    installation: Option<String>,
    transport: SlackTransport,
) -> Result<SlackApiResponse, BoxError> {
    call_slack_api(CallSlackApiInput {
        bot_token,
        context: SlackBotTokenContext::new(installation),
        operation: operation.to_string(),
        body,
        transport,
    })
    .await
}

/// `checked`.
async fn plan_checked(
    operation: &str,
    body: JsonValue,
    bot_token: Option<SlackBotToken>,
    installation: Option<String>,
    transport: SlackTransport,
) -> Result<(), BoxError> {
    let response = plan_api_call(operation, body, bot_token, installation, transport).await?;
    if !response.is_ok() {
        return Err(format!("Slack {operation} failed: {}", response.error_or_unknown()).into());
    }
    Ok(())
}

/// `createSlackPlanRenderer`.
pub fn create_slack_plan_renderer(
    bot_token: Option<SlackBotToken>,
    transport: SlackTransport,
) -> Arc<dyn ChannelActivityRenderer> {
    Arc::new(SlackPlanRenderer {
        bot_token,
        transport,
    })
}

struct SlackPlanRenderer {
    bot_token: Option<SlackBotToken>,
    transport: SlackTransport,
}

impl ChannelActivityRenderer for SlackPlanRenderer {
    fn id(&self) -> &str {
        SLACK_ACTIVITY_PLAN_RENDERER_ID
    }

    fn dispose(&self, _input: ActivityDisposeInput) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }

    fn render(&self, input: ActivityRenderInput) -> BoxFuture<'_, Result<JsonValue, BoxError>> {
        let bot_token = self.bot_token.clone();
        let transport = self.transport.clone();
        Box::pin(async move { render_slack_plan(bot_token, transport, input).await })
    }
}

async fn render_slack_plan(
    bot_token: Option<SlackBotToken>,
    transport: SlackTransport,
    input: ActivityRenderInput,
) -> Result<JsonValue, BoxError> {
    let channel = input
        .destination
        .get("channelId")
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    let thread = input
        .destination
        .get("threadTs")
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    let team = input
        .destination
        .get("teamId")
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    let user = input
        .destination
        .get("triggeringUserId")
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    let installation = input
        .destination
        .get("installationTeamId")
        .and_then(JsonValue::as_str)
        .map(str::to_string);

    let (Some(channel), Some(thread), Some(team), Some(user)) = (channel, thread, team, user)
    else {
        return Ok(input.state);
    };
    if thread.is_empty() {
        return Ok(input.state);
    }

    let previous = parse_plan_state(&input.state);
    let mut streams: BTreeMap<String, PlanStreamState> = previous.clone();

    let root_turn_ids: BTreeSet<String> = input
        .snapshot
        .work
        .values()
        .map(|work| work.identity.root_turn_id.clone())
        .collect();

    for root_turn_id in root_turn_ids {
        let view = project(&input.snapshot, &root_turn_id);
        let mut current = previous.get(&root_turn_id).cloned();
        if current.is_none() {
            let mut chunks: Vec<JsonValue> =
                vec![json!({ "type": "plan_update", "title": "Agent activity" })];
            chunks.extend(view.parents.iter().map(task_chunk));
            let body = json!({
                "channel": channel,
                "thread_ts": thread,
                "recipient_team_id": team,
                "recipient_user_id": user,
                "task_display_mode": "plan",
                "chunks": chunks,
            });
            let response = plan_api_call(
                "chat.startStream",
                body,
                bot_token.clone(),
                installation.clone(),
                transport.clone(),
            )
            .await?;
            let Some(ts) = response.is_ok().then(|| response.ts()).flatten() else {
                return Err(format!(
                    "Slack activity plan failed: {}",
                    response.error().unwrap_or("missing ts")
                )
                .into());
            };
            let seen: BTreeMap<String, String> = view
                .parents
                .iter()
                .map(|parent| {
                    (
                        parent.identity.id.clone(),
                        plan_phase_str(parent.phase.into()).to_string(),
                    )
                })
                .collect();
            current = Some(PlanStreamState {
                ts: ts.to_string(),
                seen,
                stopped: false,
            });
        }
        let current = current.expect("current is populated above");

        if current.stopped {
            streams.insert(root_turn_id.clone(), current);
            continue;
        }

        let updates = detail_updates(&view, &current.seen);
        if !updates.is_empty() {
            plan_checked(
                "chat.appendStream",
                json!({ "channel": channel, "ts": current.ts, "chunks": updates }),
                bot_token.clone(),
                installation.clone(),
                transport.clone(),
            )
            .await?;
        }

        let mut seen: BTreeMap<String, String> = view
            .parents
            .iter()
            .map(|parent| {
                (
                    parent.identity.id.clone(),
                    plan_phase_str(parent.phase.into()).to_string(),
                )
            })
            .collect();
        for entity in &view.entities {
            seen.insert(entity.id.clone(), entity_version(entity));
        }

        if view.settled {
            plan_checked(
                "chat.stopStream",
                json!({ "channel": channel, "ts": current.ts }),
                bot_token.clone(),
                installation.clone(),
                transport.clone(),
            )
            .await?;

            let tasks: Vec<JsonValue> = view
                .parents
                .iter()
                .map(|parent| {
                    let mut task_card = adam_protocol::JsonObject::new();
                    task_card.insert("type".to_string(), json!("task_card"));
                    task_card.insert("task_id".to_string(), json!(safe_id(&parent.identity.id)));
                    if let Some(name) = &parent.identity.name {
                        task_card.insert("title".to_string(), json!(name));
                    }
                    task_card.insert(
                        "status".to_string(),
                        json!(plan_status(parent.phase.into())),
                    );
                    JsonValue::Object(task_card)
                })
                .collect();
            let blocks = json!([{ "type": "plan", "title": "Agent activity", "tasks": tasks }]);
            let text = view
                .parents
                .iter()
                .map(|parent| parent.identity.name.clone().unwrap_or_default())
                .collect::<Vec<_>>()
                .join(", ");
            plan_checked(
                "chat.update",
                json!({ "channel": channel, "ts": current.ts, "text": text, "blocks": blocks }),
                bot_token.clone(),
                installation.clone(),
                transport.clone(),
            )
            .await?;
            streams.insert(
                root_turn_id,
                PlanStreamState {
                    ts: current.ts,
                    seen,
                    stopped: true,
                },
            );
        } else {
            streams.insert(
                root_turn_id,
                PlanStreamState {
                    ts: current.ts,
                    seen,
                    stopped: false,
                },
            );
        }
    }

    Ok(json!({ "streams": streams }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::activity::test_support::TestEvent;
    use adam_protocol::JsonObject;
    use adam_protocol::activity::{ActivityWorkKind, ActivityWorkPhase};
    use pretty_assertions::assert_eq;
    use serde_json::json;
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, Request, ResponseTemplate};

    fn transport(server: &MockServer) -> SlackTransport {
        SlackTransport::default().with_base_url(format!("{}/api", server.uri()))
    }

    fn operation_of(request: &Request) -> String {
        request
            .url
            .path()
            .rsplit('/')
            .next()
            .unwrap_or_default()
            .to_string()
    }

    fn form_value(body: &[u8], key: &str) -> Option<String> {
        url::form_urlencoded::parse(body)
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.into_owned())
    }

    #[test]
    fn streams_descendant_lifecycle_once_then_replaces_the_final_plan_with_top_level_work() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "ts": "1700.1" })),
                )
                .mount(&server)
                .await;

            let renderer = crate::activity::build_slack_activity_renderers(
                Some(SlackBotToken::from("xoxb-test")),
                transport(&server),
                &[crate::activity::experimental_slack_activity_plan()],
            )
            .unwrap()
            .into_iter()
            .next()
            .unwrap();

            let destination = || {
                let mut destination = JsonObject::new();
                destination.insert("channelId".to_string(), json!("C1"));
                destination.insert("threadTs".to_string(), json!("T1"));
                destination.insert("teamId".to_string(), json!("TEAM"));
                destination.insert("triggeringUserId".to_string(), json!("USER"));
                destination
            };

            let started = crate::activity::test_support::apply(
                ActivitySnapshotV1::default(),
                &[
                    TestEvent::WorkStarted {
                        id: "root",
                        kind: ActivityWorkKind::RootTurn,
                        root_turn_id: "turn",
                        root_session_id: "session",
                        parent_id: None,
                        name: None,
                        call_id: None,
                        started_at: "1",
                    },
                    TestEvent::WorkStarted {
                        id: "verifier",
                        kind: ActivityWorkKind::Subagent,
                        root_turn_id: "turn",
                        root_session_id: "session",
                        parent_id: Some("root"),
                        name: Some("verifier"),
                        call_id: None,
                        started_at: "2",
                    },
                    TestEvent::WorkStarted {
                        id: "stage",
                        kind: ActivityWorkKind::Task,
                        root_turn_id: "turn",
                        root_session_id: "session",
                        parent_id: Some("verifier"),
                        name: Some("verify_stage"),
                        call_id: None,
                        started_at: "3",
                    },
                    TestEvent::ActionStarted {
                        id: "verify-action",
                        name: "verify",
                        parent_work_id: "verifier",
                        root_turn_id: "turn",
                        step_index: 0,
                        started_at: "3",
                    },
                    TestEvent::ActionLabelUpdated {
                        action_id: "verify-action",
                        label: "Verify release",
                    },
                ],
            );

            let state = renderer
                .render(ActivityRenderInput {
                    destination: destination(),
                    snapshot: started.clone(),
                    state: JsonValue::Null,
                })
                .await
                .unwrap();

            let updated = crate::activity::test_support::apply(
                started,
                &[TestEvent::ActionLabelUpdated {
                    action_id: "verify-action",
                    label: "Verifying tests",
                }],
            );
            let updated_state = renderer
                .render(ActivityRenderInput {
                    destination: destination(),
                    snapshot: updated.clone(),
                    state,
                })
                .await
                .unwrap();

            let expanded = crate::activity::test_support::apply(
                updated,
                &[
                    TestEvent::WorkStarted {
                        id: "reviewer",
                        kind: ActivityWorkKind::Subagent,
                        root_turn_id: "turn",
                        root_session_id: "session",
                        parent_id: Some("root"),
                        name: Some("reviewer"),
                        call_id: None,
                        started_at: "3",
                    },
                    TestEvent::WorkStarted {
                        id: "review-stage",
                        kind: ActivityWorkKind::Task,
                        root_turn_id: "turn",
                        root_session_id: "session",
                        parent_id: Some("reviewer"),
                        name: Some("review_stage"),
                        call_id: None,
                        started_at: "3",
                    },
                ],
            );
            let expanded_state = renderer
                .render(ActivityRenderInput {
                    destination: destination(),
                    snapshot: expanded.clone(),
                    state: updated_state,
                })
                .await
                .unwrap();

            let settled = crate::activity::test_support::apply(
                expanded,
                &[
                    TestEvent::WorkSettled {
                        work_id: "stage",
                        outcome: ActivityWorkPhase::Completed,
                        settled_at: "4",
                    },
                    TestEvent::WorkSettled {
                        work_id: "review-stage",
                        outcome: ActivityWorkPhase::Completed,
                        settled_at: "4",
                    },
                    TestEvent::WorkSettled {
                        work_id: "verifier",
                        outcome: ActivityWorkPhase::Completed,
                        settled_at: "5",
                    },
                    TestEvent::WorkSettled {
                        work_id: "reviewer",
                        outcome: ActivityWorkPhase::Completed,
                        settled_at: "5",
                    },
                    TestEvent::WorkSettled {
                        work_id: "root",
                        outcome: ActivityWorkPhase::Completed,
                        settled_at: "6",
                    },
                ],
            );
            renderer
                .render(ActivityRenderInput {
                    destination: destination(),
                    snapshot: settled,
                    state: expanded_state,
                })
                .await
                .unwrap();

            let requests = server.received_requests().await.unwrap();
            let operations: Vec<String> = requests.iter().map(operation_of).collect();
            assert_eq!(
                operations,
                vec![
                    "chat.startStream",
                    "chat.appendStream",
                    "chat.appendStream",
                    "chat.appendStream",
                    "chat.appendStream",
                    "chat.stopStream",
                    "chat.update",
                ]
            );

            let chunks_of = |index: usize| form_value(&requests[index].body, "chunks").unwrap();
            assert!(chunks_of(1).contains("• verify_stage\\n"));
            assert!(chunks_of(1).contains("• Verify release\\n"));
            assert!(chunks_of(2).contains("• Verifying tests\\n"));
            assert!(chunks_of(3).contains("\"id\":\"reviewer\""));
            assert!(chunks_of(3).contains("• review_stage\\n"));
            assert!(chunks_of(4).contains("✓ verify_stage\\n"));
            assert!(chunks_of(4).contains("✓ review_stage\\n"));

            let blocks = form_value(&requests[6].body, "blocks").unwrap();
            assert!(!blocks.contains("verify_stage"));
            assert!(blocks.contains("verifier"));
        });
    }
}
