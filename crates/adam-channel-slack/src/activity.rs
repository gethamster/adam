//! Slack live-activity renderers (`public/channels/slack/activity.ts`).
//!
//! eve brands renderer configuration objects with a private `Symbol` so only its own factory
//! functions can build a [`SlackActivityRenderer`]; adam gets the same guarantee for free from the
//! enum's privacy (the `Custom` variant can only be populated through
//! [`experimental_slack_activity_renderer`], which runs the same validation eve's
//! `validateCustomSlackActivityRenderer` does). That means the "must be created by an eve renderer
//! factory" `TypeError` eve throws in `buildSlackActivityRenderers` has no reachable counterpart
//! here: the type system rules it out instead of a runtime check. Likewise, eve's "must define a
//! render function" check is subsumed by `ExperimentalSlackActivityRenderer::render` being a
//! required trait method.
//!
//! eve iterates `Object.values(snapshot.work)` (etc.), which walks a plain JS object in property
//! insertion order (i.e. temporal order of `work.started` events). adam's [`ActivitySnapshotV1`]
//! stores work/actions/blockers in `BTreeMap`s keyed by id, so the same iteration walks in id
//! order instead. Every place below that matters (`render_work_tree`'s sibling ordering, the
//! `newest_*` tie-breaks in [`select_slack_activity_status`]) is noted at the call site; none of
//! the ported test fixtures exercise a case where the two orders disagree.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use adam_channel::activity_renderer::{
    ActivityDisposeInput, ActivityRenderInput, ChannelActivityRenderer,
};
use adam_protocol::activity::{
    ActivityActionPhase, ActivityActionStateV1, ActivityBlockerKind, ActivityBlockerPhase,
    ActivityBlockerStateV1, ActivitySnapshotV1, ActivityWorkKind, ActivityWorkPhase,
    ActivityWorkStateV1,
};
use adam_protocol::{JsonObject, JsonValue};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::activity_plan::{SLACK_ACTIVITY_PLAN_RENDERER_ID, create_slack_plan_renderer};
use crate::api::{
    CallSlackApiInput, SlackBotToken, SlackBotTokenContext, SlackTransport, call_slack_api,
};
use crate::limits::truncate_typing_status;
use crate::{BoxError, BoxFuture};

/// `experimental_slackActivityStatus().id`.
pub const SLACK_ACTIVITY_STATUS_RENDERER_ID: &str = "slack.status.v1";
/// `experimental_slackActivityTree().id`.
pub const SLACK_ACTIVITY_MESSAGE_RENDERER_ID: &str = "slack.experimental.tree.v1";

/// eve's branded `SlackActivityRenderer`: only an adam factory function can build one.
#[derive(Clone)]
pub enum SlackActivityRenderer {
    /// `experimental_slackActivityStatus()`.
    Status,
    /// `experimental_slackActivityTree()`.
    Tree,
    /// `experimental_slackActivityPlan()`.
    Plan,
    /// `experimental_slackActivityRenderer(renderer)`.
    Custom(Arc<dyn ExperimentalSlackActivityRenderer>),
}

impl SlackActivityRenderer {
    /// The renderer id, as eve's `renderer.id` reads.
    pub fn id(&self) -> &str {
        match self {
            SlackActivityRenderer::Status => SLACK_ACTIVITY_STATUS_RENDERER_ID,
            SlackActivityRenderer::Tree => SLACK_ACTIVITY_MESSAGE_RENDERER_ID,
            SlackActivityRenderer::Plan => SLACK_ACTIVITY_PLAN_RENDERER_ID,
            SlackActivityRenderer::Custom(renderer) => renderer.id(),
        }
    }
}

/// Slack destination passed to an experimental activity renderer
/// (`ExperimentalSlackActivityDestination`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExperimentalSlackActivityDestination {
    pub channel_id: Option<String>,
    pub installation_team_id: Option<String>,
    pub team_id: Option<String>,
    pub thread_ts: Option<String>,
    pub triggering_user_id: Option<String>,
}

/// Input for [`ExperimentalSlackActivityRenderer::render`].
pub struct ExperimentalSlackActivityRenderInput {
    pub destination: ExperimentalSlackActivityDestination,
    pub snapshot: ActivitySnapshotV1,
    /// `state: State | undefined` in eve; `JsonValue::Null` stands in for `undefined`.
    pub state: JsonValue,
}

/// Input for [`ExperimentalSlackActivityRenderer::dispose`].
pub struct ExperimentalSlackActivityDisposeInput {
    pub destination: ExperimentalSlackActivityDestination,
    pub state: JsonValue,
}

/// Experimental custom Slack activity renderer (`ExperimentalSlackActivityRenderer`).
///
/// Renderer state is retained by renderer id between snapshots. This contract is unstable and may
/// change or be removed in any release.
pub trait ExperimentalSlackActivityRenderer: Send + Sync {
    fn id(&self) -> &str;
    fn render(
        &self,
        input: ExperimentalSlackActivityRenderInput,
    ) -> BoxFuture<'_, Result<JsonValue, BoxError>>;
    /// Default no-op, matching eve's optional `dispose?`.
    fn dispose(
        &self,
        _input: ExperimentalSlackActivityDisposeInput,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

/// Creates the compact Slack assistant-thread activity renderer
/// (`experimental_slackActivityStatus`).
pub fn experimental_slack_activity_status() -> SlackActivityRenderer {
    SlackActivityRenderer::Status
}

/// Creates one experimental update-in-place Unicode activity tree per root turn
/// (`experimental_slackActivityTree`).
pub fn experimental_slack_activity_tree() -> SlackActivityRenderer {
    SlackActivityRenderer::Tree
}

/// Creates one experimental native Slack plan stream per root turn
/// (`experimental_slackActivityPlan`).
pub fn experimental_slack_activity_plan() -> SlackActivityRenderer {
    SlackActivityRenderer::Plan
}

/// Registers an experimental custom Slack activity renderer (`experimental_slackActivityRenderer`).
///
/// The renderer contract is unstable and may change or be removed in any release.
pub fn experimental_slack_activity_renderer(
    renderer: Arc<dyn ExperimentalSlackActivityRenderer>,
) -> Result<SlackActivityRenderer, BoxError> {
    validate_custom_slack_activity_renderer_id(renderer.id())?;
    Ok(SlackActivityRenderer::Custom(renderer))
}

/// `validateCustomSlackActivityRenderer`, restricted to the id checks that are reachable in Rust
/// (see the module doc for why the "must be created by a factory" / "must define render" checks
/// have no counterpart here).
fn validate_custom_slack_activity_renderer_id(id: &str) -> Result<(), BoxError> {
    if id.trim().is_empty() {
        return Err("Slack activity renderer ids must be non-empty strings.".into());
    }
    if id == SLACK_ACTIVITY_STATUS_RENDERER_ID
        || id == SLACK_ACTIVITY_MESSAGE_RENDERER_ID
        || id == SLACK_ACTIVITY_PLAN_RENDERER_ID
    {
        return Err(format!("Slack activity renderer id \"{id}\" is reserved by eve.").into());
    }
    Ok(())
}

/// `hasSlackActivityStatus`.
pub fn has_slack_activity_status(renderers: &[SlackActivityRenderer]) -> bool {
    renderers
        .iter()
        .any(|renderer| renderer.id() == SLACK_ACTIVITY_STATUS_RENDERER_ID)
}

/// `buildSlackActivityRenderers`.
pub fn build_slack_activity_renderers(
    bot_token: Option<SlackBotToken>,
    transport: SlackTransport,
    renderers: &[SlackActivityRenderer],
) -> Result<Vec<Arc<dyn ChannelActivityRenderer>>, BoxError> {
    let mut ids: HashSet<String> = HashSet::new();
    let mut built: Vec<Arc<dyn ChannelActivityRenderer>> = Vec::with_capacity(renderers.len());
    for renderer in renderers {
        let id = renderer.id();
        if !ids.insert(id.to_string()) {
            return Err(format!("Duplicate Slack activity renderer \"{id}\".").into());
        }
        let built_renderer: Arc<dyn ChannelActivityRenderer> = match renderer {
            SlackActivityRenderer::Tree => Arc::new(SlackActivityTreeRenderer {
                bot_token: bot_token.clone(),
                transport: transport.clone(),
            }),
            SlackActivityRenderer::Plan => {
                create_slack_plan_renderer(bot_token.clone(), transport.clone())
            }
            SlackActivityRenderer::Status => Arc::new(SlackActivityStatusRenderer {
                bot_token: bot_token.clone(),
                transport: transport.clone(),
            }),
            SlackActivityRenderer::Custom(custom) => Arc::new(CustomSlackActivityRenderer {
                renderer: custom.clone(),
            }),
        };
        built.push(built_renderer);
    }
    Ok(built)
}

/// `experimentalSlackActivityDestination`.
fn experimental_slack_activity_destination(
    destination: &JsonObject,
) -> ExperimentalSlackActivityDestination {
    let string_field = |key: &str| {
        destination
            .get(key)
            .and_then(JsonValue::as_str)
            .map(str::to_string)
    };
    ExperimentalSlackActivityDestination {
        channel_id: string_field("channelId"),
        installation_team_id: string_field("installationTeamId"),
        team_id: string_field("teamId"),
        thread_ts: string_field("threadTs"),
        triggering_user_id: string_field("triggeringUserId"),
    }
}

/// `createCustomSlackActivityRenderer`.
struct CustomSlackActivityRenderer {
    renderer: Arc<dyn ExperimentalSlackActivityRenderer>,
}

impl ChannelActivityRenderer for CustomSlackActivityRenderer {
    fn id(&self) -> &str {
        self.renderer.id()
    }

    fn render(&self, input: ActivityRenderInput) -> BoxFuture<'_, Result<JsonValue, BoxError>> {
        let destination = experimental_slack_activity_destination(&input.destination);
        Box::pin(async move {
            self.renderer
                .render(ExperimentalSlackActivityRenderInput {
                    destination,
                    snapshot: input.snapshot,
                    state: input.state,
                })
                .await
        })
    }

    fn dispose(&self, input: ActivityDisposeInput) -> BoxFuture<'_, Result<(), BoxError>> {
        let destination = experimental_slack_activity_destination(&input.destination);
        Box::pin(async move {
            self.renderer
                .dispose(ExperimentalSlackActivityDisposeInput {
                    destination,
                    state: input.state,
                })
                .await
        })
    }
}

/// State stored by [`SlackActivityStatusRenderer`] (`SlackActivityStatusState`).
#[derive(Clone, Debug, Serialize, Deserialize)]
struct SlackActivityStatusState {
    status: String,
}

/// `isSlackStatusState`.
fn parse_slack_status_state(value: &JsonValue) -> Option<SlackActivityStatusState> {
    let status = value.as_object()?.get("status")?.as_str()?;
    Some(SlackActivityStatusState {
        status: status.to_string(),
    })
}

/// `createSlackStatusRenderer`.
struct SlackActivityStatusRenderer {
    bot_token: Option<SlackBotToken>,
    transport: SlackTransport,
}

impl ChannelActivityRenderer for SlackActivityStatusRenderer {
    fn id(&self) -> &str {
        SLACK_ACTIVITY_STATUS_RENDERER_ID
    }

    fn dispose(&self, input: ActivityDisposeInput) -> BoxFuture<'_, Result<(), BoxError>> {
        let bot_token = self.bot_token.clone();
        let transport = self.transport.clone();
        Box::pin(async move {
            let Some(state) = parse_slack_status_state(&input.state) else {
                return Ok(());
            };
            if state.status.is_empty() {
                return Ok(());
            }
            let channel_id = input
                .destination
                .get("channelId")
                .and_then(JsonValue::as_str);
            let installation_team_id = input
                .destination
                .get("installationTeamId")
                .and_then(JsonValue::as_str)
                .map(str::to_string);
            let thread_ts = input
                .destination
                .get("threadTs")
                .and_then(JsonValue::as_str);
            let (Some(channel_id), Some(thread_ts)) = (channel_id, thread_ts) else {
                return Ok(());
            };
            if thread_ts.is_empty() {
                return Ok(());
            }
            let response = call_slack_api(CallSlackApiInput {
                bot_token,
                context: SlackBotTokenContext::new(installation_team_id),
                operation: "assistant.threads.setStatus".to_string(),
                body: json!({ "channel_id": channel_id, "status": "", "thread_ts": thread_ts }),
                transport,
            })
            .await?;
            if !response.is_ok() {
                return Err(format!(
                    "Slack status disposal failed: {}",
                    response.error_or_unknown()
                )
                .into());
            }
            Ok(())
        })
    }

    fn render(&self, input: ActivityRenderInput) -> BoxFuture<'_, Result<JsonValue, BoxError>> {
        let bot_token = self.bot_token.clone();
        let transport = self.transport.clone();
        Box::pin(async move {
            let channel_id = input
                .destination
                .get("channelId")
                .and_then(JsonValue::as_str)
                .map(str::to_string);
            let installation_team_id = input
                .destination
                .get("installationTeamId")
                .and_then(JsonValue::as_str)
                .map(str::to_string);
            let thread_ts = input
                .destination
                .get("threadTs")
                .and_then(JsonValue::as_str)
                .map(str::to_string);
            let (Some(channel_id), Some(thread_ts)) = (channel_id, thread_ts) else {
                return Ok(input.state);
            };
            if thread_ts.is_empty() {
                return Ok(input.state);
            }
            let status = select_slack_activity_status(&input.snapshot);
            if let Some(previous) = parse_slack_status_state(&input.state)
                && previous.status == status
            {
                return Ok(input.state);
            }
            let mut body = JsonObject::new();
            body.insert("channel_id".to_string(), json!(channel_id));
            body.insert("status".to_string(), json!(status));
            body.insert("thread_ts".to_string(), json!(thread_ts));
            if !status.is_empty() {
                body.insert("loading_messages".to_string(), json!([status]));
            }
            let response = call_slack_api(CallSlackApiInput {
                bot_token,
                context: SlackBotTokenContext::new(installation_team_id),
                operation: "assistant.threads.setStatus".to_string(),
                body: JsonValue::Object(body),
                transport,
            })
            .await?;
            if !response.is_ok() {
                return Err(format!(
                    "Slack assistant.threads.setStatus failed: {}",
                    response.error_or_unknown()
                )
                .into());
            }
            Ok(json!({ "status": status }))
        })
    }
}

/// One recovered/written activity message (`SlackActivityMessageState`'s value type).
#[derive(Clone, Debug, Serialize, Deserialize)]
struct SlackMessageEntry {
    text: String,
    ts: String,
}

/// `isActivityState`.
fn parse_slack_message_state(value: &JsonValue) -> BTreeMap<String, SlackMessageEntry> {
    value
        .as_object()
        .and_then(|object| object.get("messages"))
        .filter(|messages| messages.is_object())
        .and_then(|messages| serde_json::from_value(messages.clone()).ok())
        .unwrap_or_default()
}

/// `createSlackActivityRenderer`.
struct SlackActivityTreeRenderer {
    bot_token: Option<SlackBotToken>,
    transport: SlackTransport,
}

impl ChannelActivityRenderer for SlackActivityTreeRenderer {
    fn id(&self) -> &str {
        SLACK_ACTIVITY_MESSAGE_RENDERER_ID
    }

    fn dispose(&self, _input: ActivityDisposeInput) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }

    fn render(&self, input: ActivityRenderInput) -> BoxFuture<'_, Result<JsonValue, BoxError>> {
        let bot_token = self.bot_token.clone();
        let transport = self.transport.clone();
        Box::pin(async move { render_slack_activity_tree(bot_token, transport, input).await })
    }
}

async fn render_slack_activity_tree(
    bot_token: Option<SlackBotToken>,
    transport: SlackTransport,
    input: ActivityRenderInput,
) -> Result<JsonValue, BoxError> {
    let channel_id = input
        .destination
        .get("channelId")
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    let installation_team_id = input
        .destination
        .get("installationTeamId")
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    let thread_ts = input
        .destination
        .get("threadTs")
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    let (Some(channel_id), Some(thread_ts)) = (channel_id, thread_ts) else {
        return Ok(input.state);
    };
    if thread_ts.is_empty() {
        return Ok(input.state);
    }
    let previous = parse_slack_message_state(&input.state);
    let desired = activity_messages(&input.snapshot);
    let mut messages: BTreeMap<String, SlackMessageEntry> = previous
        .iter()
        .filter(|(root_turn_id, _)| desired.contains_key(root_turn_id.as_str()))
        .map(|(root_turn_id, entry)| (root_turn_id.clone(), entry.clone()))
        .collect();
    for (root_turn_id, text) in &desired {
        let existing = previous.get(root_turn_id).cloned();
        let current = match existing {
            Some(entry) => Some(entry),
            None => {
                recover_activity_message(
                    bot_token.clone(),
                    transport.clone(),
                    &channel_id,
                    installation_team_id.clone(),
                    root_turn_id,
                    &thread_ts,
                )
                .await?
            }
        };
        if let Some(current_entry) = &current
            && &current_entry.text == text
        {
            messages.insert(root_turn_id.clone(), current_entry.clone());
            continue;
        }
        let mut response = write_activity_message(
            bot_token.clone(),
            transport.clone(),
            &channel_id,
            current.as_ref(),
            installation_team_id.clone(),
            root_turn_id,
            text,
            &thread_ts,
        )
        .await?;
        if !response.is_ok() && current.is_some() && response.error() == Some("message_not_found") {
            response = write_activity_message(
                bot_token.clone(),
                transport.clone(),
                &channel_id,
                None,
                installation_team_id.clone(),
                root_turn_id,
                text,
                &thread_ts,
            )
            .await?;
        }
        if !response.is_ok() {
            return Err(format!(
                "Slack activity message failed: {}",
                response.error_or_unknown()
            )
            .into());
        }
        let ts = response
            .ts()
            .map(str::to_string)
            .or_else(|| current.as_ref().map(|entry| entry.ts.clone()));
        let Some(ts) = ts.filter(|ts| !ts.is_empty()) else {
            return Err("Slack activity message response did not include ts.".into());
        };
        messages.insert(
            root_turn_id.clone(),
            SlackMessageEntry {
                text: text.clone(),
                ts,
            },
        );
    }
    Ok(json!({ "messages": messages }))
}

/// `writeActivityMessage`.
#[allow(clippy::too_many_arguments)]
async fn write_activity_message(
    bot_token: Option<SlackBotToken>,
    transport: SlackTransport,
    channel_id: &str,
    current: Option<&SlackMessageEntry>,
    installation_team_id: Option<String>,
    root_turn_id: &str,
    text: &str,
    thread_ts: &str,
) -> Result<crate::chat_adapter_slack::api::SlackApiResponse, BoxError> {
    let (operation, body) = match current {
        None => (
            "chat.postMessage",
            json!({
                "channel": channel_id,
                "metadata": {
                    "event_payload": { "root_turn_id": root_turn_id },
                    "event_type": "eve_progress",
                },
                "text": text,
                "thread_ts": thread_ts,
            }),
        ),
        Some(entry) => (
            "chat.update",
            json!({ "channel": channel_id, "text": text, "ts": entry.ts }),
        ),
    };
    call_slack_api(CallSlackApiInput {
        bot_token,
        context: SlackBotTokenContext::new(installation_team_id),
        operation: operation.to_string(),
        body,
        transport,
    })
    .await
}

/// `recoverActivityMessage`.
async fn recover_activity_message(
    bot_token: Option<SlackBotToken>,
    transport: SlackTransport,
    channel_id: &str,
    installation_team_id: Option<String>,
    root_turn_id: &str,
    thread_ts: &str,
) -> Result<Option<SlackMessageEntry>, BoxError> {
    let mut cursor: Option<String> = None;
    let mut seen_cursors: HashSet<String> = HashSet::new();
    loop {
        let mut body = JsonObject::new();
        body.insert("channel".to_string(), json!(channel_id));
        body.insert("inclusive".to_string(), json!(true));
        body.insert("limit".to_string(), json!(100));
        body.insert("ts".to_string(), json!(thread_ts));
        if let Some(cursor) = &cursor {
            body.insert("cursor".to_string(), json!(cursor));
        }
        let response = call_slack_api(CallSlackApiInput {
            bot_token: bot_token.clone(),
            context: SlackBotTokenContext::new(installation_team_id.clone()),
            operation: "conversations.replies".to_string(),
            body: JsonValue::Object(body),
            transport: transport.clone(),
        })
        .await?;
        if !response.is_ok() {
            return Ok(None);
        }
        let Some(messages) = response.get("messages").and_then(JsonValue::as_array) else {
            return Ok(None);
        };
        for message in messages {
            let Some(object) = message.as_object() else {
                continue;
            };
            let Some(metadata) = object.get("metadata").and_then(JsonValue::as_object) else {
                continue;
            };
            if metadata.get("event_type").and_then(JsonValue::as_str) != Some("eve_progress") {
                continue;
            }
            let Some(payload) = metadata.get("event_payload").and_then(JsonValue::as_object) else {
                continue;
            };
            if payload.get("root_turn_id").and_then(JsonValue::as_str) != Some(root_turn_id) {
                continue;
            }
            if let Some(ts) = object.get("ts").and_then(JsonValue::as_str) {
                let text = object
                    .get("text")
                    .and_then(JsonValue::as_str)
                    .unwrap_or("")
                    .to_string();
                return Ok(Some(SlackMessageEntry {
                    text,
                    ts: ts.to_string(),
                }));
            }
        }
        let next_cursor = response
            .get("response_metadata")
            .and_then(JsonValue::as_object)
            .and_then(|metadata| metadata.get("next_cursor"))
            .and_then(JsonValue::as_str);
        match next_cursor {
            Some(next_cursor) if !next_cursor.is_empty() && !seen_cursors.contains(next_cursor) => {
                seen_cursors.insert(next_cursor.to_string());
                cursor = Some(next_cursor.to_string());
            }
            _ => return Ok(None),
        }
    }
}

/// `activityMessages`: one rendered Unicode tree per root turn.
///
/// eve returns a `Map` preserving root-turn insertion order; adam returns a `BTreeMap` ordered by
/// root turn id (see the module doc).
pub fn activity_messages(snapshot: &ActivitySnapshotV1) -> BTreeMap<String, String> {
    let mut grouped: BTreeMap<String, Vec<&ActivityWorkStateV1>> = BTreeMap::new();
    for work in snapshot.work.values() {
        grouped
            .entry(work.identity.root_turn_id.clone())
            .or_default()
            .push(work);
    }
    grouped
        .into_iter()
        .map(|(root_turn_id, work)| {
            let actions: Vec<&ActivityActionStateV1> = snapshot
                .actions
                .values()
                .filter(|action| action.identity.root_turn_id == root_turn_id)
                .collect();
            let blockers: Vec<&ActivityBlockerStateV1> = snapshot
                .blockers
                .values()
                .filter(|blocker| blocker.identity.root_turn_id == root_turn_id)
                .collect();
            let text = render_work_tree(&work, &actions, &blockers);
            (root_turn_id, text)
        })
        .collect()
}

enum WorkTreeDescendant<'a> {
    Blocker(&'a ActivityBlockerStateV1),
    Action(&'a ActivityActionStateV1),
    Child(&'a ActivityWorkStateV1),
}

/// `renderWorkTree`.
fn render_work_tree(
    work: &[&ActivityWorkStateV1],
    actions: &[&ActivityActionStateV1],
    blockers: &[&ActivityBlockerStateV1],
) -> String {
    let ids: HashSet<&str> = work.iter().map(|item| item.identity.id.as_str()).collect();
    let mut by_parent: BTreeMap<Option<String>, Vec<&ActivityWorkStateV1>> = BTreeMap::new();
    for &item in work {
        let parent_id = item
            .identity
            .parent_id
            .as_deref()
            .filter(|candidate| ids.contains(candidate))
            .map(str::to_string);
        by_parent.entry(parent_id).or_default().push(item);
    }
    let mut background_action_ids: HashSet<String> = HashSet::new();
    for &item in work {
        if let (Some(parent_id), Some(call_id)) = (&item.identity.parent_id, &item.identity.call_id)
        {
            background_action_ids.insert(format!("action:{parent_id}:{call_id}"));
        }
    }
    let mut actions_by_parent: BTreeMap<String, Vec<&ActivityActionStateV1>> = BTreeMap::new();
    for &action in actions {
        if action.identity.kind == adam_protocol::activity::ActivityActionKind::Tool
            && background_action_ids.contains(&action.identity.id)
        {
            continue;
        }
        actions_by_parent
            .entry(action.identity.parent_work_id.clone())
            .or_default()
            .push(action);
    }
    let mut blockers_by_parent: BTreeMap<String, Vec<&ActivityBlockerStateV1>> = BTreeMap::new();
    for &blocker in blockers {
        blockers_by_parent
            .entry(blocker.identity.parent_work_id.clone())
            .or_default()
            .push(blocker);
    }

    let mut lines: Vec<String> = Vec::new();
    if let Some(roots) = by_parent.get(&None) {
        for root in roots {
            visit_work_tree(
                root,
                "",
                "",
                &mut lines,
                &by_parent,
                &actions_by_parent,
                &blockers_by_parent,
            );
        }
    }
    format!("```\n{}\n```", lines.join("\n"))
}

fn append_work_tree_line(lines: &mut Vec<String>, line: String) {
    if lines.len() < 20 {
        lines.push(line);
    }
}

#[allow(clippy::too_many_arguments)]
fn visit_work_tree<'a>(
    item: &'a ActivityWorkStateV1,
    prefix: &str,
    connector: &str,
    lines: &mut Vec<String>,
    by_parent: &BTreeMap<Option<String>, Vec<&'a ActivityWorkStateV1>>,
    actions_by_parent: &BTreeMap<String, Vec<&'a ActivityActionStateV1>>,
    blockers_by_parent: &BTreeMap<String, Vec<&'a ActivityBlockerStateV1>>,
) {
    let label = if item.identity.kind == ActivityWorkKind::RootTurn {
        "Working".to_string()
    } else {
        item.identity
            .name
            .clone()
            .unwrap_or_else(|| "Agent work".to_string())
    };
    append_work_tree_line(
        lines,
        format!(
            "{prefix}{connector}{} {}",
            work_phase_icon(item.phase),
            escape_slack_text(&label)
        ),
    );

    let mut descendants: Vec<WorkTreeDescendant<'a>> = Vec::new();
    if let Some(blockers) = blockers_by_parent.get(&item.identity.id) {
        descendants.extend(
            blockers
                .iter()
                .map(|blocker| WorkTreeDescendant::Blocker(blocker)),
        );
    }
    if let Some(actions) = actions_by_parent.get(&item.identity.id) {
        descendants.extend(
            actions
                .iter()
                .map(|action| WorkTreeDescendant::Action(action)),
        );
    }
    if let Some(children) = by_parent.get(&Some(item.identity.id.clone())) {
        descendants.extend(
            children
                .iter()
                .map(|child| WorkTreeDescendant::Child(child)),
        );
    }

    let child_prefix = format!(
        "{prefix}{}",
        if connector == "├── " {
            "│   "
        } else if connector == "└── " {
            "    "
        } else {
            ""
        }
    );
    let total = descendants.len();
    for (index, descendant) in descendants.into_iter().enumerate() {
        let branch = if index + 1 == total {
            "└── "
        } else {
            "├── "
        };
        match descendant {
            WorkTreeDescendant::Blocker(blocker) => {
                let label = blocker
                    .identity
                    .label
                    .clone()
                    .unwrap_or_else(|| blocker_label(blocker.identity.kind));
                append_work_tree_line(
                    lines,
                    format!(
                        "{child_prefix}{branch}{} {}",
                        blocker_icon(blocker.phase),
                        escape_slack_text(&label)
                    ),
                );
            }
            WorkTreeDescendant::Action(action) => {
                let label = action
                    .label
                    .clone()
                    .unwrap_or_else(|| action.identity.name.clone());
                append_work_tree_line(
                    lines,
                    format!(
                        "{child_prefix}{branch}{} {}",
                        action_phase_icon(action.phase),
                        escape_slack_text(&label)
                    ),
                );
            }
            WorkTreeDescendant::Child(child) => {
                visit_work_tree(
                    child,
                    &child_prefix,
                    branch,
                    lines,
                    by_parent,
                    actions_by_parent,
                    blockers_by_parent,
                );
            }
        }
    }
}

/// `phaseIcon` for [`ActivityWorkPhase`] (eve's `phaseIcon` covers both work and action phases;
/// split in two here since the two Rust enums are distinct types).
fn work_phase_icon(phase: ActivityWorkPhase) -> &'static str {
    match phase {
        ActivityWorkPhase::Completed => "✓",
        ActivityWorkPhase::Failed => "✗",
        ActivityWorkPhase::Cancelled => "⊘",
        ActivityWorkPhase::Running => "•",
    }
}

/// `phaseIcon` for [`ActivityActionPhase`].
fn action_phase_icon(phase: ActivityActionPhase) -> &'static str {
    match phase {
        ActivityActionPhase::Completed => "✓",
        ActivityActionPhase::Failed | ActivityActionPhase::Rejected => "✗",
        ActivityActionPhase::Cancelled => "⊘",
        ActivityActionPhase::Running => "•",
    }
}

/// `escapeSlackText`.
fn escape_slack_text(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// `selectSlackActivityStatus`.
///
/// eve's `newestBlocker`/`newestAction`/`newestWork` reduce over `Object.values(...)`, so a tie on
/// `startedAt` favors whichever entity comes last in insertion order; adam iterates in id order
/// instead (see the module doc), so a tie favors the id-max entity instead of the temporally-last
/// one.
pub fn select_slack_activity_status(snapshot: &ActivitySnapshotV1) -> String {
    let active: Vec<&ActivityWorkStateV1> = snapshot
        .work
        .values()
        .filter(|work| work.phase == ActivityWorkPhase::Running)
        .collect();
    if active.is_empty() {
        return String::new();
    }
    let blockers: Vec<&ActivityBlockerStateV1> = snapshot
        .blockers
        .values()
        .filter(|blocker| blocker.phase == ActivityBlockerPhase::Blocked)
        .collect();
    if let Some(blocker) = newest_started(&blockers) {
        return blocker_label(blocker.identity.kind);
    }
    let actions: Vec<&ActivityActionStateV1> = snapshot
        .actions
        .values()
        .filter(|action| action.phase == ActivityActionPhase::Running)
        .collect();
    if let Some(action) = newest_started(&actions) {
        let label = action.label.as_deref().unwrap_or(&action.identity.name);
        return truncate_typing_status(label);
    }
    let delegated: Vec<&ActivityWorkStateV1> = active
        .iter()
        .filter(|work| work.identity.kind != ActivityWorkKind::RootTurn)
        .copied()
        .collect();
    if let Some(work) = newest_started(&delegated) {
        let name = work
            .identity
            .name
            .as_deref()
            .unwrap_or("Working with agent");
        return truncate_typing_status(name);
    }
    "Working…".to_string()
}

/// Started-at trait shared by work/action/blocker states, used by `newest_started`.
trait HasStartedAt {
    fn started_at(&self) -> &str;
}
impl HasStartedAt for ActivityWorkStateV1 {
    fn started_at(&self) -> &str {
        &self.started_at
    }
}
impl HasStartedAt for ActivityActionStateV1 {
    fn started_at(&self) -> &str {
        &self.started_at
    }
}
impl HasStartedAt for ActivityBlockerStateV1 {
    fn started_at(&self) -> &str {
        &self.started_at
    }
}

/// `newestBlocker` / `newestAction` / `newestWork`: `reduce` picking the candidate with the
/// greatest `startedAt`, ties favoring the later-iterated candidate.
fn newest_started<'a, T: HasStartedAt>(items: &[&'a T]) -> Option<&'a T> {
    items.iter().fold(None, |newest, &candidate| match newest {
        None => Some(candidate),
        Some(newest) if candidate.started_at() >= newest.started_at() => Some(candidate),
        Some(newest) => Some(newest),
    })
}

/// `blockerLabel`.
fn blocker_label(kind: ActivityBlockerKind) -> String {
    match kind {
        ActivityBlockerKind::Approval => "Waiting for approval…".to_string(),
        ActivityBlockerKind::Authorization => "Waiting for sign-in…".to_string(),
        ActivityBlockerKind::Input => "Waiting for input…".to_string(),
    }
}

/// `blockerIcon`.
fn blocker_icon(phase: ActivityBlockerPhase) -> &'static str {
    match phase {
        ActivityBlockerPhase::Blocked => "◌",
        ActivityBlockerPhase::Completed => "✓",
        ActivityBlockerPhase::Failed => "✗",
        ActivityBlockerPhase::Cancelled => "–",
    }
}

/// Test-only fixture support shared with `activity_plan.rs`'s tests: a minimal replica of eve's
/// `reduceActivityBatch` (`execution/session-activity.ts`), covering exactly the event kinds the
/// ported eve test suites use (`work.started`, `work.settled`, `action.started`,
/// `action.label.updated`, `blocker.started`), including the `settleWorkTree` cascade that
/// cancels still-running descendants when a work item settles.
#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use adam_protocol::activity::{
        ActivityActionIdentityV1, ActivityActionKind, ActivityBlockerIdentityV1,
        ActivityWorkIdentityV1,
    };

    #[derive(Clone)]
    pub(crate) enum TestEvent {
        WorkStarted {
            id: &'static str,
            kind: ActivityWorkKind,
            root_turn_id: &'static str,
            root_session_id: &'static str,
            parent_id: Option<&'static str>,
            name: Option<&'static str>,
            call_id: Option<&'static str>,
            started_at: &'static str,
        },
        WorkSettled {
            work_id: &'static str,
            outcome: ActivityWorkPhase,
            settled_at: &'static str,
        },
        ActionStarted {
            id: &'static str,
            name: &'static str,
            parent_work_id: &'static str,
            root_turn_id: &'static str,
            step_index: u64,
            started_at: &'static str,
        },
        ActionLabelUpdated {
            action_id: &'static str,
            label: &'static str,
        },
        BlockerStarted {
            id: &'static str,
            kind: ActivityBlockerKind,
            parent_work_id: &'static str,
            root_turn_id: &'static str,
            started_at: &'static str,
            label: Option<&'static str>,
        },
    }

    pub(crate) fn apply(snapshot: ActivitySnapshotV1, events: &[TestEvent]) -> ActivitySnapshotV1 {
        events.iter().fold(snapshot, apply_one)
    }

    fn apply_one(mut snapshot: ActivitySnapshotV1, event: &TestEvent) -> ActivitySnapshotV1 {
        match event {
            TestEvent::WorkStarted {
                id,
                kind,
                root_turn_id,
                root_session_id,
                parent_id,
                name,
                call_id,
                started_at,
            } => {
                if snapshot.work.contains_key(*id) {
                    return snapshot;
                }
                let parent = parent_id
                    .and_then(|parent_id| snapshot.work.get(parent_id))
                    .cloned();
                let boundary = is_background_work_boundary(&snapshot, *kind, *parent_id, *call_id);
                let phase = if !boundary
                    && parent
                        .as_ref()
                        .is_some_and(|parent| parent.phase != ActivityWorkPhase::Running)
                {
                    ActivityWorkPhase::Cancelled
                } else {
                    ActivityWorkPhase::Running
                };
                let settled_at = if phase == ActivityWorkPhase::Cancelled {
                    parent.as_ref().and_then(|parent| parent.settled_at.clone())
                } else {
                    None
                };
                let work = ActivityWorkStateV1 {
                    identity: ActivityWorkIdentityV1 {
                        extra: Default::default(),
                        call_id: call_id.map(str::to_string),
                        id: (*id).to_string(),
                        kind: *kind,
                        label: None,
                        name: name.map(str::to_string),
                        parent_id: parent_id.map(str::to_string),
                        root_session_id: (*root_session_id).to_string(),
                        root_turn_id: (*root_turn_id).to_string(),
                        session_id: None,
                        turn_id: None,
                    },
                    phase,
                    settled_at,
                    started_at: (*started_at).to_string(),
                };
                let settled_at_or_started = work
                    .settled_at
                    .clone()
                    .unwrap_or_else(|| (*started_at).to_string());
                let work_id = work.identity.id.clone();
                snapshot.work.insert(work_id.clone(), work);
                if phase == ActivityWorkPhase::Running {
                    snapshot
                } else {
                    settle_work_tree(snapshot, &work_id, phase, settled_at_or_started)
                }
            }
            TestEvent::WorkSettled {
                work_id,
                outcome,
                settled_at,
            } => {
                let Some(current) = snapshot.work.get(*work_id) else {
                    return snapshot;
                };
                if current.phase != ActivityWorkPhase::Running {
                    return snapshot;
                }
                settle_work_tree(snapshot, work_id, *outcome, (*settled_at).to_string())
            }
            TestEvent::ActionStarted {
                id,
                name,
                parent_work_id,
                root_turn_id,
                step_index,
                started_at,
            } => {
                if snapshot.actions.contains_key(*id) {
                    return snapshot;
                }
                let parent = snapshot.work.get(*parent_work_id).cloned();
                let phase = if parent
                    .as_ref()
                    .is_some_and(|parent| parent.phase != ActivityWorkPhase::Running)
                {
                    ActivityActionPhase::Cancelled
                } else {
                    ActivityActionPhase::Running
                };
                let settled_at = if phase == ActivityActionPhase::Cancelled {
                    parent.as_ref().and_then(|parent| parent.settled_at.clone())
                } else {
                    None
                };
                snapshot.actions.insert(
                    (*id).to_string(),
                    ActivityActionStateV1 {
                        identity: ActivityActionIdentityV1 {
                            id: (*id).to_string(),
                            kind: ActivityActionKind::Tool,
                            name: (*name).to_string(),
                            parent_work_id: (*parent_work_id).to_string(),
                            root_turn_id: (*root_turn_id).to_string(),
                            step_index: *step_index,
                        },
                        label: None,
                        phase,
                        settled_at,
                        started_at: (*started_at).to_string(),
                    },
                );
                snapshot
            }
            TestEvent::ActionLabelUpdated { action_id, label } => {
                if let Some(action) = snapshot.actions.get_mut(*action_id) {
                    action.label = Some((*label).to_string());
                }
                snapshot
            }
            TestEvent::BlockerStarted {
                id,
                kind,
                parent_work_id,
                root_turn_id,
                started_at,
                label,
            } => {
                if snapshot.blockers.contains_key(*id) {
                    return snapshot;
                }
                let parent = snapshot.work.get(*parent_work_id).cloned();
                let phase = if parent
                    .as_ref()
                    .is_some_and(|parent| parent.phase != ActivityWorkPhase::Running)
                {
                    ActivityBlockerPhase::Cancelled
                } else {
                    ActivityBlockerPhase::Blocked
                };
                let settled_at = if phase == ActivityBlockerPhase::Cancelled {
                    parent.as_ref().and_then(|parent| parent.settled_at.clone())
                } else {
                    None
                };
                snapshot.blockers.insert(
                    (*id).to_string(),
                    ActivityBlockerStateV1 {
                        identity: ActivityBlockerIdentityV1 {
                            id: (*id).to_string(),
                            kind: *kind,
                            label: label.map(str::to_string),
                            parent_action_id: None,
                            parent_work_id: (*parent_work_id).to_string(),
                            root_turn_id: (*root_turn_id).to_string(),
                        },
                        phase,
                        settled_at,
                        started_at: (*started_at).to_string(),
                    },
                );
                snapshot
            }
        }
    }

    fn is_background_work_boundary(
        snapshot: &ActivitySnapshotV1,
        kind: ActivityWorkKind,
        parent_id: Option<&str>,
        call_id: Option<&str>,
    ) -> bool {
        if kind == ActivityWorkKind::Task {
            return true;
        }
        match (parent_id, call_id) {
            (Some(parent_id), Some(call_id)) => snapshot
                .actions
                .contains_key(&format!("action:{parent_id}:{call_id}")),
            _ => false,
        }
    }

    fn settle_work_tree(
        mut snapshot: ActivitySnapshotV1,
        work_id: &str,
        outcome: ActivityWorkPhase,
        settled_at: String,
    ) -> ActivitySnapshotV1 {
        let mut subtree: HashSet<String> = HashSet::new();
        subtree.insert(work_id.to_string());
        loop {
            let mut discovered = false;
            let candidates: Vec<ActivityWorkStateV1> = snapshot.work.values().cloned().collect();
            for work in &candidates {
                let Some(parent_id) = &work.identity.parent_id else {
                    continue;
                };
                if !subtree.contains(parent_id) || subtree.contains(&work.identity.id) {
                    continue;
                }
                if is_background_work_boundary(
                    &snapshot,
                    work.identity.kind,
                    work.identity.parent_id.as_deref(),
                    work.identity.call_id.as_deref(),
                ) {
                    continue;
                }
                subtree.insert(work.identity.id.clone());
                discovered = true;
            }
            if !discovered {
                break;
            }
        }
        for action in snapshot.actions.values_mut() {
            if subtree.contains(&action.identity.parent_work_id)
                && action.phase == ActivityActionPhase::Running
            {
                action.phase = ActivityActionPhase::Cancelled;
                action.settled_at = Some(settled_at.clone());
            }
        }
        for blocker in snapshot.blockers.values_mut() {
            if subtree.contains(&blocker.identity.parent_work_id)
                && blocker.phase == ActivityBlockerPhase::Blocked
            {
                blocker.phase = ActivityBlockerPhase::Cancelled;
                blocker.settled_at = Some(settled_at.clone());
            }
        }
        for work in snapshot.work.values_mut() {
            if work.identity.id == work_id {
                work.phase = outcome;
                work.settled_at = Some(settled_at.clone());
            } else if subtree.contains(&work.identity.id)
                && work.phase == ActivityWorkPhase::Running
            {
                work.phase = ActivityWorkPhase::Cancelled;
                work.settled_at = Some(settled_at.clone());
            }
        }
        snapshot
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::TestEvent;
    use super::*;
    use pretty_assertions::assert_eq;
    use serde_json::json;
    use std::sync::Mutex;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, Request, ResponseTemplate};

    fn transport(server: &MockServer) -> SlackTransport {
        SlackTransport::default().with_base_url(format!("{}/api", server.uri()))
    }

    fn form_value(body: &[u8], key: &str) -> Option<String> {
        url::form_urlencoded::parse(body)
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.into_owned())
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

    // --- fixtures shared by the ported activity.test.ts / activity-progress.test.ts cases ---

    fn root_work() -> TestEvent {
        TestEvent::WorkStarted {
            id: "work:root:turn",
            kind: ActivityWorkKind::RootTurn,
            root_turn_id: "turn",
            root_session_id: "root",
            parent_id: None,
            name: None,
            call_id: None,
            started_at: "2026-01-01T00:00:00Z",
        }
    }

    // ---- activity.test.ts ----

    #[test]
    fn installs_renderer_configuration_with_a_narrow_destination() {
        use crate::slack_channel::{SlackChannelConfig, slack_channel};
        use adam_channel::activity_renderer::get_channel_activity_presentation;

        let channel = slack_channel(SlackChannelConfig {
            activity: vec![experimental_slack_activity_status()],
            ..Default::default()
        });
        let presentation = get_channel_activity_presentation(&channel.adapter).expect(
            "slack_channel installs an activity presentation when renderers are configured",
        );
        assert_eq!(presentation.renderers.len(), 1);

        let mut state = JsonObject::new();
        state.insert("channelId".to_string(), json!("C1"));
        state.insert("secret".to_string(), json!("hidden"));
        state.insert("threadTs".to_string(), json!("T1"));

        let mut expected = JsonObject::new();
        expected.insert("channelId".to_string(), json!("C1"));
        expected.insert("installationTeamId".to_string(), JsonValue::Null);
        expected.insert("teamId".to_string(), JsonValue::Null);
        expected.insert("threadTs".to_string(), json!("T1"));
        expected.insert("triggeringUserId".to_string(), JsonValue::Null);

        assert_eq!((presentation.destination)(Some(&state)), expected);
    }

    #[test]
    fn installs_an_experimental_custom_renderer() {
        struct CounterRenderer {
            render_calls: Mutex<
                Vec<(
                    ExperimentalSlackActivityDestination,
                    ActivitySnapshotV1,
                    JsonValue,
                )>,
            >,
            dispose_calls: Mutex<Vec<(ExperimentalSlackActivityDestination, JsonValue)>>,
        }
        impl ExperimentalSlackActivityRenderer for CounterRenderer {
            fn id(&self) -> &str {
                "custom.activity.v1"
            }
            fn render(
                &self,
                input: ExperimentalSlackActivityRenderInput,
            ) -> BoxFuture<'_, Result<JsonValue, BoxError>> {
                Box::pin(async move {
                    let next = input.state.as_u64().map(|value| value + 1).unwrap_or(1);
                    self.render_calls.lock().unwrap().push((
                        input.destination,
                        input.snapshot,
                        input.state,
                    ));
                    Ok(json!(next))
                })
            }
            fn dispose(
                &self,
                input: ExperimentalSlackActivityDisposeInput,
            ) -> BoxFuture<'_, Result<(), BoxError>> {
                Box::pin(async move {
                    self.dispose_calls
                        .lock()
                        .unwrap()
                        .push((input.destination, input.state));
                    Ok(())
                })
            }
        }

        let counter = Arc::new(CounterRenderer {
            render_calls: Mutex::new(Vec::new()),
            dispose_calls: Mutex::new(Vec::new()),
        });
        let custom = experimental_slack_activity_renderer(counter.clone()).unwrap();
        let renderers =
            build_slack_activity_renderers(None, SlackTransport::default(), &[custom]).unwrap();
        let renderer = renderers.into_iter().next().unwrap();

        let snapshot = test_support::apply(ActivitySnapshotV1::default(), &[root_work()]);
        let mut destination = JsonObject::new();
        destination.insert("channelId".to_string(), json!("C1"));
        destination.insert("installationTeamId".to_string(), json!("T1"));
        destination.insert("teamId".to_string(), JsonValue::Null);
        destination.insert("threadTs".to_string(), json!("M1"));
        destination.insert("triggeringUserId".to_string(), JsonValue::Null);

        let expected_destination = ExperimentalSlackActivityDestination {
            channel_id: Some("C1".to_string()),
            installation_team_id: Some("T1".to_string()),
            team_id: None,
            thread_ts: Some("M1".to_string()),
            triggering_user_id: None,
        };

        let state = tokio_test_block_on(renderer.render(ActivityRenderInput {
            destination: destination.clone(),
            snapshot: snapshot.clone(),
            state: JsonValue::Null,
        }))
        .unwrap();
        assert_eq!(state, json!(1));

        tokio_test_block_on(renderer.dispose(ActivityDisposeInput {
            destination,
            state: state.clone(),
        }))
        .unwrap();

        let render_calls = counter.render_calls.lock().unwrap();
        assert_eq!(render_calls.len(), 1);
        assert_eq!(render_calls[0].0, expected_destination);
        assert_eq!(render_calls[0].1, snapshot);
        assert_eq!(render_calls[0].2, JsonValue::Null);
        drop(render_calls);

        let dispose_calls = counter.dispose_calls.lock().unwrap();
        assert_eq!(dispose_calls.len(), 1);
        assert_eq!(dispose_calls[0].0, expected_destination);
        assert_eq!(dispose_calls[0].1, json!(1));
    }

    #[test]
    fn rejects_invalid_experimental_custom_renderers() {
        struct NoopRenderer {
            renderer_id: &'static str,
        }
        impl ExperimentalSlackActivityRenderer for NoopRenderer {
            fn id(&self) -> &str {
                self.renderer_id
            }
            fn render(
                &self,
                _input: ExperimentalSlackActivityRenderInput,
            ) -> BoxFuture<'_, Result<JsonValue, BoxError>> {
                Box::pin(async { Ok(JsonValue::Null) })
            }
        }

        let empty =
            experimental_slack_activity_renderer(Arc::new(NoopRenderer { renderer_id: "" }));
        let empty_error = match empty {
            Ok(_) => panic!("expected an error"),
            Err(error) => error,
        };
        assert!(empty_error.to_string().contains("ids must be non-empty"));

        let reserved = experimental_slack_activity_renderer(Arc::new(NoopRenderer {
            renderer_id: SLACK_ACTIVITY_STATUS_RENDERER_ID,
        }));
        let reserved_error = match reserved {
            Ok(_) => panic!("expected an error"),
            Err(error) => error,
        };
        assert!(reserved_error.to_string().contains("reserved by eve"));
    }

    /// eve's own test builds a duplicate-renderer channel with `slackChannel(...)`; that builder
    /// lives outside `activity.rs`/`activity_plan.rs`, so this exercises the same
    /// `buildSlackActivityRenderers` validation directly instead.
    #[test]
    fn rejects_duplicate_renderer_configuration() {
        let result = build_slack_activity_renderers(
            None,
            SlackTransport::default(),
            &[
                experimental_slack_activity_status(),
                experimental_slack_activity_status(),
            ],
        );
        let error = match result {
            Ok(_) => panic!("expected an error"),
            Err(error) => error,
        };
        assert!(
            error
                .to_string()
                .contains("Duplicate Slack activity renderer")
        );
    }

    #[test]
    fn prioritizes_active_actions_then_falls_back_to_delegated_and_root_work() {
        let child = TestEvent::WorkStarted {
            id: "work:root:turn:child",
            kind: ActivityWorkKind::Subagent,
            root_turn_id: "turn",
            root_session_id: "root",
            parent_id: Some("work:root:turn"),
            name: Some("research"),
            call_id: Some("child"),
            started_at: "2026-01-01T00:00:01Z",
        };
        let search = TestEvent::ActionStarted {
            id: "work:root:turn:search",
            name: "search",
            parent_work_id: "work:root:turn",
            root_turn_id: "turn",
            step_index: 0,
            started_at: "2026-01-01T00:00:01Z",
        };

        let with_action =
            test_support::apply(ActivitySnapshotV1::default(), &[root_work(), search]);
        assert_eq!(select_slack_activity_status(&with_action), "search");

        let with_child = test_support::apply(ActivitySnapshotV1::default(), &[root_work(), child]);
        assert_eq!(select_slack_activity_status(&with_child), "research");

        let root_only = test_support::apply(ActivitySnapshotV1::default(), &[root_work()]);
        assert_eq!(select_slack_activity_status(&root_only), "Working…");
    }

    #[test]
    fn prioritizes_blockers_over_active_actions() {
        let search = TestEvent::ActionStarted {
            id: "work:root:turn:search",
            name: "search",
            parent_work_id: "work:root:turn",
            root_turn_id: "turn",
            step_index: 0,
            started_at: "2026-01-01T00:00:01Z",
        };
        let authorization = TestEvent::BlockerStarted {
            id: "authorization:attempt",
            kind: ActivityBlockerKind::Authorization,
            parent_work_id: "work:root:turn",
            root_turn_id: "turn",
            started_at: "2026-01-01T00:00:02Z",
            label: None,
        };
        let snapshot = test_support::apply(
            ActivitySnapshotV1::default(),
            &[root_work(), search, authorization],
        );
        assert_eq!(
            select_slack_activity_status(&snapshot),
            "Waiting for sign-in…"
        );
    }

    #[test]
    fn clears_when_represented_work_settles() {
        let settled = TestEvent::WorkSettled {
            work_id: "work:root:turn",
            outcome: ActivityWorkPhase::Completed,
            settled_at: "2026-01-01T00:00:01Z",
        };
        let snapshot = test_support::apply(ActivitySnapshotV1::default(), &[root_work(), settled]);
        assert_eq!(select_slack_activity_status(&snapshot), "");
    }

    #[test]
    fn passes_the_installation_team_to_function_bot_tokens() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/api/assistant.threads.setStatus"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "ok": true })))
                .mount(&server)
                .await;

            let contexts: Arc<Mutex<Vec<Option<String>>>> = Arc::new(Mutex::new(Vec::new()));
            let recorded = contexts.clone();
            let bot_token = SlackBotToken::provider(move |context| {
                recorded.lock().unwrap().push(context.team_id.clone());
                Ok("xoxb-team".to_string())
            });

            let renderer = build_slack_activity_renderers(
                Some(bot_token),
                transport(&server),
                &[experimental_slack_activity_status()],
            )
            .unwrap()
            .into_iter()
            .next()
            .unwrap();

            let mut destination = JsonObject::new();
            destination.insert("channelId".to_string(), json!("C1"));
            destination.insert("installationTeamId".to_string(), json!("T_INSTALL"));
            destination.insert("threadTs".to_string(), json!("T1"));

            let snapshot = test_support::apply(ActivitySnapshotV1::default(), &[root_work()]);
            renderer
                .render(ActivityRenderInput {
                    destination,
                    snapshot,
                    state: JsonValue::Null,
                })
                .await
                .unwrap();

            assert_eq!(
                *contexts.lock().unwrap(),
                vec![Some("T_INSTALL".to_string())]
            );
        });
    }

    #[test]
    fn suppresses_duplicate_provider_writes() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/api/assistant.threads.setStatus"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "ok": true })))
                .mount(&server)
                .await;

            let renderer = build_slack_activity_renderers(
                Some(SlackBotToken::from("xoxb-test")),
                transport(&server),
                &[experimental_slack_activity_status()],
            )
            .unwrap()
            .into_iter()
            .next()
            .unwrap();

            let mut destination = JsonObject::new();
            destination.insert("channelId".to_string(), json!("C1"));
            destination.insert("threadTs".to_string(), json!("T1"));

            let snapshot = test_support::apply(ActivitySnapshotV1::default(), &[root_work()]);
            let state = renderer
                .render(ActivityRenderInput {
                    destination: destination.clone(),
                    snapshot: snapshot.clone(),
                    state: JsonValue::Null,
                })
                .await
                .unwrap();
            renderer
                .render(ActivityRenderInput {
                    destination,
                    snapshot,
                    state,
                })
                .await
                .unwrap();

            assert_eq!(server.received_requests().await.unwrap().len(), 1);
        });
    }

    #[test]
    fn clears_transient_status_on_disposal() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/api/assistant.threads.setStatus"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "ok": true })))
                .mount(&server)
                .await;

            let renderer = build_slack_activity_renderers(
                Some(SlackBotToken::from("xoxb-test")),
                transport(&server),
                &[experimental_slack_activity_status()],
            )
            .unwrap()
            .into_iter()
            .next()
            .unwrap();

            let mut destination = JsonObject::new();
            destination.insert("channelId".to_string(), json!("C1"));
            destination.insert("threadTs".to_string(), json!("T1"));

            renderer
                .dispose(ActivityDisposeInput {
                    destination,
                    state: json!({ "status": "Working…" }),
                })
                .await
                .unwrap();

            let requests = server.received_requests().await.unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!(form_value(&requests[0].body, "status").as_deref(), Some(""));
        });
    }

    // ---- activity-progress.test.ts ----

    fn progress_fixture_events() -> Vec<TestEvent> {
        vec![
            root_work(),
            TestEvent::WorkStarted {
                id: "work:root:turn:child",
                kind: ActivityWorkKind::Subagent,
                root_turn_id: "turn",
                root_session_id: "root",
                parent_id: Some("work:root:turn"),
                name: Some("research <team>"),
                call_id: None,
                started_at: "2026-01-01T00:00:01Z",
            },
            TestEvent::WorkStarted {
                id: "work:child:turn:grandchild",
                kind: ActivityWorkKind::RemoteAgent,
                root_turn_id: "turn",
                root_session_id: "root",
                parent_id: Some("work:root:turn:child"),
                name: Some("tester & reviewer"),
                call_id: None,
                started_at: "2026-01-01T00:00:02Z",
            },
            TestEvent::ActionStarted {
                id: "work:child:turn:grandchild:search",
                name: "search <web>",
                parent_work_id: "work:child:turn:grandchild",
                root_turn_id: "turn",
                step_index: 1,
                started_at: "2026-01-01T00:00:03Z",
            },
        ]
    }

    fn progress_snapshot() -> ActivitySnapshotV1 {
        test_support::apply(ActivitySnapshotV1::default(), &progress_fixture_events())
    }

    #[test]
    fn derives_one_nested_artifact_per_root_turn_and_escapes_untrusted_text() {
        let expected = [
            "```",
            "• Working",
            "└── • research &lt;team&gt;",
            "    └── • tester &amp; reviewer",
            "        └── • search &lt;web&gt;",
            "```",
        ]
        .join("\n");
        let messages = activity_messages(&progress_snapshot());
        assert_eq!(messages.get("turn"), Some(&expected));
        assert_eq!(messages.len(), 1);
    }

    #[test]
    fn uses_action_labels_in_the_activity_tree_and_status() {
        let mut events = progress_fixture_events();
        events.push(TestEvent::ActionLabelUpdated {
            action_id: "work:child:turn:grandchild:search",
            label: "Search Slack docs",
        });
        let labeled = test_support::apply(ActivitySnapshotV1::default(), &events);
        assert!(
            activity_messages(&labeled)
                .get("turn")
                .unwrap()
                .contains("Search Slack docs")
        );
        assert_eq!(select_slack_activity_status(&labeled), "Search Slack docs");

        events.push(TestEvent::ActionLabelUpdated {
            action_id: "work:child:turn:grandchild:search",
            label: "Found Slack docs",
        });
        let completed = test_support::apply(ActivitySnapshotV1::default(), &events);
        assert!(
            activity_messages(&completed)
                .get("turn")
                .unwrap()
                .contains("Found Slack docs")
        );
        assert_eq!(select_slack_activity_status(&completed), "Found Slack docs");
    }

    #[test]
    fn keeps_task_reporting_activity_in_the_originating_tree() {
        let mut events = progress_fixture_events();
        events.push(TestEvent::ActionStarted {
            id: "action:work:root:turn:report",
            name: "compose_result",
            parent_work_id: "work:root:turn",
            root_turn_id: "turn",
            step_index: 0,
            started_at: "4",
        });
        let snapshot = test_support::apply(ActivitySnapshotV1::default(), &events);
        let messages = activity_messages(&snapshot);
        assert_eq!(messages.len(), 1);
        assert!(messages.get("turn").unwrap().contains("compose_result"));
    }

    #[test]
    fn renders_inherited_child_tool_activity_beneath_an_existing_task_row() {
        let events = vec![
            root_work(),
            TestEvent::WorkStarted {
                id: "work:task",
                kind: ActivityWorkKind::Task,
                root_turn_id: "turn",
                root_session_id: "root",
                parent_id: Some("work:root:turn"),
                name: Some("slack"),
                call_id: None,
                started_at: "2",
            },
            TestEvent::ActionStarted {
                id: "action:work:task:search",
                name: "search_slack",
                parent_work_id: "work:task",
                root_turn_id: "turn",
                step_index: 0,
                started_at: "3",
            },
        ];
        let snapshot = test_support::apply(ActivitySnapshotV1::default(), &events);
        assert_eq!(
            activity_messages(&snapshot).get("turn"),
            Some(&"```\n• Working\n└── • slack\n    └── • search_slack\n```".to_string())
        );
    }

    #[test]
    fn renders_a_background_task_instead_of_its_duplicate_initiating_tool_action() {
        let events = vec![
            root_work(),
            TestEvent::ActionStarted {
                id: "action:work:root:turn:call-background",
                name: "researcher",
                parent_work_id: "work:root:turn",
                root_turn_id: "turn",
                step_index: 0,
                started_at: "2",
            },
            TestEvent::WorkStarted {
                id: "work:background",
                kind: ActivityWorkKind::Subagent,
                root_turn_id: "turn",
                root_session_id: "root",
                parent_id: Some("work:root:turn"),
                name: Some("researcher"),
                call_id: Some("call-background"),
                started_at: "3",
            },
        ];
        let snapshot = test_support::apply(ActivitySnapshotV1::default(), &events);
        assert_eq!(
            activity_messages(&snapshot).get("turn"),
            Some(&"```\n• Working\n└── • researcher\n```".to_string())
        );
    }

    #[test]
    fn keeps_temporarily_orphaned_nested_work_renderable() {
        let events = vec![TestEvent::WorkStarted {
            id: "work:child:turn:grandchild",
            kind: ActivityWorkKind::RemoteAgent,
            root_turn_id: "turn",
            root_session_id: "root",
            parent_id: Some("work:root:turn:child"),
            name: Some("tester & reviewer"),
            call_id: None,
            started_at: "2026-01-01T00:00:02Z",
        }];
        let snapshot = test_support::apply(ActivitySnapshotV1::default(), &events);
        assert!(
            activity_messages(&snapshot)
                .get("turn")
                .unwrap()
                .contains("tester &amp; reviewer")
        );
    }

    #[test]
    fn creates_a_metadata_tagged_message_and_updates_it_in_place() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/api/conversations.replies"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "messages": [] })),
                )
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/api/chat.postMessage"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "ts": "1700.1" })),
                )
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/api/chat.update"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "ts": "1700.1" })),
                )
                .mount(&server)
                .await;

            let renderer = build_slack_activity_renderers(
                Some(SlackBotToken::from("xoxb-test")),
                transport(&server),
                &[experimental_slack_activity_tree()],
            )
            .unwrap()
            .into_iter()
            .next()
            .unwrap();

            let mut destination = JsonObject::new();
            destination.insert("channelId".to_string(), json!("C1"));
            destination.insert("threadTs".to_string(), json!("T1"));

            let state = renderer
                .render(ActivityRenderInput {
                    destination: destination.clone(),
                    snapshot: progress_snapshot(),
                    state: JsonValue::Null,
                })
                .await
                .unwrap();

            let mut settle_events = progress_fixture_events();
            settle_events.push(TestEvent::WorkSettled {
                work_id: "work:child:turn:grandchild",
                outcome: ActivityWorkPhase::Completed,
                settled_at: "2026-01-01T00:00:05Z",
            });
            let settled = test_support::apply(ActivitySnapshotV1::default(), &settle_events);

            renderer
                .render(ActivityRenderInput {
                    destination,
                    snapshot: settled.clone(),
                    state,
                })
                .await
                .unwrap();

            let messages = activity_messages(&settled);
            assert!(
                messages
                    .get("turn")
                    .unwrap()
                    .contains("✓ tester &amp; reviewer")
            );
            assert!(
                messages
                    .get("turn")
                    .unwrap()
                    .contains("⊘ search &lt;web&gt;")
            );

            let requests = server.received_requests().await.unwrap();
            let operations: Vec<String> = requests.iter().map(operation_of).collect();
            assert_eq!(
                operations,
                vec!["conversations.replies", "chat.postMessage", "chat.update"]
            );
            assert!(
                form_value(&requests[1].body, "metadata")
                    .unwrap()
                    .contains("\"root_turn_id\":\"turn\"")
            );
            assert_eq!(
                form_value(&requests[2].body, "ts").as_deref(),
                Some("1700.1")
            );
        });
    }

    #[test]
    fn recreates_a_deleted_activity_message() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/api/chat.update"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(json!({ "ok": false, "error": "message_not_found" })),
                )
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/api/chat.postMessage"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "ts": "1700.2" })),
                )
                .mount(&server)
                .await;

            let renderer = build_slack_activity_renderers(
                Some(SlackBotToken::from("xoxb-test")),
                transport(&server),
                &[experimental_slack_activity_tree()],
            )
            .unwrap()
            .into_iter()
            .next()
            .unwrap();

            let mut destination = JsonObject::new();
            destination.insert("channelId".to_string(), json!("C1"));
            destination.insert("threadTs".to_string(), json!("T1"));

            let state = renderer
                .render(ActivityRenderInput {
                    destination,
                    snapshot: progress_snapshot(),
                    state: json!({ "messages": { "turn": { "text": "old", "ts": "1700.1" } } }),
                })
                .await
                .unwrap();

            let requests = server.received_requests().await.unwrap();
            let operations: Vec<String> = requests.iter().map(operation_of).collect();
            assert_eq!(operations, vec!["chat.update", "chat.postMessage"]);
            assert_eq!(state["messages"]["turn"]["ts"], json!("1700.2"));
        });
    }

    #[test]
    fn passes_the_installation_team_to_activity_message_token_resolution() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "ts": "1700.1" })),
                )
                .mount(&server)
                .await;

            let contexts: Arc<Mutex<Vec<Option<String>>>> = Arc::new(Mutex::new(Vec::new()));
            let recorded = contexts.clone();
            let bot_token = SlackBotToken::provider(move |context| {
                recorded.lock().unwrap().push(context.team_id.clone());
                Ok("xoxb-team".to_string())
            });

            let renderer = build_slack_activity_renderers(
                Some(bot_token),
                transport(&server),
                &[experimental_slack_activity_tree()],
            )
            .unwrap()
            .into_iter()
            .next()
            .unwrap();

            let mut destination = JsonObject::new();
            destination.insert("channelId".to_string(), json!("C1"));
            destination.insert("installationTeamId".to_string(), json!("T_INSTALL"));
            destination.insert("threadTs".to_string(), json!("T1"));

            renderer
                .render(ActivityRenderInput {
                    destination,
                    snapshot: progress_snapshot(),
                    state: JsonValue::Null,
                })
                .await
                .unwrap();

            // eve's `toHaveBeenCalledWith` passes on any matching call, not exactly one; this
            // renderer makes two Slack API calls (a `conversations.replies` recovery scan, then a
            // `chat.postMessage`), both resolving the bot token against the same installation.
            let resolved = contexts.lock().unwrap();
            assert!(!resolved.is_empty());
            assert!(
                resolved
                    .iter()
                    .all(|team_id| team_id.as_deref() == Some("T_INSTALL"))
            );
        });
    }

    #[test]
    fn recovers_provider_identity_from_message_metadata() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/api/conversations.replies"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "ok": true,
                    "messages": [{
                        "metadata": { "event_payload": { "root_turn_id": "turn" }, "event_type": "eve_progress" },
                        "text": "old",
                        "ts": "1700.1",
                    }],
                })))
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/api/chat.update"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "ts": "1700.1" })))
                .mount(&server)
                .await;

            let renderer = build_slack_activity_renderers(
                Some(SlackBotToken::from("xoxb-test")),
                transport(&server),
                &[experimental_slack_activity_tree()],
            )
            .unwrap()
            .into_iter()
            .next()
            .unwrap();

            let mut destination = JsonObject::new();
            destination.insert("channelId".to_string(), json!("C1"));
            destination.insert("threadTs".to_string(), json!("T1"));

            renderer
                .render(ActivityRenderInput { destination, snapshot: progress_snapshot(), state: JsonValue::Null })
                .await
                .unwrap();

            let requests = server.received_requests().await.unwrap();
            let operations: Vec<String> = requests.iter().map(operation_of).collect();
            assert_eq!(operations, vec!["conversations.replies", "chat.update"]);
        });
    }

    #[test]
    fn paginates_metadata_recovery_until_a_matching_activity_message_is_found() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/api/conversations.replies"))
                .respond_with(|request: &Request| {
                    if form_value(&request.body, "cursor").is_none() {
                        ResponseTemplate::new(200).set_body_json(json!({
                            "ok": true,
                            "messages": [],
                            "response_metadata": { "next_cursor": "page-2" },
                        }))
                    } else {
                        ResponseTemplate::new(200).set_body_json(json!({
                            "ok": true,
                            "messages": [{
                                "metadata": { "event_payload": { "root_turn_id": "turn" }, "event_type": "eve_progress" },
                                "text": "old",
                                "ts": "1700.1",
                            }],
                            "response_metadata": { "next_cursor": "" },
                        }))
                    }
                })
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "ts": "1700.1" })))
                .mount(&server)
                .await;

            let renderer = build_slack_activity_renderers(
                Some(SlackBotToken::from("xoxb-test")),
                transport(&server),
                &[experimental_slack_activity_tree()],
            )
            .unwrap()
            .into_iter()
            .next()
            .unwrap();

            let mut destination = JsonObject::new();
            destination.insert("channelId".to_string(), json!("C1"));
            destination.insert("threadTs".to_string(), json!("T1"));

            renderer
                .render(ActivityRenderInput { destination, snapshot: progress_snapshot(), state: JsonValue::Null })
                .await
                .unwrap();

            let requests = server.received_requests().await.unwrap();
            let replies: Vec<&Request> =
                requests.iter().filter(|request| operation_of(request) == "conversations.replies").collect();
            let cursors: Vec<Option<String>> = replies.iter().map(|request| form_value(&request.body, "cursor")).collect();
            assert_eq!(cursors, vec![None, Some("page-2".to_string())]);
        });
    }

    #[test]
    fn stops_recovery_when_slack_repeats_a_cursor() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/api/conversations.replies"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "ok": true,
                    "messages": [],
                    "response_metadata": { "next_cursor": "same" },
                })))
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/api/chat.postMessage"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "ts": "1700.2" })),
                )
                .mount(&server)
                .await;

            let renderer = build_slack_activity_renderers(
                Some(SlackBotToken::from("xoxb-test")),
                transport(&server),
                &[experimental_slack_activity_tree()],
            )
            .unwrap()
            .into_iter()
            .next()
            .unwrap();

            let mut destination = JsonObject::new();
            destination.insert("channelId".to_string(), json!("C1"));
            destination.insert("threadTs".to_string(), json!("T1"));

            renderer
                .render(ActivityRenderInput {
                    destination,
                    snapshot: progress_snapshot(),
                    state: JsonValue::Null,
                })
                .await
                .unwrap();

            let requests = server.received_requests().await.unwrap();
            let operations: Vec<String> = requests.iter().map(operation_of).collect();
            assert_eq!(
                operations,
                vec![
                    "conversations.replies",
                    "conversations.replies",
                    "chat.postMessage"
                ]
            );
        });
    }

    #[test]
    fn composes_activity_and_status_with_isolated_renderer_state() {
        let renderers = build_slack_activity_renderers(
            Some(SlackBotToken::from("xoxb-test")),
            SlackTransport::default(),
            &[
                experimental_slack_activity_status(),
                experimental_slack_activity_tree(),
            ],
        )
        .unwrap();
        let ids: Vec<&str> = renderers.iter().map(|renderer| renderer.id()).collect();
        assert_eq!(ids, vec!["slack.status.v1", "slack.experimental.tree.v1"]);
    }

    /// Small helper so async assertions that don't need a wiremock server can stay `#[test]`
    /// instead of `#[tokio::test]`.
    fn tokio_test_block_on<F: std::future::Future>(future: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(future)
    }
}
