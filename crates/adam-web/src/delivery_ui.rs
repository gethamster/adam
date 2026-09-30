//! Authenticated delivery workspace, enabled only on hosts with the browser API.
use crate::browser_auth::{AuthObserver, BrowserTransport};
use crate::delivery::{PendingMutation, Project, SessionSnapshot};
use crate::use_agent::{UseAgentHelpers, UseAgentOptions};
use adam_client::transport::{GlooTransport, HttpTransport, TransportRequest};
use adam_client::types::HeadersValue;
use futures::StreamExt;
use leptos::prelude::*;
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Clone)]
pub struct DeliveryContext {
    pub project: Project,
    pub subject: String,
    pub observer: AuthObserver,
}
impl DeliveryContext {
    fn transport(&self) -> BrowserTransport {
        BrowserTransport::new(
            Arc::new(GlooTransport),
            self.observer.clone(),
            self.subject.clone(),
        )
    }
}

pub async fn request(
    context: &DeliveryContext,
    path: &str,
    body: Option<Value>,
) -> Result<Value, String> {
    let response = Box::pin(request_inner(context, path, body));
    let timeout = Box::pin(gloo_timers::future::TimeoutFuture::new(20_000));
    match futures::future::select(response, timeout).await {
        futures::future::Either::Left((result, _)) => result,
        futures::future::Either::Right(_) => {
            Err("The response timed out. Retry to check the original request.".into())
        }
    }
}

async fn request_inner(
    context: &DeliveryContext,
    path: &str,
    body: Option<Value>,
) -> Result<Value, String> {
    let mut req = if body.is_some() {
        TransportRequest::post(path)
    } else {
        TransportRequest::get(path)
    };
    if let Some(body) = body {
        req = req.header("Content-Type", "application/json").body(
            serde_json::to_vec(&body)
                .map_err(|_| "The request could not be prepared.")?
                .into(),
        );
    }
    let mut response = context.transport().send(req).await.map_err(|_| {
        "The response was interrupted. Retry to check the original request.".to_string()
    })?;
    let status = response.status;
    let mut bytes = Vec::new();
    while let Some(chunk) = response.body.next().await {
        let chunk = chunk.map_err(|_| "The response was interrupted.")?;
        if bytes.len() + chunk.len() > 1_048_576 {
            return Err("The response is too large.".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    if status == 404 {
        return Err("unsupported".into());
    }
    if matches!(status, 401 | 403) {
        return Err("Your session or project access needs to be checked.".into());
    }
    if !(200..300).contains(&status) {
        return Err(if status == 409 {
            "The work changed. Refresh its status before continuing."
        } else {
            "This request could not be completed. Retry to check the original request."
        }
        .into());
    }
    serde_json::from_slice(&bytes).map_err(|_| "The response could not be read.".into())
}

pub fn storage_get(key: &str) -> Option<String> {
    window()
        .local_storage()
        .ok()
        .flatten()?
        .get_item(key)
        .ok()
        .flatten()
}
pub fn storage_set(key: &str, value: &str) -> Result<(), String> {
    window()
        .local_storage()
        .map_err(|_| "Allow browser storage before sending work.")?
        .ok_or("Allow browser storage before sending work.")?
        .set_item(key, value)
        .map_err(|_| "The request could not be saved. Free browser storage and retry.".into())
}
pub fn storage_remove(key: &str) {
    if let Ok(Some(s)) = window().local_storage() {
        let _ = s.remove_item(key);
    }
}
pub fn operation_key() -> Result<String, String> {
    let mut bytes = [0_u8; 16];
    window()
        .crypto()
        .map_err(|_| "Secure request identity is unavailable.")?
        .get_random_values_with_u8_array(&mut bytes)
        .map_err(|_| "Secure request identity is unavailable.")?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

#[component]
pub fn DeliveryWorkspace(
    subject: String,
    observer: AuthObserver,
    #[prop(optional)] on_sign_out: Option<Callback<()>>,
) -> impl IntoView {
    let projects = RwSignal::new(None::<Vec<Project>>);
    let selected = RwSignal::new(None::<Project>);
    let error = RwSignal::new(None::<String>);
    let legacy = RwSignal::new(false);
    let locked = RwSignal::new(false);
    let context = StoredValue::new(DeliveryContext {
        project: Project {
            tenant_id: String::new(),
            project_id: String::new(),
            display_name: String::new(),
            permissions: Value::Null,
        },
        subject: subject.clone(),
        observer: observer.clone(),
    });
    leptos::task::spawn_local(async move {
        match request(&context.get_value(), "/browser/v1/projects", None).await {
            Err(e) if e == "unsupported" => legacy.set(true),
            Err(e) => error.set(Some(e)),
            Ok(value) => {
                let Ok(list) = serde_json::from_value::<Vec<Project>>(value["projects"].clone())
                else {
                    error.set(Some("Projects could not be read.".into()));
                    return;
                };
                if let Some(session) = session_from_location() {
                    match request(
                        &context.get_value(),
                        &format!("/browser/v1/sessions/{session}"),
                        None,
                    )
                    .await
                    {
                        Ok(snapshot) => {
                            let a = &snapshot["association"];
                            if let Some(p) = list.iter().find(|p| {
                                a["tenant_id"] == p.tenant_id && a["project_id"] == p.project_id
                            }) {
                                selected.set(Some(p.clone()));
                                locked.set(true);
                            } else {
                                error.set(Some("This conversation has no authorized project. Start a new conversation.".into()));
                            }
                        }
                        Err(e) => error.set(Some(e)),
                    }
                } else if list.len() == 1 {
                    selected.set(list.first().cloned());
                }
                projects.set(Some(list));
            }
        }
    });
    let legacy_options = StoredValue::new(UseAgentOptions {
        browser_auth: Some((subject, observer)),
        ..Default::default()
    });
    view! {<div class="delivery-workspace">
        {move || if legacy.get(){view!{<header class="workspace-header"><h1>"Adam"</h1>{on_sign_out.map(|logout|view!{<button class="logout-button" on:click=move |_|logout.run(())>"Sign out"</button>})}</header><crate::components::AgentChat options=legacy_options.get_value()/>}.into_any()}else{view!{<>
            <header class="workspace-header"><h1><span class="workspace-mark" aria-hidden="true">"D"</span>"Discover"</h1><label class="project-field"><span>"Project"</span><select aria-label="Project" disabled=move||locked.get() on:change=move|ev|{
                let id=event_target_value(&ev);selected.set(projects.get_untracked().and_then(|ps|ps.into_iter().find(|p|format!("{}:{}",p.tenant_id,p.project_id)==id)));
            } prop:value=move||selected.get().map(|p|format!("{}:{}",p.tenant_id,p.project_id)).unwrap_or_default()>
                <option value="">"Choose a project"</option>
                {move||projects.get().unwrap_or_default().into_iter().map(|p|{
                    let id=format!("{}:{}",p.tenant_id,p.project_id);let selected_id=id.clone();
                    view!{<option value=id selected=move||selected.get().is_some_and(|p|format!("{}:{}",p.tenant_id,p.project_id)==selected_id)>{p.display_name}</option>}
                }).collect_view()}
            </select></label>{on_sign_out.map(|logout|view!{<button class="logout-button" on:click=move |_|logout.run(())>"Sign out"</button>})}</header>
            {move||error.get().map(|e|view!{<p role="alert">{e}</p><button on:click=move|_|{let _=window().location().reload();}>"Retry workspace"</button>})}
            {move||selected.get().map(|project|{
                let mut ctx=context.get_value();ctx.project=project.clone();
                let options=UseAgentOptions{browser_auth:Some((ctx.subject.clone(),ctx.observer.clone())),headers:Some(HeadersValue::Static(vec![("X-Adam-Tenant".into(),project.tenant_id),("X-Adam-Project".into(),project.project_id)])),..Default::default()};
                view!{<crate::components::AgentChat options=options delivery=ctx on_session=Callback::new(move|_|locked.set(true))/>}
            })}
            {move||(projects.get().is_none() && error.get().is_none()).then(||view!{<p role="status">"Loading your projects…"</p>})}
            {move||(projects.get().is_some() && selected.get().is_none() && error.get().is_none()).then(||view!{<main class="project-welcome"><h2>"Choose a project to start"</h2><p>"Select the project you want to change above."</p></main>})}
        </>}.into_any()}}
    </div>}
}

pub fn session_from_location() -> Option<String> {
    let path = window().location().pathname().ok()?;
    let id = path.strip_prefix("/s/")?;
    (!id.is_empty()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')))
    .then(|| id.into())
}

#[component]
pub fn RunPanel(helpers: UseAgentHelpers, context: DeliveryContext) -> impl IntoView {
    let snapshot = RwSignal::new(None::<SessionSnapshot>);
    let error = RwSignal::new(None::<String>);
    let pending = RwSignal::new(None::<PendingMutation>);
    let busy = RwSignal::new(false);
    let feedback = RwSignal::new(String::new());
    let ctx = StoredValue::new(context);
    let associated = RwSignal::new(None::<String>);
    let sync_status = RwSignal::new(None::<Value>);
    let sync_busy = RwSignal::new(false);
    let synchronization = Callback::new(move |release_id: Option<String>| {
        let Some(session) = helpers.session().map(|s| s.session_id) else {
            return;
        };
        if sync_busy.get_untracked() {
            return;
        }
        sync_busy.set(true);
        leptos::task::spawn_local(async move {
            let suffix = if release_id.is_some() {
                "sync-retry"
            } else {
                "sync"
            };
            let body = release_id.map(|id| json!({"release_id":id}));
            let result = request(
                &ctx.get_value(),
                &format!("/browser/v1/sessions/{session}/{suffix}"),
                body,
            )
            .await;
            if sync_busy.is_disposed() {
                return;
            }
            sync_busy.set(false);
            if helpers.session().map(|s| s.session_id).as_deref() != Some(&session) {
                return;
            }
            match result {
                Ok(value) => {
                    sync_status.set(Some(value));
                    error.set(None);
                }
                Err(message) => error.set(Some(message)),
            }
        });
    });

    let storage_key =
        move |session: &str| format!("adam.review.{}.{}", ctx.get_value().subject, session);
    let refresh = Callback::new(move |()| {
        if busy.is_disposed() {
            return;
        }
        let Some(session) = helpers.session().map(|s| s.session_id) else {
            return;
        };
        if busy.get_untracked() {
            return;
        }
        leptos::task::spawn_local(async move {
            let context = ctx.get_value();
            if associated.get_untracked().as_deref() != Some(&session) {
                sync_status.set(None);
                if let Some(value) =
                    storage_get(&storage_key(&session)).and_then(|s| serde_json::from_str(&s).ok())
                {
                    pending.set(Some(value));
                }
                let body = json!({"tenant_id":context.project.tenant_id,"project_id":context.project.project_id});
                if let Err(e) = request(
                    &context,
                    &format!("/browser/v1/sessions/{session}"),
                    Some(body),
                )
                .await
                {
                    if !error.is_disposed() {
                        error.set(Some(e));
                    }
                    return;
                }
                if associated.is_disposed() {
                    return;
                }
                associated.set(Some(session.clone()));
            }
            match request(&context, &format!("/browser/v1/sessions/{session}"), None)
                .await
                .and_then(SessionSnapshot::from_value)
            {
                Ok(next) => {
                    if snapshot.is_disposed() {
                        return;
                    }
                    if pending.get_untracked().is_none()
                        && let Some(op) = next.value["operations"].as_array().and_then(|items| {
                            items.iter().rev().find_map(PendingMutation::from_operation)
                        })
                    {
                        if let Ok(value) = serde_json::to_string(&op) {
                            let _ = storage_set(&storage_key(&session), &value);
                        }
                        pending.set(Some(op));
                    }
                    let outcome = pending.get_untracked().and_then(|op| op.outcome(&next));
                    if outcome.is_some() {
                        pending.set(None);
                        storage_remove(&storage_key(&session));
                    }
                    snapshot.set(Some(next));
                    if let Some(outcome) = outcome {
                        error.set(outcome.err());
                    }
                }
                Err(e) => {
                    if !error.is_disposed() {
                        error.set(Some(e));
                    }
                }
            }
        });
    });
    Effect::new(move |_| {
        if busy.is_disposed() {
            return;
        }
        helpers.session();
        refresh.run(());
    });
    let timer = StoredValue::new_local(gloo_timers::callback::Interval::new(2500, move || {
        refresh.run(())
    }));
    on_cleanup(move || {
        timer.dispose();
    });
    let dispatch = Callback::new(move |op: PendingMutation| {
        let Some(session) = helpers.session().map(|s| s.session_id) else {
            return;
        };
        if busy.get_untracked() {
            return;
        }
        let Ok(serialized) = serde_json::to_string(&op) else {
            return;
        };
        if let Err(e) = storage_set(&storage_key(&session), &serialized) {
            error.set(Some(e));
            return;
        }
        pending.set(Some(op.clone()));
        busy.set(true);
        error.set(None);
        leptos::task::spawn_local(async move {
            let result = request(
                &ctx.get_value(),
                &format!("/browser/v1/sessions/{session}/{}", op.kind),
                Some(op.body),
            )
            .await;
            if busy.is_disposed() {
                return;
            }
            busy.set(false);
            match result {
                Ok(value) => {
                    if !matches!(
                        value["state"].as_str(),
                        Some("pending" | "running" | "unknown")
                    ) {
                        pending.set(None);
                        storage_remove(&storage_key(&session));
                    }
                    feedback.set(String::new());
                    refresh.run(());
                }
                Err(e) => error.set(Some(e)),
            }
        });
    });
    let mutate = Callback::new(move |kind: &'static str| {
        if pending.get_untracked().is_some() {
            return;
        }
        let Some(s) = snapshot.get_untracked() else {
            return;
        };
        let allowed = match kind {
            "accept" => s.can_accept(),
            "feedback" => s.can_feedback() && !feedback.get_untracked().trim().is_empty(),
            "promote" => s.can_release(),
            _ => false,
        };
        if !allowed {
            return;
        }
        let key = match operation_key() {
            Ok(k) => k,
            Err(e) => {
                error.set(Some(e));
                return;
            }
        };
        let op = if kind == "promote" {
            PendingMutation::promote(&key, &s)
        } else {
            s.checkpoint().map(|c| {
                PendingMutation::review(
                    &key,
                    kind,
                    &c,
                    (kind == "feedback")
                        .then(|| feedback.get_untracked())
                        .as_deref(),
                )
            })
        };
        if let Some(op) = op {
            dispatch.run(op);
        }
    });
    let unavailable =
        move || busy.try_get().unwrap_or(true) || pending.try_get().is_none_or(|p| p.is_some());
    let has_run = move || {
        snapshot
            .try_get()
            .flatten()
            .is_some_and(|s| s.value["run"].is_object())
    };
    let review_available = move || {
        snapshot.try_get().flatten().is_some_and(|s| {
            s.value["run"]["preview"].is_object() && s.value["run"]["state"] == "open"
        })
    };
    view! {<aside class="run-panel" aria-label="Run review" class:run-empty=move||!has_run()><div class="run-panel-header"><h2>"Preview"</h2>{move||(!has_run()).then(||view!{<span class="status-badge">"Not started"</span>})}</div>
        <p role="status">{move||snapshot.try_get().flatten().map(|s|s.progress()).unwrap_or_else(||"Your preview will appear here after you request a change.".into())}</p>
        {move||snapshot.try_get().flatten().and_then(|s|s.preview_url()).map(|url|view!{<a class="preview-link" href=url target="_blank" rel="noopener noreferrer">"Open preview"</a>})}
        <Show when=review_available>
            <button type="button" class="accept-preview" on:click=move|_|mutate.run("accept") disabled=move||unavailable()||!snapshot.try_get().flatten().is_some_and(|s|s.can_accept())>"Accept preview"</button>
            <Show when=move||snapshot.try_get().flatten().is_some_and(|s|s.value["acceptance"].is_object())>
                <button type="button" class="release-preview" on:click=move|_|mutate.run("promote") disabled=move||unavailable()||!snapshot.try_get().flatten().is_some_and(|s|s.can_release())>"Release"</button>
            </Show>
            <details class="feedback-section"><summary>"Give feedback"</summary><div class="feedback-form"><label for="run-feedback">"Feedback"</label><textarea id="run-feedback" placeholder="What should change in this preview?" prop:value=move||feedback.try_get().unwrap_or_default() on:input=move|ev|feedback.set(event_target_value(&ev)) disabled=move||unavailable()||!snapshot.try_get().flatten().is_some_and(|s|s.can_feedback())/>
            <button type="button" on:click=move|_|mutate.run("feedback") disabled=move||unavailable()||feedback.try_get().unwrap_or_default().trim().is_empty()||!snapshot.try_get().flatten().is_some_and(|s|s.can_feedback())>"Send feedback"</button></div></details>
        </Show>
        {move||error.try_get().flatten().map(|e|view!{<p role="alert">{e}</p>})}
        {move||pending.try_get().flatten().map(|op|view!{<p>"A request is awaiting confirmation."</p><button disabled=move||busy.try_get().unwrap_or(true) on:click=move|_|dispatch.run(op.clone())>"Retry request"</button>})}
        <Show when=has_run>
            <details class="github-sync"><summary>"GitHub synchronization"</summary>
                <button type="button" disabled=move||sync_busy.get() on:click=move|_|synchronization.run(None)>"Check GitHub status"</button>
                {move||sync_status.get().map(|value| {
                    let observations = value["observations"].as_array().cloned().unwrap_or_default();
                    let publications = value["publications"].as_array().cloned().unwrap_or_default();
                    view!{<p>{if value["enabled"]==false { "GitHub synchronization is disabled for this project.".to_string() } else {format!("{} imported contributions",observations.iter().filter(|o|o["present"]==true).count())}}</p>
                        <ul>{observations.into_iter().filter(|o|o["present"]==true).map(|o|view!{<li>{o["source_ref"].as_str().unwrap_or("Contribution").to_string()}</li>}).collect_view()}</ul>
                        <ul>{publications.into_iter().map(|p| {
                            let id=p["release_id"].as_str().unwrap_or_default().to_string();
                            let label=format!("{}: {}{}",id,p["state"].as_str().unwrap_or("pending"),p["reason"].as_str().map(|reason|format!(" — {reason}")).unwrap_or_default());
                            let can_retry=matches!(p["state"].as_str(),Some("held"|"retryable_failure")) && snapshot.get().is_some_and(|s|s.value["permissions"]["release"]==true);
                            view!{<li>{label}{can_retry.then(||view!{<button type="button" disabled=move||sync_busy.get() on:click=move|_|synchronization.run(Some(id.clone()))>"Retry GitHub publication"</button>})}</li>}
                        }).collect_view()}</ul>}
                })}
            </details>
        </Show>
        <Show when=has_run><button type="button" class="refresh-work" disabled=move||busy.try_get().unwrap_or(true) on:click=move|_|refresh.run(())>"Refresh status"</button></Show>
    </aside>}
}
