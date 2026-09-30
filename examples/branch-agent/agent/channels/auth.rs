use adam::channel::define_channel::{ChannelDefinition, define_channel};
use adam::channel::routes::{get, post};
use branch_agent::browser::{BrowserOperation, public_route};

pub fn __adam_default() -> adam::Export {
    define_channel(ChannelDefinition::<()>::new(vec![
        get("/auth/login", |request, _| async move {
            Ok(public_route(request, BrowserOperation::Login).await)
        }),
        post("/auth/login", |request, _| async move {
            Ok(public_route(request, BrowserOperation::Login).await)
        }),
        get("/auth/callback", |request, _| async move {
            Ok(public_route(request, BrowserOperation::Callback).await)
        }),
        get("/auth/session", |request, _| async move {
            Ok(public_route(request, BrowserOperation::Session).await)
        }),
        post("/auth/logout", |request, _| async move {
            Ok(public_route(request, BrowserOperation::Logout).await)
        }),
        get("/browser/v1/projects", |request, _| async move {
            Ok(branch_agent::browser::delivery_route(request, "projects").await)
        }),
        get("/browser/v1/sessions/:sessionId", |request, _| async move {
            Ok(branch_agent::browser::delivery_route(request, "snapshot").await)
        }),
        post("/browser/v1/sessions/:sessionId", |request, _| async move {
            Ok(branch_agent::browser::delivery_route(request, "context").await)
        }),
        get(
            "/browser/v1/sessions/:sessionId/events",
            |request, _| async move {
                Ok(branch_agent::browser::delivery_route(request, "events").await)
            },
        ),
        post(
            "/browser/v1/sessions/:sessionId/feedback",
            |request, _| async move {
                Ok(branch_agent::browser::delivery_route(request, "feedback").await)
            },
        ),
        post(
            "/browser/v1/sessions/:sessionId/accept",
            |request, _| async move {
                Ok(branch_agent::browser::delivery_route(request, "accept").await)
            },
        ),
        post(
            "/browser/v1/sessions/:sessionId/promote",
            |request, _| async move {
                Ok(branch_agent::browser::delivery_route(request, "promote").await)
            },
        ),
        get("/browser/v1/sessions/:sessionId/sync", |request, _| async move {
            Ok(branch_agent::browser::delivery_route(request, "sync").await)
        }),
        post("/browser/v1/sessions/:sessionId/sync-retry", |request, _| async move {
            Ok(branch_agent::browser::delivery_route(request, "sync-retry").await)
        }),
    ]))
    .into_export()
}
