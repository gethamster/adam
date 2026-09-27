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
    ]))
    .into_export()
}
