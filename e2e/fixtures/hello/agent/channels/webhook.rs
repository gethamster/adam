//! A user-authored channel with a CORS policy, so the compiled route plan derives an `OPTIONS`
//! preflight entry and the host mounts it. The framework's own `channels/eve` ships CORS off
//! (eve's default), so this is what exercises the preflight half of the route plan.
//!
//! `adam::channel! { .. }` is not in the macro set yet, so the definition is exported through
//! the generic `adam::export!` escape hatch.
adam::export!(
    adam::channel::define_channel::define_channel(
        adam::channel::define_channel::ChannelDefinition::<()>::new(vec![
            adam::channel::routes::get("/hello", |_request, _args| async {
                Ok(adam::channel::http::ChannelResponse::ok_json(
                    &adam::serde_json::json!({ "ok": true, "from": "webhook" }),
                ))
            }),
            adam::channel::routes::post("/hello", |_request, _args| async {
                Ok(adam::channel::http::ChannelResponse::ok_json(
                    &adam::serde_json::json!({ "ok": true, "from": "webhook" }),
                ))
            }),
        ])
        .cors(adam::channel::ChannelCors::Options(
            adam::channel::ChannelCorsOptions {
                origin: Some(adam::channel::CorsOrigin::Any(adam::Star)),
                methods: Some(adam::channel::WildcardOrList::List(vec![
                    "GET".into(),
                    "POST".into(),
                ])),
                allow_headers: Some(adam::channel::WildcardOrList::Wildcard(
                    adam::Star,
                )),
                ..Default::default()
            },
        )),
    )
    .into_export()
);
