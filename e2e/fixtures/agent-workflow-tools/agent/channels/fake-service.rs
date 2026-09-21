//! A fixture-owned HTTP service the requester-auth tool calls
//! (`agent/channels/fake-service.ts`).

adam::export!(
    adam::channel::define_channel::define_channel(
        adam::channel::define_channel::ChannelDefinition::<()>::new(vec![
            adam::channel::routes::get("/fixture-service/:service", |request, args| async move {
                let service = args.params.get("service").map(String::as_str).unwrap_or_default();
                let authorized = request
                    .headers
                    .get("authorization")
                    .and_then(|value| value.to_str().ok())
                    == Some("Bearer authorized-fixture-token");
                if service == "REJECTED" || !authorized {
                    return Ok(adam::channel::http::ChannelResponse::text(
                        http::StatusCode::UNAUTHORIZED,
                        "Unauthorized",
                    ));
                }
                Ok(adam::channel::http::ChannelResponse::text(
                    http::StatusCode::OK,
                    "WORKFLOW-STEP-AUTH:authorized",
                ))
            }),
        ]),
    )
    .into_export()
);
