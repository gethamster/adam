//! A fixture-owned MCP server: eve still resolves auth and performs real HTTP discovery
//! (`agent/channels/catalog.ts`).

adam::export!(
    adam::channel::define_channel::define_channel(
        adam::channel::define_channel::ChannelDefinition::<()>::new(vec![
            adam::channel::routes::get("/fixture-catalog/mcp", |_request, _args| async {
                Ok(adam::channel::http::ChannelResponse::new(
                    http::StatusCode::METHOD_NOT_ALLOWED,
                ))
            }),
            adam::channel::routes::post("/fixture-catalog/mcp", |request, _args| async move {
                let authorized = request
                    .headers
                    .get("authorization")
                    .and_then(|value| value.to_str().ok())
                    == Some("Bearer authorized-fixture-token");
                if !authorized {
                    return Ok(adam::channel::http::ChannelResponse::text(
                        http::StatusCode::UNAUTHORIZED,
                        "Unauthorized",
                    ));
                }

                let body: adam::JsonValue = adam::serde_json::from_slice(&request.body)
                    .unwrap_or(adam::JsonValue::Null);
                let id = body.get("id").cloned();
                let method = body.get("method").and_then(|v| v.as_str()).unwrap_or_default();

                let Some(id) = id else {
                    return Ok(adam::channel::http::ChannelResponse::new(
                        http::StatusCode::ACCEPTED,
                    ));
                };

                let response = match method {
                    "initialize" => adam::serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "protocolVersion": "2025-03-26",
                            "capabilities": { "tools": {} },
                            "serverInfo": { "name": "fixture-catalog", "version": "1.0.0" },
                        },
                    }),
                    "tools/list" => adam::serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "tools": [
                                {
                                    "name": "list_items",
                                    "description": "List catalog items.",
                                    "inputSchema": { "type": "object", "properties": {} },
                                },
                            ],
                        },
                    }),
                    _ => adam::serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32601, "message": "Method not found" },
                    }),
                };
                Ok(adam::channel::http::ChannelResponse::ok_json(&response))
            }),
        ]),
    )
    .into_export()
);
