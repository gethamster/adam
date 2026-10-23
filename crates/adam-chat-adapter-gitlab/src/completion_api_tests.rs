use crate::*;
use adam_chat_adapter::{AdapterPostableMessage, ChatAdapter};
use http::Method;
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_json, header, method, path, query_param},
};
fn adapter(server: &MockServer) -> GitLabAdapter {
    GitLabAdapter::new(GitLabAdapterConfig {
        token: "test-token".into(),
        api_url: Some(server.uri() + "/api/v4"),
        user_name: Some("helper".into()),
        bot_user_id: Some(7),
        verification: GitLabWebhookVerification::Secret("hook".into()),
    })
    .unwrap()
}
fn note(id: u64) -> Value {
    json!({"id":id,"body":"text","author":{"id":2,"username":"ada"},"created_at":format!("2026-10-20T00:00:{id:02}Z")})
}
#[tokio::test]
async fn forward_history_selects_first_discussion_notes_and_ascending_rest_page() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/issues/3"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"iid":3})))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/issues/3/discussions/abc123"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"notes":[note(3),{"system":true},note(1),note(2)]})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/issues/3/notes"))
        .and(query_param("sort", "asc"))
        .and(query_param("page", "2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([note(1), note(2)])))
        .expect(1)
        .mount(&server)
        .await;
    let a = adapter(&server);
    let options = GitLabFetchOptions {
        limit: Some(2),
        cursor: Some("2".into()),
        direction: GitLabHistoryDirection::Forward,
    };
    for thread in ["gitlab:42:issue:3:abc123", "gitlab:42:issue:3"] {
        let page = a.fetch_history(thread, options.clone()).await.unwrap();
        assert_eq!(
            page.messages
                .iter()
                .map(|m| m.id.as_str())
                .collect::<Vec<_>>(),
            ["1", "2"]
        );
    }
}
#[tokio::test]
async fn channel_and_list_expose_complete_native_metadata_and_non_note_roots() {
    let server = MockServer::start().await;
    Mock::given(method("GET")).and(path("/api/v4/projects/42")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":42,"path_with_namespace":"group/project","description":"Description","visibility":"private","default_branch":"main","open_issues_count":2,"web_url":"https://gitlab.test/group/project"}))).expect(1).mount(&server).await;
    Mock::given(method("GET")).and(path("/api/v4/projects/42/merge_requests")).and(query_param("per_page","100")).respond_with(ResponseTemplate::new(200).insert_header("x-next-page","2").set_body_json(json!([{"id":600,"iid":3,"description":null,"title":"Review","author":{"id":2,"username":"ada"},"created_at":"2026-10-20T00:00:01Z","updated_at":"2026-10-20T00:00:02Z"}]))).mount(&server).await;
    let a = adapter(&server);
    let info = a.fetch_channel_info("gitlab:42").await.unwrap();
    assert_eq!(info.name, "group/project");
    assert_eq!(info.metadata["defaultBranch"], "main");
    assert_eq!(info.metadata["visibility"], "private");
    assert!(!info.is_dm);
    let page = a
        .list_channel_threads("gitlab:42", None, 200)
        .await
        .unwrap();
    assert_eq!(page.next_cursor.as_deref(), Some("2"));
    assert_eq!(page.threads[0].id, "gitlab:42:mr:3");
    assert_eq!(page.threads[0].root_message.id, "mr-3");
    assert_eq!(page.threads[0].root_message.text, "Review");
    assert_eq!(
        page.threads[0].last_reply_at.unwrap().timestamp(),
        1792454402
    );
    for invalid in ["gitlab:0", "gitlab:42:mr:3", "gitlab:42/../../user"] {
        assert!(a.fetch_channel_info(invalid).await.is_err());
    }
}
#[tokio::test]
async fn public_rest_helper_accepts_query_204_rate_limits_and_fences_foreign_origins() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/pipelines"))
        .and(query_param("ref", "main"))
        .and(header("accept", "application/json"))
        .and(header("authorization", "Bearer test-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([{"id":1}])))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/api/v4/projects/42/hooks/1"))
        .respond_with(ResponseTemplate::new(204))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v4/limited"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("retry-after", "30")
                .set_body_string("private diagnostic test-token"),
        )
        .mount(&server)
        .await;
    let a = adapter(&server);
    assert_eq!(
        a.request_with_query(
            Method::GET,
            "/projects/42/pipelines",
            None,
            &[("ref", "main".into())]
        )
        .await
        .unwrap(),
        json!([{"id":1}])
    );
    assert_eq!(
        a.request(Method::DELETE, "projects/42/hooks/1", None)
            .await
            .unwrap(),
        Value::Null
    );
    let error = a.request(Method::GET, "limited", None).await.unwrap_err();
    assert!(matches!(
        error,
        GitLabError::RateLimited {
            retry_after: Some(30)
        }
    ));
    assert!(!error.to_string().contains("test-token"));
    for path in [
        "https://other.test/api/v4/user",
        "//other.test/user",
        "/api/../user",
        "../user",
    ] {
        assert!(a.request(Method::GET, path, None).await.is_err());
    }
}
#[tokio::test]
async fn uploaded_files_append_ordered_references_after_rich_card_rendering() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/v4/projects/42/uploads"))
        .respond_with(|request: &wiremock::Request| {
            let body = String::from_utf8_lossy(&request.body);
            let name = if body.contains("first.txt") {
                "first"
            } else {
                "second"
            };
            ResponseTemplate::new(201)
                .set_body_json(json!({"markdown":format!("[{name}](/uploads/{name}.txt)")}))
        })
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("POST")).and(path("/api/v4/projects/42/issues/3/discussions/abc123/notes")).and(body_json(json!({"body":"**Report**\n\n👍 ~bug !3\n\n[first](/uploads/first.txt)\n\n[second](/uploads/second.txt)"}))).respond_with(ResponseTemplate::new(201).set_body_json(note(1))).expect(1).mount(&server).await;
    let card = GitLabCard {
        title: Some("Report".into()),
        children: vec![GitLabCardChild::Text {
            content: "{{emoji:thumbs_up}} ~bug !3".into(),
            style: GitLabTextStyle::Normal,
        }],
        ..Default::default()
    };
    let files = ["first.txt", "second.txt"]
        .into_iter()
        .map(|name| GitLabFile {
            filename: name.into(),
            data: b"content".to_vec(),
            mime_type: None,
        })
        .collect();
    adapter(&server)
        .post_with_files(
            "gitlab:42:issue:3:abc123",
            AdapterPostableMessage::markdown(card.render()),
            files,
        )
        .await
        .unwrap();
}
#[test]
fn rich_card_escapes_headers_fields_links_images_tables_and_keeps_text_styles() {
    let card = GitLabCard {
        title: Some("A_[b]".into()),
        subtitle: Some("Sub*title".into()),
        image_url: Some("https://example.test/header image.png".into()),
        children: vec![
            GitLabCardChild::Fields {
                fields: vec![("A_B".into(), "[value]".into())],
            },
            GitLabCardChild::Section {
                children: vec![
                    GitLabCardChild::Text {
                        content: "bold".into(),
                        style: GitLabTextStyle::Bold,
                    },
                    GitLabCardChild::Text {
                        content: "muted".into(),
                        style: GitLabTextStyle::Muted,
                    },
                ],
            },
            GitLabCardChild::Link {
                label: "[Link]".into(),
                url: "https://example.test/a(b)".into(),
            },
            GitLabCardChild::Image {
                alt: "A_B".into(),
                url: "https://example.test/a b.png".into(),
            },
            GitLabCardChild::Divider,
            GitLabCardChild::Actions {
                children: vec![
                    GitLabCardChild::Button {
                        label: "Run".into(),
                    },
                    GitLabCardChild::Link {
                        label: "Open".into(),
                        url: "https://example.test".into(),
                    },
                ],
            },
            GitLabCardChild::Table {
                headers: vec!["A|B".into(), "C".into()],
                rows: vec![vec!["x\ny".into()]],
            },
        ],
    };
    let text = card.render();
    for expected in [
        "**A\\_\\[b\\]**",
        "Sub\\*title",
        "header%20image.png",
        "**A\\_B:** \\[value\\]",
        "**bold**\n_muted_",
        "[\\[Link\\]](https://example.test/a%28b%29)",
        "![A\\_B](https://example.test/a%20b.png)",
        "---",
        "**[Run]** • [Open](https://example.test)",
        "| A\\|B | C |",
        "| x y |",
    ] {
        assert!(text.contains(expected), "{expected}: {text}");
    }
}
#[test]
fn environment_config_supports_signing_secret_fallback_and_rejects_bad_ids() {
    use std::collections::BTreeMap;
    let key = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, [1u8; 32]);
    let mut env = BTreeMap::from([
        ("GITLAB_TOKEN", "token".to_string()),
        ("GITLAB_WEBHOOK_SECRET", "secret".to_string()),
        ("GITLAB_WEBHOOK_SIGNING_TOKEN", format!("whsec_{key}")),
        ("GITLAB_BOT_USERNAME", "helper".into()),
        ("GITLAB_BOT_USER_ID", "7".into()),
    ]);
    let config = GitLabAdapterConfig::from_values(|key| env.get(key).cloned()).unwrap();
    assert_eq!(config.bot_user_id, Some(7));
    let request = adam_channel::http::ChannelRequest::new(
        Method::POST,
        "https://receiver.test/hook".parse().unwrap(),
    )
    .with_header("x-gitlab-token", "secret");
    assert!(config.verification.verify_at(&request, 100));
    let request = request.with_header("webhook-signature", "v1,wrong");
    assert!(!config.verification.verify_at(&request, 100));
    env.insert("GITLAB_BOT_USER_ID", "7oops".into());
    assert!(GitLabAdapterConfig::from_values(|key| env.get(key).cloned()).is_err());
}

#[test]
fn charts_and_text_inputs_fall_back_to_readable_underlying_data() {
    let card = GitLabCard {
        children: vec![
            GitLabCardChild::Chart {
                title: "Traffic".into(),
                chart: GitLabChart::Pie {
                    segments: vec![("A".into(), 2.0), ("B".into(), 1.0)],
                },
            },
            GitLabCardChild::TextInput {
                label: "Reason".into(),
            },
        ],
        ..Default::default()
    };
    assert_eq!(
        card.render(),
        "Traffic\nLabel | Value\n------|------\nA     | 2\nB     | 1\n\nReason"
    );
    let chart = GitLabChart::Series {
        categories: vec!["Mon".into(), "Tue".into()],
        series: vec![GitLabChartSeries {
            name: "Count".into(),
            data: vec![("Mon".into(), 2.0)],
        }],
        x_label: Some("Day".into()),
    };
    assert_eq!(
        GitLabCard {
            children: vec![GitLabCardChild::Chart {
                title: "Usage".into(),
                chart
            }],
            ..Default::default()
        }
        .render(),
        "Usage\nDay | Count\n----|------\nMon | 2\nTue |"
    );
}

#[tokio::test]
async fn native_error_classes_keep_provider_details_and_credentials_redacted() {
    let server = MockServer::start().await;
    for status in [400, 401, 403, 404, 422, 500] {
        Mock::given(method("GET"))
            .and(path(format!("/api/v4/status/{status}")))
            .respond_with(
                ResponseTemplate::new(status)
                    .set_body_json(json!({"message":"private diagnostic test-token"})),
            )
            .mount(&server)
            .await;
    }
    let a = adapter(&server);
    for (status, kind) in [
        (400, GitLabErrorKind::Validation),
        (401, GitLabErrorKind::Authentication),
        (403, GitLabErrorKind::Permission),
        (404, GitLabErrorKind::NotFound),
        (422, GitLabErrorKind::Validation),
        (500, GitLabErrorKind::Network),
    ] {
        let error = a
            .request(Method::GET, &format!("status/{status}"), None)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), kind);
        assert!(!error.to_string().contains("test-token"));
        assert!(!error.to_string().contains("private"));
    }
}

#[tokio::test]
async fn own_award_lookup_follows_twenty_page_cap_and_never_removes_another_user() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/issues/3/notes/1/award_emoji"))
        .respond_with(|request: &wiremock::Request| {
            let page = request
                .url
                .query_pairs()
                .find(|(key, _)| key == "page")
                .unwrap()
                .1
                .parse::<u32>()
                .unwrap();
            ResponseTemplate::new(200)
                .insert_header("x-next-page", (page + 1).to_string())
                .set_body_json(json!([{"id":99,"name":"thumbsup","user":{"id":2}}]))
        })
        .expect(20)
        .mount(&server)
        .await;
    adapter(&server)
        .remove_reaction("gitlab:42:issue:3", "1", "thumbs_up")
        .await
        .unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 20);
}

#[test]
fn common_identity_conversion_and_typing_keep_the_historical_address_shape() {
    let a = GitLabAdapter::new(GitLabAdapterConfig {
        token: "token".into(),
        api_url: None,
        user_name: Some("helper".into()),
        bot_user_id: Some(7),
        verification: GitLabWebhookVerification::Secret("hook".into()),
    })
    .unwrap();
    let parts = a.decode_thread_id("gitlab:42:issue:3:abc123");
    assert_eq!(parts["projectId"], 42);
    assert_eq!(parts["noteableType"], "issue");
    assert_eq!(a.encode_thread_id(&parts), "gitlab:42:issue:3:abc123");
    assert!(a.decode_thread_id("bad").is_empty());
    assert_eq!(a.encode_thread_id(&serde_json::Map::new()), "");
    assert_eq!(
        a.channel_id_from_thread_id("gitlab:42:issue:3"),
        "gitlab:42"
    );
}

#[tokio::test]
async fn discussion_limits_are_not_restricted_by_the_rest_page_size() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/issues/3"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"iid":3})))
        .mount(&server)
        .await;
    let notes=(1..=160).map(|id|json!({"id":id,"body":"note","author":{"id":2,"username":"ada"},"created_at":"2026-10-20T00:00:01Z"})).collect::<Vec<_>>();
    Mock::given(method("GET"))
        .and(path("/api/v4/projects/42/issues/3/discussions/abc123"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"notes":notes})))
        .mount(&server)
        .await;
    let result = adapter(&server)
        .fetch_history(
            "gitlab:42:issue:3:abc123",
            GitLabFetchOptions {
                limit: Some(150),
                cursor: None,
                direction: GitLabHistoryDirection::Forward,
            },
        )
        .await
        .unwrap();
    assert_eq!(result.messages.len(), 150);
    assert_eq!(result.messages[0].id, "1");
    assert_eq!(result.messages[149].id, "150");
}

#[tokio::test]
async fn multipart_upload_rate_limit_preserves_the_shared_rest_classification() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/v4/projects/42/uploads"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("retry-after", "17")
                .set_body_string("private diagnostic test-token"),
        )
        .mount(&server)
        .await;
    let error = adapter(&server)
        .upload_file(
            "gitlab:42:issue:3",
            GitLabFile {
                filename: "note.txt".into(),
                data: vec![1],
                mime_type: None,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        GitLabError::RateLimited {
            retry_after: Some(17)
        }
    ));
    assert!(!error.to_string().contains("test-token"));
}

#[test]
fn gfm_plain_text_keeps_table_columns_and_rows() {
    let a = GitLabAdapter::new(GitLabAdapterConfig {
        token: "token".into(),
        api_url: None,
        user_name: Some("helper".into()),
        bot_user_id: Some(7),
        verification: GitLabWebhookVerification::Secret("hook".into()),
    })
    .unwrap();
    let message=a.parse_message(&json!({"projectId":42,"noteableType":"issue","noteableIid":3,"note":{"id":1,"body":"| A | B |\n| --- | --- |\n| one | two |","author":{"id":2,"username":"ada"}}})).unwrap();
    assert_eq!(message.text, "A\tB\none\ttwo");
}

#[tokio::test]
async fn actual_chat_dispatch_retains_diff_note_metadata_and_resolved_parent_iid() {
    use adam_chat_adapter::{Chat, ChatConfig, Concurrency, MemoryState};
    use std::sync::Arc;
    let server = MockServer::start().await;
    let a = Arc::new(adapter(&server));
    let chat = Chat::new(ChatConfig {
        user_name: "helper".into(),
        adapters: [("gitlab".into(), a.clone() as Arc<dyn ChatAdapter>)].into(),
        state: Arc::new(MemoryState::new()),
        concurrency: Concurrency::Sequential,
    });
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    chat.on_any_new_message({
        let seen = seen.clone();
        move |_, message| {
            let seen = seen.clone();
            async move {
                seen.lock().push(message);
                Ok(())
            }
        }
    });
    a.initialize(chat).await.unwrap();
    let attrs = json!({"id":1,"note":"Diff review","created_at":"2026-10-20T00:00:01Z","updated_at":"2026-10-20T00:00:02Z","system":false,"type":"DiffNote","internal":false,"discussion_id":"abc123","noteable_type":"MergeRequest"});
    let request=adam_channel::http::ChannelRequest::new(Method::POST,"https://receiver.test/hook".parse().unwrap()).with_header("x-gitlab-event","Note Hook").with_header("x-gitlab-token","hook").with_json_body(&json!({"object_kind":"note","project_id":42,"project":{"id":42},"user":{"id":2,"username":"ada"},"object_attributes":attrs,"merge_request":{"iid":3}}));
    assert_eq!(
        a.handle_webhook(request, Default::default())
            .await
            .unwrap()
            .status
            .as_u16(),
        200
    );
    let observed = seen.lock();
    assert_eq!(observed.len(), 1);
    let note = &observed[0].raw["note"];
    for key in [
        "updated_at",
        "system",
        "type",
        "internal",
        "discussion_id",
        "noteable_type",
    ] {
        assert_eq!(note[key], attrs[key], "{key}");
    }
    assert_eq!(note["noteable_iid"], 3);
    assert!(!observed[0].metadata.edited);
}

#[test]
fn opaque_html_keeps_plaintext_content_but_cannot_create_a_mention() {
    let a = GitLabAdapter::new(GitLabAdapterConfig {
        token: "token".into(),
        api_url: None,
        user_name: Some("helper".into()),
        bot_user_id: Some(7),
        verification: GitLabWebhookVerification::Secret("hook".into()),
    })
    .unwrap();
    let body = "<details><summary>Logs</summary>failure text @helper</details>";
    let message=a.parse_message(&json!({"projectId":42,"noteableType":"issue","noteableIid":3,"note":{"id":1,"body":body,"author":{"id":2,"username":"ada"}}})).unwrap();
    assert_eq!(message.text, body);
    assert_eq!(message.is_mention, Some(false));
}

#[tokio::test]
async fn empty_manual_username_is_discovered_without_replacing_explicit_numeric_identity() {
    use adam_chat_adapter::{Chat, ChatConfig, Concurrency};
    use std::sync::Arc;
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v4/user"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"id":99,"username":"detected"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let a = Arc::new(
        GitLabAdapter::new(GitLabAdapterConfig {
            token: "token".into(),
            api_url: Some(server.uri() + "/api/v4"),
            user_name: Some(String::new()),
            bot_user_id: Some(7),
            verification: GitLabWebhookVerification::Secret("hook".into()),
        })
        .unwrap(),
    );
    let chat = Chat::new(ChatConfig {
        user_name: "display".into(),
        adapters: [("gitlab".into(), a.clone() as Arc<dyn ChatAdapter>)].into(),
        state: Arc::new(MemoryState::new()),
        concurrency: Concurrency::Sequential,
    });
    a.initialize(chat).await.unwrap();
    assert_eq!(a.user_name(), "detected");
    assert_eq!(a.bot_user_id(), Some("7"));
}

#[tokio::test]
async fn arbitrary_multipart_rest_calls_share_query_origin_and_status_guards() {
    let server = MockServer::start().await;
    Mock::given(method("PATCH"))
        .and(path("/api/v4/projects/42/packages/generic"))
        .and(query_param("ref", "main"))
        .and(header("authorization", "Bearer test-token"))
        .respond_with(|request: &wiremock::Request| {
            assert!(
                request.headers["content-type"]
                    .to_str()
                    .unwrap()
                    .starts_with("multipart/form-data; boundary=")
            );
            let body = String::from_utf8_lossy(&request.body);
            assert!(body.contains("name=\"label\""));
            assert!(body.contains("archive"));
            assert!(body.contains("filename=\"data.bin\""));
            assert!(body.contains("payload"));
            ResponseTemplate::new(204)
        })
        .expect(1)
        .mount(&server)
        .await;
    let form = GitLabMultipartForm::new().text("label", "archive").part(
        "data",
        GitLabMultipartPart::bytes(b"payload".to_vec()).file_name("data.bin"),
    );
    let a = adapter(&server);
    assert_eq!(
        a.request_multipart(
            Method::PATCH,
            "/projects/42/packages/generic",
            form,
            &[("ref", "main".into())]
        )
        .await
        .unwrap(),
        Value::Null
    );
    assert!(
        a.request_multipart(
            Method::POST,
            "https://other.test/api/v4/upload",
            GitLabMultipartForm::new(),
            &[]
        )
        .await
        .is_err()
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[test]
fn gfm_plain_text_preserves_empty_edge_cells_and_drops_only_entirely_empty_rows() {
    let a = GitLabAdapter::new(GitLabAdapterConfig {
        token: "token".into(),
        api_url: None,
        user_name: Some("helper".into()),
        bot_user_id: Some(7),
        verification: GitLabWebhookVerification::Secret("hook".into()),
    })
    .unwrap();
    for (body, expected) in [
        (
            "| | Label | |\n| --- | --- | --- |\n| | Value | |",
            "\tLabel\t\n\tValue\t",
        ),
        ("| | | |\n| --- | --- | --- |\n| | Value | |", "\tValue\t"),
    ] {
        let message=a.parse_message(&json!({"projectId":42,"noteableType":"issue","noteableIid":3,"note":{"id":1,"body":body,"author":{"id":2,"username":"ada"}}})).unwrap();
        assert_eq!(message.text, expected);
    }
}
