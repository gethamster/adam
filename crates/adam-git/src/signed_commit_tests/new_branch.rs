use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[tokio::test]
async fn private_new_branch_records_intent_before_ref_and_signed_commit_without_local_writes() {
    let fixture = Fixture::new();
    git_local(&fixture.repo, &["switch", "-c", "topic/new"]);
    let server = MockServer::start().await;
    let old = fixture.old.clone();
    Mock::given(method("GET"))
        .respond_with(move |request: &wiremock::Request| {
            if request.url.path().ends_with("heads%2Ftopic%2Fnew") {
                ResponseTemplate::new(404)
            } else {
                assert!(request.url.path().ends_with("heads%2Fmain"));
                ResponseTemplate::new(200).set_body_json(json!({"object":{"sha":old}}))
            }
        })
        .expect(2)
        .mount(&server)
        .await;
    let dispatched = Arc::new(AtomicBool::new(false));
    let observed = dispatched.clone();
    let old = fixture.old.clone();
    let accepted = fixture.accepted.clone();
    Mock::given(method("POST"))
        .respond_with(move |request: &wiremock::Request| {
            assert!(
                observed.load(Ordering::SeqCst),
                "durable intent must precede the first effect"
            );
            assert_eq!(
                request.headers.get("authorization").unwrap(),
                "Bearer fixture-host-token-never-in-sandbox"
            );
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            if request.url.path().ends_with("/git/refs") {
                assert_eq!(body, json!({"ref":"refs/heads/topic/new","sha":old}));
                ResponseTemplate::new(201).set_body_json(
                    json!({"ref":"refs/heads/topic/new","object":{"type":"commit","sha":old}}),
                )
            } else {
                assert_eq!(request.url.path(), "/graphql");
                let input = &body["variables"]["input"];
                assert_eq!(input["branch"]["branchName"], "topic/new");
                assert_eq!(input["branch"]["repositoryNameWithOwner"], "acme/widgets");
                assert_eq!(input["expectedHeadOid"], old);
                ResponseTemplate::new(200).set_body_json(
                    json!({"data":{"createCommitOnBranch":{"commit":{"oid":accepted}}}}),
                )
            }
        })
        .expect(2)
        .mount(&server)
        .await;
    let mut options = fixture.options(&server);
    options.input.branch = "topic/new".into();
    options.input.base = Some("main".into());
    let index = fixture.index();
    let dispatches = AtomicUsize::new(0);
    let result = publish_private_snapshot(fixture.sandbox.as_ref(), &options, || async {
        assert_eq!(dispatches.fetch_add(1, Ordering::SeqCst), 0);
        dispatched.store(true, Ordering::SeqCst);
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(result, fixture.accepted);
    assert_eq!(fixture.head(), fixture.old);
    assert_eq!(fixture.index(), index);
    assert_eq!(
        git_local(&fixture.repo, &["symbolic-ref", "HEAD"]),
        "refs/heads/topic/new"
    );
    assert_eq!(dispatches.load(Ordering::SeqCst), 1);
    assert!(
        fixture
            .sandbox
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|call| call.env.values().all(|v| !v.contains("fixture-host-token")))
    );
}

#[tokio::test]
async fn private_new_branch_refusals_never_publish_commit_or_change_local_metadata() {
    for mode in [
        "no-base",
        "exists",
        "missing-base",
        "drift",
        "intent",
        "race",
        "lost-response",
        "wrong-ref",
        "wrong-sha",
        "wrong-type",
        "missing-object",
        "rejected-token",
    ] {
        let fixture = Fixture::new();
        git_local(&fixture.repo, &["switch", "-c", "topic/new"]);
        let server = MockServer::start().await;
        let old = fixture.old.clone();
        Mock::given(method("GET")).respond_with(move |request: &wiremock::Request| {
            if request.url.path().ends_with("heads%2Ftopic%2Fnew") {
                if mode == "exists" { ResponseTemplate::new(200).set_body_json(json!({"object":{"sha":old}})) }
                else { ResponseTemplate::new(404) }
            } else {
                assert!(request.url.path().ends_with("heads%2Fmain"));
                if mode == "missing-base" { ResponseTemplate::new(404) }
                else { ResponseTemplate::new(200).set_body_json(json!({"object":{"sha":if mode == "drift" { "f".repeat(40) } else { old.clone() }}})) }
            }
        }).mount(&server).await;
        let old = fixture.old.clone();
        Mock::given(method("POST")).respond_with(move |request: &wiremock::Request| {
            assert!(request.url.path().ends_with("/git/refs"), "no signed commit may follow uncertain branch creation: {mode}");
            match mode {
                "race" => ResponseTemplate::new(422),
                "lost-response" => ResponseTemplate::new(201).set_body_string("truncated acknowledgment"),
                "rejected-token" => ResponseTemplate::new(401),
                _ => ResponseTemplate::new(201).set_body_json(json!({
                    "ref":if mode == "wrong-ref" {"refs/heads/other"} else {"refs/heads/topic/new"},
                    "object":if mode == "missing-object" {json!(null)} else {json!({"type":if mode == "wrong-type" {"tag"} else {"commit"},"sha":if mode == "wrong-sha" {"e".repeat(40)} else {old.clone()}})}
                })),
            }
        }).mount(&server).await;
        let mut options = fixture.options(&server);
        options.input.branch = "topic/new".into();
        options.input.base = (mode != "no-base").then(|| "main".into());
        let index = fixture.index();
        let dispatches = AtomicUsize::new(0);
        let result = publish_private_snapshot(fixture.sandbox.as_ref(), &options, || async {
            dispatches.fetch_add(1, Ordering::SeqCst);
            if mode == "intent" {
                Err("intent could not be recorded".into())
            } else {
                Ok(())
            }
        })
        .await;
        assert!(result.is_err(), "{mode}");
        assert_eq!(fixture.head(), fixture.old, "{mode}");
        assert_eq!(fixture.index(), index, "{mode}");
        let requests = server.received_requests().await.unwrap();
        let posts = requests
            .iter()
            .filter(|r| r.method.as_str() == "POST")
            .count();
        let before_intent = matches!(mode, "no-base" | "exists" | "missing-base" | "drift");
        assert_eq!(
            dispatches.load(Ordering::SeqCst),
            usize::from(!before_intent),
            "{mode}"
        );
        assert_eq!(
            posts,
            usize::from(!before_intent && mode != "intent"),
            "{mode}"
        );
    }
}

#[tokio::test]
async fn private_new_branch_uncertain_commit_preserves_source_after_ref_creation() {
    for lost in [false, true] {
        let fixture = Fixture::new();
        let server = MockServer::start().await;
        let old = fixture.old.clone();
        Mock::given(method("GET"))
            .respond_with(move |request: &wiremock::Request| {
                if request.url.path().ends_with("heads%2Ftopic%2Fnew") {
                    ResponseTemplate::new(404)
                } else {
                    assert!(request.url.path().ends_with("heads%2Fmain"));
                    ResponseTemplate::new(200).set_body_json(json!({"object":{"sha":old}}))
                }
            })
            .expect(2)
            .mount(&server)
            .await;
        let old = fixture.old.clone();
        Mock::given(method("POST"))
            .respond_with(move |request: &wiremock::Request| {
                if request.url.path().ends_with("/git/refs") {
                    ResponseTemplate::new(201).set_body_json(
                        json!({"ref":"refs/heads/topic/new","object":{"type":"commit","sha":old}}),
                    )
                } else {
                    assert_eq!(request.url.path(), "/graphql");
                    if lost {
                        ResponseTemplate::new(200)
                            .set_body_string("truncated commit acknowledgment")
                    } else {
                        ResponseTemplate::new(200)
                            .set_body_json(json!({"errors":[{"message":"remote branch changed"}]}))
                    }
                }
            })
            .expect(2)
            .mount(&server)
            .await;
        let mut options = fixture.options(&server);
        options.input.branch = "topic/new".into();
        options.input.base = Some("main".into());
        let index = fixture.index();
        let dispatches = AtomicUsize::new(0);
        let result = publish_private_snapshot(fixture.sandbox.as_ref(), &options, || async {
            assert_eq!(dispatches.fetch_add(1, Ordering::SeqCst), 0);
            Ok(())
        })
        .await
        .unwrap_err();
        assert!(result.to_string().contains("may already have published"));
        assert_eq!(dispatches.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.head(), fixture.old);
        assert_eq!(fixture.index(), index);
    }
}
