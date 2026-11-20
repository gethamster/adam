//! End controls use the authenticated HTTP owner and existing SQLite retirement path.
//! These assertions cover Session/hook/stream retirement, not general resource cleanup.

use super::*;

use adam_channel::invocation::{SESSION_OWNER_ATTRIBUTE, invocation_owner_key};
use adam_client::session::{ClientSession, SessionError};
use adam_client::session_controls::{EndOptions, SessionControlError};
use adam_client::types::CreateSessionOptions;
use adam_protocol::ResetSessionResult;
use adam_workflow::{EventData, HookPurpose, WorldError, WorldStore};

fn client(fixture: &Fixture, caller: Option<&str>) -> Client {
    let mut options = ClientOptions::new(&fixture.host);
    options.headers =
        caller.map(|caller| HeadersValue::Static(vec![(HEADER.into(), caller.to_string())]));
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    Client::with_transport(
        options,
        Arc::new(ReqwestTransport::new(http)),
        Arc::new(TokioSleeper),
    )
}

async fn retirements(fixture: &Fixture, id: &str) -> Vec<Value> {
    adam_workflow::load_all_events(fixture.database.as_ref(), id)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|event| match event.data {
            EventData::HookReceived { payload, .. } if payload["kind"] == "reset" => Some(payload),
            _ => None,
        })
        .collect()
}

async fn session_ids(fixture: &Fixture) -> Vec<String> {
    let page = fixture
        .database
        .list_runs(adam_workflow::ListRunsParams {
            workflow_name: Some(adam_protocol::stable_workflow_names::workflow_entry_workflow_id()),
            limit: 16,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        !page.has_more,
        "bounded fixture session inventory must be complete"
    );
    let mut ids: Vec<_> = page.data.into_iter().map(|run| run.run_id).collect();
    ids.sort();
    ids
}

async fn inbox_tokens(fixture: &Fixture, id: &str) -> Vec<String> {
    fixture
        .database
        .list_hooks(id)
        .await
        .unwrap()
        .into_iter()
        .filter(|hook| !hook.disposed && hook.purpose == Some(HookPurpose::SessionInbox))
        .map(|hook| hook.token)
        .collect()
}

async fn ready(fixture: &Fixture, id: &str) {
    let token = adam_protocol::inbox::session_inbox_hook_token(
        &adam_protocol::inbox::session_command_hook_token(id),
    );
    bounded(
        fixture
            .runtime
            .as_ref()
            .unwrap()
            .wait_for_hook(id, Some(&token)),
    )
    .await;
}

#[expect(
    clippy::disallowed_methods,
    reason = "external HTTP test waits for native terminal state, outside workflow bodies"
)]
async fn terminal(fixture: &Fixture, id: &str) {
    bounded(async {
        loop {
            let run = fixture.database.get_run(id).await.unwrap();
            if run.is_terminal() {
                assert_eq!(run.retention, adam_workflow::RunRetention::Default);
                assert!(
                    run.retention_expires_at.is_some(),
                    "authored default retention uses the backend TTL, not permanent retention"
                );
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
}

async fn released(fixture: &Fixture, id: &str, tokens: &[String]) {
    assert!(!tokens.is_empty(), "capture actual native inbox ownership");
    for token in tokens {
        match fixture.database.get_hook_by_token(token).await {
            Ok(owner) => assert_ne!(owner.run_id, id, "retired owner retained {token}"),
            Err(WorldError::HookNotFound(_)) => {}
            Err(error) => panic!("could not establish inbox release: {error}"),
        }
    }
    assert!(inbox_tokens(fixture, id).await.is_empty());
}

async fn owner_is_alice(fixture: &Fixture, id: &str) {
    let run = fixture.database.get_run(id).await.unwrap();
    assert_eq!(run.run_id, id);
    assert_eq!(
        run.attributes.get(SESSION_OWNER_ATTRIBUTE),
        Some(&invocation_owner_key(Some(&actor("alice")))),
        "HTTP creation captured the authenticated owner in actual SQLite metadata"
    );
    assert_eq!(run.retention, adam_workflow::RunRetention::Default);
}

async fn denied_control(session: &ClientSession, legacy: bool, status: u16) {
    let result = if legacy {
        bounded(session.reset(None)).await
    } else {
        bounded(session.end(None)).await
    };
    match result {
        Err(SessionControlError::Client(error)) => assert_eq!(error.status, status),
        Err(error) => panic!("expected HTTP denial, got {error}"),
        Ok(result) => panic!("unauthorized retirement succeeded: {result:?}"),
    }
}

async fn inactive_send(session: &ClientSession) {
    match bounded(session.send(
        UserContent::text("The retired ID must not accept this."),
        SendTurnOptions::default(),
    ))
    .await
    {
        Err(SessionError::Client(error)) => {
            assert_eq!(error.status, 409);
            assert_eq!(error.code.as_deref(), Some("session_not_active"));
        }
        Err(error) => panic!("expected terminal-session refusal, got {error}"),
        Ok(_) => panic!("a pinned retired Session accepted input"),
    }
}

async fn unchanged_after_old_controls(
    fixture: &Fixture,
    old: &ClientSession,
    successor: &ClientSession,
) {
    let sessions_before = session_ids(fixture).await;
    let before = fixture.history(successor.session_id()).await;
    let successor_hooks = inbox_tokens(fixture, successor.session_id()).await;
    assert!(!successor_hooks.is_empty());
    assert_eq!(
        bounded(old.end(None)).await.unwrap(),
        ResetSessionResult::NoActiveSession
    );
    assert_eq!(
        bounded(old.reset(None)).await.unwrap(),
        ResetSessionResult::NoActiveSession
    );
    inactive_send(old).await;
    assert_eq!(
        session_ids(fixture).await,
        sessions_before,
        "old controls cannot create a replacement"
    );
    assert_eq!(fixture.history(successor.session_id()).await, before);
    assert_eq!(
        inbox_tokens(fixture, successor.session_id()).await,
        successor_hooks
    );
    assert!(
        retirements(fixture, successor.session_id())
            .await
            .is_empty()
    );
    assert!(
        !fixture
            .database
            .get_run(successor.session_id())
            .await
            .unwrap()
            .is_terminal()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_requires_the_pinned_http_owner_and_stays_retired_after_sqlite_reopen() {
    let mut fixture = Fixture::start_owned(tempfile::tempdir().unwrap()).await;
    let alice = client(&fixture, Some("alice"));
    // This is an actual authenticated HTTP create, not manually populated owner metadata.
    let old = bounded(alice.sessions.prewarm(CreateSessionOptions::default()))
        .await
        .unwrap();
    let id = old.session_id().to_string();
    ready(&fixture, &id).await;
    owner_is_alice(&fixture, &id).await;
    assert_eq!(session_ids(&fixture).await, vec![id.clone()]);
    let original_state = old.state();
    let tokens = inbox_tokens(&fixture, &id).await;
    assert!(!tokens.is_empty());
    assert!(retirements(&fixture, &id).await.is_empty());
    for (caller, status) in [(Some("bob"), 403), (None, 401), (Some("invalid"), 401)] {
        let other = client(&fixture, caller)
            .sessions
            .attach(id.clone(), None)
            .unwrap();
        for legacy in [false, true] {
            denied_control(&other, legacy, status).await;
        }
        assert!(retirements(&fixture, &id).await.is_empty());
        assert_eq!(inbox_tokens(&fixture, &id).await, tokens);
        assert!(!fixture.database.get_run(&id).await.unwrap().is_terminal());
    }
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);

    assert_eq!(
        bounded(old.end(Some(EndOptions {
            reason: Some("Alice ended this exact conversation.".into()),
            signal: None,
        })))
        .await
        .unwrap(),
        ResetSessionResult::Reset {
            previous_session_id: id.clone()
        }
    );
    // The existing retirement ACK promises address release, separately from terminal output.
    released(&fixture, &id, &tokens).await;
    assert_eq!(old.state(), original_state);
    terminal(&fixture, &id).await;
    let retired = fixture.history(&id).await;
    assert_eq!(matching(&retired, "session.completed").len(), 1);
    assert_eq!(retired.last().unwrap()["type"], "session.completed");
    let commands = retirements(&fixture, &id).await;
    assert_eq!(commands.len(), 1);
    assert_eq!(
        commands[0]["reason"],
        "Alice ended this exact conversation."
    );
    assert_eq!(
        session_ids(&fixture).await,
        vec![id.clone()],
        "end and denied controls cannot create another Session"
    );
    let snapshot = bounded(old.snapshot(None)).await.unwrap();
    assert_eq!(snapshot.session.session_id, id);
    assert_eq!(
        old.state(),
        original_state,
        "snapshot does not retarget a handle"
    );

    // Only this explicit HTTP creation produces B. Operations on old A cannot find or end B.
    let successor = bounded(alice.sessions.prewarm(CreateSessionOptions::default()))
        .await
        .unwrap();
    assert_ne!(successor.session_id(), id);
    ready(&fixture, successor.session_id()).await;
    owner_is_alice(&fixture, successor.session_id()).await;
    unchanged_after_old_controls(&fixture, &old, &successor).await;
    assert_eq!(retirements(&fixture, &id).await, commands);
    assert_eq!(fixture.history(&id).await, retired);
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
    let successor_id = successor.session_id().to_string();
    drop(successor);
    drop(old);
    drop(alice);
    let directory = fixture._directory.take().unwrap();
    fixture.close().await;

    // A fresh Engine/worker/host opens the same on-disk journal; no client snapshot supplies it.
    let fixture = Fixture::start_owned(directory).await;
    let alice = client(&fixture, Some("alice"));
    let old = alice
        .sessions
        .attach(id.clone(), Some(original_state.stream_index))
        .unwrap();
    let successor = alice.sessions.attach(successor_id.clone(), None).unwrap();
    ready(&fixture, &successor_id).await;
    owner_is_alice(&fixture, &id).await;
    assert!(fixture.database.get_run(&id).await.unwrap().is_terminal());
    released(&fixture, &id, &tokens).await;
    unchanged_after_old_controls(&fixture, &old, &successor).await;
    assert_eq!(fixture.history(&id).await, retired);
    assert_eq!(retirements(&fixture, &id).await, commands);
    let bob = client(&fixture, Some("bob"));
    let foreign = bob.sessions.attach(id.clone(), None).unwrap();
    denied_control(&foreign, false, 403).await;
    denied_control(&foreign, true, 403).await;
    assert!(bounded(foreign.snapshot(None)).await.is_err());
    let readable = bounded(old.snapshot(None)).await.unwrap();
    assert_eq!(readable.session.session_id, id);
    assert_eq!(old.state(), original_state);
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);

    // B still accepts an authenticated real turn after all old-ID controls and cold recovery.
    let response = bounded(successor.send(
        UserContent::text("Prepare the separate conversation's change."),
        SendTurnOptions::default(),
    ))
    .await
    .unwrap();
    let result = bounded(response.result::<Value>()).await.unwrap();
    assert_eq!(result.session_id, successor_id);
    assert_eq!(result.input_requests.len(), 1);
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    assert!(retirements(&fixture, &successor_id).await.is_empty());
    assert_eq!(fixture.history(&id).await, retired);
    assert_eq!(
        bounded(successor.reset(None)).await.unwrap(),
        ResetSessionResult::Reset {
            previous_session_id: successor_id.clone()
        },
        "legacy /reset still runs the same retirement path"
    );
    terminal(&fixture, &successor_id).await;
    assert_eq!(retirements(&fixture, &successor_id).await.len(), 1);
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn store_end_retains_its_original_view_and_terminal_stream() {
    let fixture = Fixture::start_owned(tempfile::tempdir().unwrap()).await;
    let page = fixture.store(None);
    bounded(page.send(
        UserContent::text("Prepare an owned change."),
        SendTurnOptions::default(),
    ))
    .await
    .unwrap();
    let before = events(&page);
    let id = page.snapshot().session.unwrap().session_id;
    owner_is_alice(&fixture, &id).await;
    assert!(!page.snapshot().data.messages.is_empty());
    assert_eq!(matching(&before, "input.requested").len(), 1);
    let tokens = inbox_tokens(&fixture, &id).await;
    let models = fixture.observed.models.load(Ordering::SeqCst);
    assert_eq!(models, 1);
    assert_eq!(
        bounded(page.end()).await.unwrap(),
        ResetSessionResult::Reset {
            previous_session_id: id.clone()
        }
    );
    released(&fixture, &id, &tokens).await;
    bounded(async {
        while matching(&events(&page), "session.completed").is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    terminal(&fixture, &id).await;
    let after = events(&page);
    assert_eq!(&after[..before.len()], before.as_slice());
    assert_eq!(matching(&after, "session.completed").len(), 1);
    assert_eq!(page.snapshot().session.unwrap().session_id, id);
    assert!(!page.snapshot().data.messages.is_empty());
    assert_eq!(fixture.history(&id).await, after);
    assert_eq!(retirements(&fixture, &id).await.len(), 1);
    assert_eq!(session_ids(&fixture).await, vec![id.clone()]);
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), models);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    assert_eq!(
        bounded(page.end()).await.unwrap(),
        ResetSessionResult::NoActiveSession
    );
    assert_eq!(page.snapshot().session.unwrap().session_id, id);
    assert_eq!(events(&page), after);
    page.detach();
    drop(page);
    fixture.close().await;
}
