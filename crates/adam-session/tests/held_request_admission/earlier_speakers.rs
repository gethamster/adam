//! Sessions in which an earlier build took other people's texts into the turn that ran go on after
//! an update, also when no position was saved and all of history is replayed. What that build chose
//! stays as it was recorded and gives nobody more rights. From then on each person's messages wait
//! for turns of their own.
use super::*;
use adam_workflow::testing::{ChaosStore, write_earlier_order};
use adam_workflow::{EventData, EventType};

/// The mark of a history in which another speaker's message was kept out of the running turn.
const KEPT_APART: &str = "keepSpeakersApart";

/// Where the earlier build stopped.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Stopped {
    /// The turn with everybody's texts had ended.
    After,
    /// The turn has the rights of the person whose text it took, and waits for an approval.
    Held,
    /// The step that took the texts was not stored as finished.
    Inside,
    /// The last text was not admitted yet, so nothing was chosen.
    Before,
}

pub(super) async fn check(audit: Arc<Audit>, gates: Arc<Gates>) {
    for held in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let recorded = record(&audit, &gates, held, directory.path()).await;
        let stops: &[Stopped] = if held {
            &[Stopped::Held]
        } else {
            &[Stopped::After, Stopped::Inside, Stopped::Before]
        };
        for stopped in stops {
            for saves_position in [false, true] {
                goes_on(&audit, &recorded, *stopped, saves_position).await;
            }
        }
    }
    gates.guard_again.store(false, Ordering::SeqCst);
    gates.block_model.store(false, Ordering::SeqCst);
}

/// One session of the earlier build. Every update takes over a copy of it.
struct Recorded {
    id: String,
    /// The model calls the earlier build made.
    models: usize,
    directory: std::path::PathBuf,
}
impl Recorded {
    /// The database as the build left it when it stopped there.
    fn history(&self, stopped: Stopped) -> std::path::PathBuf {
        self.directory.join(format!("{stopped:?}.sqlite"))
    }
}

async fn record(audit: &Arc<Audit>, gates: &Arc<Gates>, held: bool, directory: &Path) -> Recorded {
    let case = format!("earlier build, held={held}");
    clear(audit);
    audit.models.store(0, Ordering::SeqCst);
    gates.ask.store(false, Ordering::SeqCst);
    gates.block_hook.store(false, Ordering::SeqCst);
    gates.block_model.store(!held, Ordering::SeqCst);
    gates.guard_again.store(held, Ordering::SeqCst);

    let (earlier, world) = without_position(&directory.join("earlier.sqlite")).await;
    write_earlier_order(&earlier.engine);
    let id = earlier.start().await;
    let recorded = Recorded {
        id: id.clone(),
        models: 0,
        directory: directory.to_path_buf(),
    };
    if !held {
        let copies = vec![
            // The first message and the three that follow are admitted.
            ("admitSessionDelivery", 4, recorded.history(Stopped::Before)),
            ("turnStep", 2, recorded.history(Stopped::Inside)),
        ];
        keep_copies(&world, &earlier.store, &id, copies);
    }
    let taken: &[&str] = if held {
        drive(earlier.engine.clone(), id.clone()).await;
        earlier
            .send_as(&id, spoken("bob"), "bob", None, text("Bob asks"))
            .await;
        drive(earlier.engine.clone(), id.clone()).await;
        &["Bob asks"]
    } else {
        let owner = tokio::spawn(drive(earlier.engine.clone(), id.clone()));
        reached(&gates.model_entered).await;
        // The owner's own text comes last: it interrupts the model when the others are read.
        for (auth, source, message) in [
            (spoken("bob"), "bob", "Bob asks"),
            (spoken("carol"), "carol", "Carol asks"),
            (actor("alice"), "alice", "Alice adds"),
        ] {
            earlier
                .send_as(&id, auth, source, None, text(message))
                .await;
        }
        joined(owner).await;
        &["Bob asks", "Carol asks", "Alice adds"]
    };
    assert_eq!(
        *audit.turns.lock().unwrap(),
        [json!(actor("alice"))],
        "{case}: the earlier build ran one turn"
    );
    {
        let requests = audit.requests.lock().unwrap();
        let last = requests.last().unwrap();
        for message in taken {
            assert!(
                last.messages.iter().any(|sent| sent.text.contains(message)),
                "{case}: {message} was taken into it"
            );
        }
    }
    assert!(audit.effects.lock().unwrap().is_empty(), "{case}");
    assert!(!kept_apart(&earlier, &id).await, "{case}");
    assert!(
        earlier
            .store
            .load_session_cursor(&id)
            .await
            .unwrap()
            .is_none(),
        "{case}: no position was saved"
    );
    let ended = if held { Stopped::Held } else { Stopped::After };
    save_copy(&earlier.store, &recorded.history(ended)).await;
    earlier.close().await;
    Recorded {
        models: audit.models.load(Ordering::SeqCst),
        ..recorded
    }
}

async fn goes_on(audit: &Arc<Audit>, recorded: &Recorded, stopped: Stopped, saves_position: bool) {
    let case = format!("{stopped:?} saves_position={saves_position}");
    let held = stopped == Stopped::Held;
    let id = recorded.id.clone();
    let database = recorded
        .directory
        .join(format!("{stopped:?}-{saves_position}.sqlite"));
    std::fs::copy(recorded.history(stopped), &database).unwrap();
    if matches!(stopped, Stopped::Inside | Stopped::Before) {
        release(&database, &id).await;
    }
    clear(audit);
    audit.models.store(recorded.models, Ordering::SeqCst);
    let updated = if saves_position {
        Fixture::open(&database).await
    } else {
        without_position(&database).await.0
    };
    if stopped == Stopped::Before {
        drive(updated.engine.clone(), id.clone()).await;
    }
    updated
        .send_as(
            &id,
            actor("alice"),
            "alice-again",
            None,
            text("Alice asks again"),
        )
        .await;
    if held {
        let approval = DeliverPayload {
            input_responses: Some(vec![InputResponse {
                request_id: last_request(&updated.events(&id).await),
                option_id: Some("approve".into()),
                text: None,
            }]),
            ..Default::default()
        };
        updated
            .send_as(&id, actor("alice"), "approval", None, approval)
            .await;
    }
    updated
        .send_as(
            &id,
            spoken("carol"),
            "carol-again",
            None,
            text("Carol asks again"),
        )
        .await;
    drive(updated.engine.clone(), id.clone()).await;

    let events = updated.events(&id).await;
    assert!(
        !events
            .iter()
            .any(|event| event["type"] == "turn.failed" || event["type"] == "session.failed"),
        "{case}: the session goes on"
    );
    {
        let effects = audit.effects.lock().unwrap();
        let callers: Vec<_> = effects
            .iter()
            .map(|effect| effect["caller"].clone())
            .collect();
        let expected = if held {
            vec![json!(spoken("bob"))]
        } else {
            Vec::new()
        };
        assert_eq!(
            callers, expected,
            "{case}: the turn keeps the rights it had when it was recorded"
        );
    }
    let mut asked = vec![
        (actor("alice"), "Alice asks again"),
        (spoken("carol"), "Carol asks again"),
    ];
    if stopped == Stopped::Before {
        asked.splice(
            0..0,
            [(spoken("bob"), "Bob asks"), (spoken("carol"), "Carol asks")],
        );
    }
    assert_eq!(
        *audit.turns.lock().unwrap(),
        asked
            .iter()
            .map(|(auth, _)| json!(auth))
            .collect::<Vec<_>>(),
        "{case}: every message that was not taken starts one turn as the person who wrote it"
    );
    for (_, message) in asked {
        assert_eq!(
            audit
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|request| request.last_user_message.as_deref() == Some(message))
                .count(),
            1,
            "{case}: {message}"
        );
    }
    assert_eq!(
        kept_apart(&updated, &id).await,
        matches!(stopped, Stopped::Held | Stopped::Before),
        "{case}: only a message that waits for a turn to end leaves a mark"
    );
    updated.close().await;
}

fn clear(audit: &Audit) {
    audit.effects.lock().unwrap().clear();
    audit.policies.lock().unwrap().clear();
    audit.requests.lock().unwrap().clear();
    audit.turns.lock().unwrap().clear();
    *audit.effect_history.lock().unwrap() = None;
}

/// For each `(name, nth, to)`, copies the database to `to` just before the run's `nth` step `name`
/// is stored as finished, which is what a host that stops there leaves behind.
fn keep_copies(
    world: &Arc<ChaosStore>,
    store: &Arc<SqliteStore>,
    id: &str,
    copies: Vec<(&'static str, usize, std::path::PathBuf)>,
) {
    let (next, store, run) = (world.clone(), store.clone(), id.to_owned());
    world.arm_before_event(id, EventType::StepCompleted, move || {
        Box::pin(async move {
            let created: Vec<String> = store
                .list_events(&run, 0, usize::MAX)
                .await
                .unwrap()
                .into_iter()
                .filter_map(|event| match event.data {
                    EventData::StepCreated { step_name, .. } => Some(step_name),
                    _ => None,
                })
                .collect();
            let mut left = Vec::new();
            for (name, nth, to) in copies {
                let reached = created.iter().filter(|step| *step == name).count() == nth
                    && created.last().is_some_and(|step| step == name);
                if reached {
                    save_copy(&store, &to).await;
                } else {
                    left.push((name, nth, to));
                }
            }
            if !left.is_empty() {
                keep_copies(&next, &store, &run, left);
            }
        })
    });
}

/// Nobody runs the copied session any more.
async fn release(path: &Path, id: &str) {
    let store = SqliteStore::open(path).await.unwrap();
    sqlx::query(
        "UPDATE runs SET lease_worker = NULL, lease_expires_at = NULL, lease_generation = NULL WHERE run_id = ?",
    )
    .bind(id)
    .execute(store.pool())
    .await
    .unwrap();
    store.pool().close().await;
}

fn last_request(events: &[Value]) -> String {
    events
        .iter()
        .rfind(|event| event["type"] == "input.requested")
        .unwrap()["data"]["requests"][0]["requestId"]
        .as_str()
        .unwrap()
        .into()
}

async fn kept_apart(fixture: &Fixture, id: &str) -> bool {
    completed_steps(fixture, id)
        .await
        .iter()
        .any(|name| name == KEPT_APART)
}
