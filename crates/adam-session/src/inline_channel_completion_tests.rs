use super::*;

use std::sync::atomic::AtomicUsize;

use adam_channel::define_channel::{
    ChannelContext, ChannelDefinition, ChannelEvents, define_channel,
};
use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_context::channel_completion::channel_event_completion;
use adam_context::keys::{SESSION_KEY, Session};
use adam_context::{scoped, share};
use adam_definitions::Export;
use adam_protocol::{SessionTurn, TurnStartedData};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle;
use adam_runtime::runtime_session::{BundledCompiledArtifacts, with_bundled_compiled_artifacts};
use adam_workflow::{MemoryStore, RunWritable, SharedStore, SqliteStore};

use crate::session::event_sink::{
    NoSessionEventSinkExtensions, SessionEventSinkInput, create_session_event_sink,
};

#[derive(Default)]
struct Observed {
    capability: Mutex<Option<Arc<dyn ChannelEventCompletion>>>,
    lease: Mutex<Option<Arc<dyn ChannelCompletionLease>>>,
    effects: AtomicUsize,
    begin_errors: AtomicUsize,
}

async fn bundle(observed: Arc<Observed>, begin: bool) -> CompiledBundle {
    let events = ChannelEvents::default().turn_started(move |_, channel: ChannelContext<()>, _| {
        let observed = observed.clone();
        async move {
            let completion =
                channel_event_completion(&channel.ctx).expect("actual callback native capability");
            *observed.capability.lock() = Some(completion.clone());
            if begin {
                match completion.begin().await {
                    Ok(lease) => {
                        *observed.lease.lock() = Some(lease);
                        observed.effects.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(_) => {
                        observed.begin_errors.fetch_add(1, Ordering::SeqCst);
                    }
                }
            }
            Ok(())
        }
    });
    let channel = define_channel(
        ChannelDefinition::<()>::new(vec![adam_channel::routes::get("/checkout", |_, _| async {
            Ok(adam_channel::http::ChannelResponse::ok_json(
                &serde_json::json!({}),
            ))
        })])
        .kind_hint("github")
        .events(events),
    );
    let framework = adam_tools::framework::framework_registry(".rs", &|slot| {
        slot.strip_prefix("channels/").map(|name| {
            Export::Channel(define_channel(ChannelDefinition::<()>::new(vec![
                adam_channel::routes::get(format!("/{name}"), |_, _| async {
                    Ok(adam_channel::http::ChannelResponse::ok_json(
                        &serde_json::json!({}),
                    ))
                }),
            ])))
        })
    })
    .unwrap();
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input.modules.push(ProgrammaticAgentModule::default_export(
        "channels/checkout.rs",
        move || Ok(Export::Channel(channel.clone())),
    ));
    let compiled = compile_from_memory(&framework, &BuiltInModelCatalog::new(), input).unwrap();
    let key = format!("native-channel-{}", hex::encode(rand::random::<[u8; 16]>()));
    with_bundled_compiled_artifacts(
        BundledCompiledArtifacts {
            manifest: Arc::new(compiled.manifest),
            metadata: None,
            module_map: Arc::new(compiled.module_map),
        },
        Some(&key),
        async {
            get_compiled_runtime_agent_bundle(&RuntimeCompiledArtifactsSource::bundled(), None)
                .await
                .unwrap()
        },
    )
    .await
}

fn log(store: SharedStore, run: &str) -> CompletionLog {
    CompletionLog {
        native: None,
        writable: RunWritable::new(store, run.into(), Some(super::super::NAMESPACE)),
    }
}

fn context(bundle: CompiledBundle, log: CompletionLog) -> (SharedContext, ChannelAdapter) {
    let adapter = bundle
        .node
        .channels
        .iter()
        .find(|channel| channel.name == "checkout")
        .unwrap()
        .adapter
        .clone()
        .unwrap();
    let run = log.writable.run_id().to_string();
    let mut context = ContextContainer::new();
    context.set(&SESSION_ID_KEY, run.clone());
    context.set_virtual_context(
        &SESSION_KEY,
        Session {
            session_id: run,
            auth: Default::default(),
            parent: None,
            turn: SessionTurn {
                id: "turn-native".into(),
                sequence: 7,
            },
        },
    );
    context.set(&BUNDLE_KEY, bundle);
    context.set(&CHANNEL_KEY, adapter.clone());
    let context = share(context);
    install_log(&context, log);
    (context, adapter)
}

fn event() -> StreamEventBody {
    StreamEventBody::TurnStarted(TurnStartedData {
        sequence: 7,
        turn_id: "turn-native".into(),
        trace: None,
    })
}

async fn emit(context: &SharedContext, adapter: &ChannelAdapter, store: SharedStore) {
    let bundle = context.lock().get(&BUNDLE_KEY).unwrap().clone();
    let run = context.lock().get(&SESSION_ID_KEY).unwrap().clone();
    let sink = create_session_event_sink(SessionEventSinkInput {
        adapter: adapter.clone(),
        ctx: context.clone(),
        agent_id: "native-channel-agent".into(),
        agent_name: None,
        hook_registry: Arc::new(bundle.node.hook_registry.clone()),
        session_writable: RunWritable::new(store, run.clone(), None),
        session_id: run,
        extensions: Arc::new(NoSessionEventSinkExtensions),
        is_first_turn: false,
    });
    scoped(context.clone(), (sink.handle_event)(event(), None))
        .await
        .unwrap();
}

#[tokio::test]
async fn actual_channel_event_begin_is_private_durable_and_cold_admission_needs_exact_ack() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("channel.sqlite");
    let store: SharedStore = Arc::new(SqliteStore::open(&path).await.unwrap());
    let log = log(store.clone(), "cold-session");
    let observed = Arc::new(Observed::default());
    let (context, adapter) = context(bundle(observed.clone(), true).await, log.clone());
    assert!(channel_event_completion(&context).is_none());
    emit(&context, &adapter, store.clone()).await;
    assert_eq!(observed.effects.load(Ordering::SeqCst), 1);
    assert_eq!(log.writable.tail_index().await.unwrap(), 0);
    let capability = observed.capability.lock().take().unwrap();
    assert!(
        capability.begin().await.is_err(),
        "settled callback never begins another operation"
    );
    let page = RunWritable::new(store.clone(), "cold-session".into(), None)
        .read_chunks(0, 20)
        .await
        .unwrap();
    let public = String::from_utf8(page.chunks.concat()).unwrap();
    for marker in [
        super::super::NAMESPACE,
        "channel.begin",
        "lease_id",
        "invocation_id",
        "channels/checkout.rs",
    ] {
        assert!(
            !public.contains(marker),
            "private metadata entered public stream"
        );
    }
    let lease = observed.lease.lock().take().unwrap();
    assert_eq!(lease.owner_id(), capability.owner_id());
    assert!(!public.contains(lease.id()));
    drop(context);
    drop(adapter);
    // Fresh process has no mounted channel, runtime bundle, callback, or native capability.
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "inline_completion::channel::tests::cold_channel_reentry_probe",
            "--nocapture",
        ])
        .env("ADAM_CHANNEL_COMPLETION_PROBE_DB", &path)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "cold channel probe failed: {} {}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
    assert!(String::from_utf8_lossy(&result.stdout).contains("1 passed"));
    super::super::tests::probe(&path, true, false);
    super::super::tests::probe(&path, true, true);
    lease.acknowledge().await.unwrap();
    lease.acknowledge().await.unwrap();
    assert_eq!(log.writable.tail_index().await.unwrap(), 1);
    super::super::tests::probe(&path, false, false);
    super::super::tests::probe(&path, false, true);
}

#[tokio::test]
async fn noop_settled_wrong_owner_and_cold_context_cannot_begin_effects() {
    let store: SharedStore = Arc::new(MemoryStore::new());
    let log = log(store.clone(), "noop-session");
    let observed = Arc::new(Observed::default());
    let (context, adapter) = context(bundle(observed.clone(), false).await, log.clone());
    emit(&context, &adapter, store).await;
    assert_eq!(log.writable.tail_index().await.unwrap(), -1);
    let settled = observed.capability.lock().take().unwrap();
    assert!(settled.begin().await.is_err());
    assert_eq!(observed.effects.load(Ordering::SeqCst), 0);
    let (capability, lifetime) = EventCompletion::create(&context, &adapter, &event()).unwrap();
    context.lock().set(&SESSION_ID_KEY, "wrong-session".into());
    assert!(capability.begin().await.is_err());
    drop(lifetime);
    context.lock().set(&SESSION_ID_KEY, "noop-session".into());
    let (capability, lifetime) = EventCompletion::create(&context, &adapter, &event()).unwrap();
    let replacement = bundle(Arc::new(Observed::default()), false).await;
    context.lock().set(&BUNDLE_KEY, replacement);
    assert!(capability.begin().await.is_err());
    drop(lifetime);
    assert_eq!(log.writable.tail_index().await.unwrap(), -1);
    let serialized = adam_context::serialize_context(&context.lock()).unwrap();
    assert!(!serialized.contains_key(CHANNEL_COMPLETION_LOG.name()));
    let forged = serde_json::json!({ (CHANNEL_COMPLETION_LOG.name()): {"trusted":true} })
        .as_object()
        .unwrap()
        .clone();
    assert!(adam_context::deserialize_context(forged).await.is_err());
    let empty = share(ContextContainer::new());
    assert!(channel_event_completion(&empty).is_none());
    assert!(EventCompletion::create(&empty, &adapter, &event()).is_none());
}

#[tokio::test]
async fn failed_and_uncertain_channel_append_never_authorize_resource_effects() {
    use adam_workflow::testing::RandomChaosStore;
    let mut before = 0;
    let mut after = 0;
    for seed in 1..=8 {
        let inner: SharedStore = Arc::new(MemoryStore::new());
        let fault: SharedStore = Arc::new(RandomChaosStore::new(inner.clone(), seed, 1000));
        let observed = Arc::new(Observed::default());
        let (context, adapter) = context(
            bundle(observed.clone(), true).await,
            log(fault, "fault-session"),
        );
        emit(&context, &adapter, inner.clone()).await;
        assert_eq!(observed.effects.load(Ordering::SeqCst), 0);
        assert_eq!(observed.begin_errors.load(Ordering::SeqCst), 1);
        let actual = log(inner, "fault-session");
        if actual.writable.tail_index().await.unwrap() == -1 {
            before += 1;
            actual.check_admission().await.unwrap();
        } else {
            after += 1;
            assert!(
                actual
                    .check_admission()
                    .await
                    .unwrap_err()
                    .is_boundary_hook()
            );
        }
    }
    assert!(
        before > 0 && after > 0,
        "fixed seeds must cover both store commit dispositions"
    );
}

#[tokio::test]
async fn callback_settling_while_append_waits_leaves_pending_and_grants_no_lease() {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SqliteStore::open(directory.path().join("raced.sqlite"))
            .await
            .unwrap(),
    );
    let log = log(store.clone(), "raced-session");
    let observed = Arc::new(Observed::default());
    let (context, adapter) = context(bundle(observed, false).await, log.clone());
    let (capability, lifetime) = EventCompletion::create(&context, &adapter, &event()).unwrap();
    let transaction = store.pool().begin_with("BEGIN IMMEDIATE").await.unwrap();
    let begin = capability.begin();
    futures::pin_mut!(begin);
    assert!(futures::poll!(begin.as_mut()).is_pending());
    assert!(capability.attempted.load(Ordering::Acquire));
    drop(lifetime);
    transaction.commit().await.unwrap();
    assert!(begin.await.is_err());
    assert_eq!(log.writable.tail_index().await.unwrap(), 0);
    assert!(log.check_admission().await.unwrap_err().is_boundary_hook());
}

#[tokio::test]
async fn channel_acknowledgement_requires_every_original_field_and_closed_record_kind() {
    let observed = Arc::new(Observed::default());
    let bundle = bundle(observed, false).await;
    for field in [
        "session",
        "node",
        "source",
        "native_kind",
        "adapter_kind",
        "event",
        "invocation",
        "lease",
        "tool_variant",
    ] {
        let log = log(Arc::new(MemoryStore::new()), "binding-session");
        let (context, adapter) = context(bundle.clone(), log.clone());
        let (capability, _lifetime) =
            EventCompletion::create(&context, &adapter, &event()).unwrap();
        log.append(Record::ChannelBegin {
            binding: capability.binding.clone(),
        })
        .await
        .unwrap();
        let mut foreign = capability.binding.clone();
        match field {
            "session" => foreign.session_id = "foreign".into(),
            "node" => foreign.node_id = "foreign".into(),
            "source" => foreign.source.export_name = Some("foreign".into()),
            "native_kind" => foreign.native_kind = "foreign".into(),
            "adapter_kind" => foreign.adapter_kind = "foreign".into(),
            "event" => {
                foreign.event = ChannelEventIdentity::TurnStarted {
                    turn_id: "foreign".into(),
                    sequence: 7,
                }
            }
            "invocation" => foreign.invocation_id = "foreign".into(),
            "lease" => foreign.lease_id = "foreign".into(),
            "tool_variant" => {}
            _ => unreachable!(),
        }
        if field == "tool_variant" {
            log.append(Record::Acknowledge {
                binding: super::super::Binding {
                    lease_id: foreign.lease_id,
                    run_id: foreign.run_id,
                    session_id: foreign.session_id,
                    node_id: foreign.node_id,
                    source: foreign.source,
                    tool_name: "synthetic-tool".into(),
                    tool_call_id: "synthetic-call".into(),
                },
            })
            .await
            .unwrap();
        } else {
            log.append(Record::ChannelAcknowledge { binding: foreign })
                .await
                .unwrap();
        }
        assert_eq!(
            log.check_admission().await.unwrap_err().to_string(),
            super::super::INVALID_MESSAGE,
            "{field}"
        );
    }
}

#[tokio::test]
#[ignore = "launched in a fresh process by actual durable channel fixture"]
async fn cold_channel_reentry_probe() {
    let path = std::env::var("ADAM_CHANNEL_COMPLETION_PROBE_DB").expect("fixture SQLite path");
    let store: SharedStore = Arc::new(SqliteStore::open(path).await.unwrap());
    let observed = Arc::new(Observed::default());
    let (context, adapter) = context(
        bundle(observed.clone(), true).await,
        log(store.clone(), "cold-session"),
    );
    emit(&context, &adapter, store).await;
    assert_eq!(
        observed.effects.load(Ordering::SeqCst),
        0,
        "prior pending must block channel effects before model admission"
    );
    assert_eq!(observed.begin_errors.load(Ordering::SeqCst), 1);
    assert!(observed.lease.lock().is_none());
}

#[tokio::test]
async fn native_owner_partition_is_stable_per_source_and_changes_with_bundle_generation() {
    let original_bundle = bundle(Arc::new(Observed::default()), false).await;
    let (ctx, adapter) = context(
        original_bundle.clone(),
        log(Arc::new(MemoryStore::new()), "owner-session"),
    );
    let (first, _first_lifetime) = EventCompletion::create(&ctx, &adapter, &event()).unwrap();
    let (second, _second_lifetime) = EventCompletion::create(&ctx, &adapter, &event()).unwrap();
    assert_eq!(first.owner_id(), second.owner_id());
    assert_ne!(first.binding.lease_id, second.binding.lease_id);
    let lease = first.begin().await.unwrap();
    assert_eq!(lease.owner_id(), first.owner_id());
    let replacement = bundle(Arc::new(Observed::default()), false).await;
    let (other, adapter) = context(
        replacement,
        log(Arc::new(MemoryStore::new()), "owner-session"),
    );
    let (third, _lifetime) = EventCompletion::create(&other, &adapter, &event()).unwrap();
    assert_ne!(first.owner_id(), third.owner_id());
    lease.acknowledge().await.unwrap();
}

#[tokio::test]
async fn failed_channel_ack_keeps_run_pending_and_prevents_another_event_begin() {
    let log = log(Arc::new(MemoryStore::new()), "ack-failure-session");
    let (ctx, adapter) = context(
        bundle(Arc::new(Observed::default()), false).await,
        log.clone(),
    );
    let (first, _lifetime) = EventCompletion::create(&ctx, &adapter, &event()).unwrap();
    let lease = first.begin().await.unwrap();
    log.writable.close().await.unwrap();
    assert!(lease.acknowledge().await.is_err());
    assert!(log.check_admission().await.unwrap_err().is_boundary_hook());
    let (next, _lifetime) = EventCompletion::create(&ctx, &adapter, &event()).unwrap();
    assert!(next.begin().await.is_err());
    assert_eq!(log.writable.tail_index().await.unwrap(), 0);
}

#[tokio::test]
async fn concurrent_channel_begins_serialize_admission_before_either_can_have_effects() {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SqliteStore::open(directory.path().join("concurrent.sqlite"))
            .await
            .unwrap(),
    );
    let log = log(store.clone(), "concurrent-channel");
    let (ctx, adapter) = context(
        bundle(Arc::new(Observed::default()), false).await,
        log.clone(),
    );
    let (first, _first_lifetime) = EventCompletion::create(&ctx, &adapter, &event()).unwrap();
    let (second, _second_lifetime) = EventCompletion::create(&ctx, &adapter, &event()).unwrap();
    let writer = store.pool().begin_with("BEGIN IMMEDIATE").await.unwrap();
    let first_begin = first.begin();
    futures::pin_mut!(first_begin);
    let second_begin = second.begin();
    futures::pin_mut!(second_begin);
    assert!(futures::poll!(first_begin.as_mut()).is_pending());
    assert!(first.admission.try_lock().is_err());
    assert!(futures::poll!(second_begin.as_mut()).is_pending());
    writer.commit().await.unwrap();
    let (first, second) = tokio::join!(first_begin, second_begin);
    let lease = first.expect("first native admission gets exact effect lease");
    assert!(
        second.is_err(),
        "second callback must see prior pending before effects"
    );
    assert_eq!(log.writable.tail_index().await.unwrap(), 0);
    lease.acknowledge().await.unwrap();
}
