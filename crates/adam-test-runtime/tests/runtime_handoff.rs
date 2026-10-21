//! A new host fixture must wait for the prior worker's actual callback destruction.
#![allow(clippy::disallowed_methods)]
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_definitions::Export;
use adam_test_runtime::{TestApp, TestRuntime};
use serde_json::Value;
use std::{
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;

struct CallbackLifetime {
    active: Arc<AtomicBool>,
    cleanup_started: Arc<Notify>,
    cleanup_gate: Arc<(Mutex<bool>, Condvar)>,
}
impl Drop for CallbackLifetime {
    fn drop(&mut self) {
        self.cleanup_started.notify_one();
        let (lock, gate) = &*self.cleanup_gate;
        let mut released = lock.lock().unwrap();
        while !*released {
            released = gate.wait(released).unwrap();
        }
        self.active.store(false, Ordering::SeqCst);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn joins_dropped_worker_callbacks_before_compiling_the_next_app() {
    let first = TestRuntime::start(TestApp::named("handoff-first")).await;
    let entered = Arc::new(Notify::new());
    let cleanup_started = Arc::new(Notify::new());
    let cleanup_gate = Arc::new((Mutex::new(false), Condvar::new()));
    let active = Arc::new(AtomicBool::new(false));
    first
        .engine
        .registry()
        .register_fn("workflow//held-fixture", {
            let entered = entered.clone();
            let cleanup_started = cleanup_started.clone();
            let active = active.clone();
            let cleanup_gate = cleanup_gate.clone();
            move |ctx, _| {
                let entered = entered.clone();
                let cleanup_started = cleanup_started.clone();
                let active = active.clone();
                let cleanup_gate = cleanup_gate.clone();
                Box::pin(async move {
                    ctx.step("held-host-callback", Value::Null, move |_, _| {
                        let entered = entered.clone();
                        let cleanup_started = cleanup_started.clone();
                        let active = active.clone();
                        let cleanup_gate = cleanup_gate.clone();
                        async move {
                            active.store(true, Ordering::SeqCst);
                            let _lifetime = CallbackLifetime {
                                active,
                                cleanup_started,
                                cleanup_gate,
                            };
                            entered.notify_one();
                            std::future::pending::<()>().await;
                            Ok(Value::Null)
                        }
                    })
                    .await
                })
            }
        });
    first
        .engine
        .start("workflow//held-fixture", Value::Null, Default::default())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    drop(first);
    tokio::time::timeout(Duration::from_secs(5), cleanup_started.notified())
        .await
        .unwrap();
    // Keep actual callback destruction open until the next compile probes it, or a bounded
    // cleanup interval expires. A correct worker join waits; the old join returns early.
    let (probe_sent, probe_seen) = std::sync::mpsc::channel();
    let cleanup_thread = std::thread::spawn(move || {
        let _ = probe_seen.recv_timeout(Duration::from_millis(200));
        let (lock, gate) = &*cleanup_gate;
        *lock.lock().unwrap() = true;
        gate.notify_one();
    });
    let overlap = Arc::new(AtomicBool::new(false));
    let app = TestApp::named("handoff-next").with_module(ProgrammaticAgentModule::default_export(
        "tools/probe.rs",
        {
            let active = active.clone();
            let overlap = overlap.clone();
            move || {
                overlap.fetch_or(active.load(Ordering::SeqCst), Ordering::SeqCst);
                let _ = probe_sent.send(());
                Ok(Export::Tool(adam_compiler::testing::stub_tool(
                    "Probe fixture lifetime",
                )))
            }
        },
    ));
    let next = TestRuntime::start(app).await;
    cleanup_thread.join().unwrap();
    next.shutdown().await;
    assert!(
        !overlap.load(Ordering::SeqCst),
        "the next compile ran while the previous host callback was still being destroyed"
    );
    assert!(!active.load(Ordering::SeqCst));
}
