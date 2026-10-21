//! Eve #4797: step resources close on success and every failure path.
use adam_context::provider::{
    ContextScopeResult, FrameworkContextProvider, ProviderResult, with_context_scope,
};
use adam_context::{ContextContainer, SharedContext, share};
use adam_definitions::{BoxError, BoxFuture};
use std::sync::{Arc, Mutex};

struct Provider {
    name: &'static str,
    log: Arc<Mutex<Vec<String>>>,
    fail_create: bool,
    fail_commit: bool,
    fail_rollback: bool,
}
impl Provider {
    fn new(name: &'static str, log: &Arc<Mutex<Vec<String>>>) -> Self {
        Self {
            name,
            log: log.clone(),
            fail_create: false,
            fail_commit: false,
            fail_rollback: false,
        }
    }
    fn record(&self, stage: &str) {
        self.log
            .lock()
            .unwrap()
            .push(format!("{}:{stage}", self.name));
    }
}
impl FrameworkContextProvider<usize, usize> for Provider {
    fn key_name(&self) -> &str {
        self.name
    }
    fn create<'a>(
        &'a self,
        _ctx: &'a SharedContext,
        _session: &'a usize,
    ) -> BoxFuture<'a, Result<Option<ProviderResult<usize>>, BoxError>> {
        Box::pin(async move {
            self.record("create");
            if self.fail_create {
                Err("create failed".into())
            } else {
                Ok(Some(ProviderResult::created()))
            }
        })
    }
    fn commit<'a>(
        &'a self,
        _ctx: &'a SharedContext,
        session: usize,
    ) -> BoxFuture<'a, Result<usize, BoxError>> {
        Box::pin(async move {
            self.record("commit");
            if self.fail_commit {
                Err("commit failed".into())
            } else {
                Ok(session)
            }
        })
    }
    fn rollback<'a>(
        &'a self,
        _ctx: &'a SharedContext,
        _cause: &'a BoxError,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            self.record("rollback");
            if self.fail_rollback {
                Err("rollback failed".into())
            } else {
                Ok(())
            }
        })
    }
    fn dispose<'a>(&'a self, _ctx: &'a SharedContext) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.record("dispose");
        })
    }
}

#[test]
fn disposes_created_providers_in_reverse_order_after_success_and_failures() {
    for stage in ["success", "callback", "commit", "create", "rollback"] {
        let log = Arc::new(Mutex::new(Vec::new()));
        let first = Provider {
            fail_rollback: stage == "rollback",
            ..Provider::new("first", &log)
        };
        let second = Provider {
            fail_create: stage == "create",
            fail_commit: stage == "commit",
            ..Provider::new("second", &log)
        };
        let providers: Vec<&dyn FrameworkContextProvider<usize, usize>> = vec![&first, &second];
        let callback_fails = stage == "callback" || stage == "rollback";
        let result = futures::executor::block_on(with_context_scope(
            share(ContextContainer::new()),
            0,
            &providers,
            move |session| {
                Box::pin(async move {
                    if callback_fails {
                        Err("callback failed".into())
                    } else {
                        Ok(ContextScopeResult {
                            result: session,
                            session,
                        })
                    }
                })
            },
        ));
        assert_eq!(result.is_ok(), stage == "success", "{stage}");
        let events = log.lock().unwrap().clone();
        let disposed = events
            .iter()
            .filter(|e| e.ends_with(":dispose"))
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(
            disposed,
            if stage == "create" {
                vec!["first:dispose"]
            } else {
                vec!["second:dispose", "first:dispose"]
            },
            "{stage}: {events:?}"
        );
        if stage == "rollback" {
            let error = result.err().unwrap().to_string();
            assert!(
                error.contains("callback failed") && error.contains("rollback failed"),
                "{error}"
            );
        }
        let first_dispose = events.iter().position(|e| e.ends_with(":dispose")).unwrap();
        assert!(
            events[first_dispose..]
                .iter()
                .all(|e| e.ends_with(":dispose")),
            "disposal follows commits/rollbacks: {events:?}"
        );
    }
}
