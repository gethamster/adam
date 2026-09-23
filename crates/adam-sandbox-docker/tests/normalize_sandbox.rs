//! 1:1 port of eve's `packages/eve/test/normalize-sandbox.test.ts` (`normalizeSandboxDefinition`),
//! against adam's authored-definition normalizer [`define_sandbox`]. It lives in the Docker
//! backend crate because eve's cases pass a real `docker()` factory result.
//!
//! Adapted: "accepts the vercel factory result" asserts adam carries no `vercel` backend
//! (PARITY.md, **adapted**). Not ported, because the input is unrepresentable in Rust's typed
//! `DefineSandboxInput` / `SandboxBackend` trait: "rejects non-function revalidationKey
//! values", "rejects legacy cacheKey values", "rejects a non-object backend value", "rejects a
//! backend without a create function", "rejects a backend whose prewarm is not a function",
//! "rejects a definition with the now-removed `adapter` key", "rejects a non-string
//! description".

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendPrewarmInput,
    SandboxBackendPrewarmResult, SandboxBackendSource, SandboxBootstrapFn, SandboxDefinition,
    SandboxOnSessionFn, SandboxRevalidationKeyFn,
};
use adam_definitions::{BoxError, BoxFuture};
use adam_sandbox::backend_registry::find_backend;
use adam_sandbox::definition::{DefineSandboxInput, define_sandbox};
use adam_sandbox_docker::{DockerSandboxCreateOptions, docker};

struct CustomBackend(&'static str);

impl SandboxBackend for CustomBackend {
    fn name(&self) -> &str {
        self.0
    }
    fn create(
        &self,
        _input: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        Box::pin(async { Err("not used".into()) })
    }
    fn prewarm(
        &self,
        _input: SandboxBackendPrewarmInput,
    ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
        Box::pin(async { Err("not used".into()) })
    }
}

fn normalize(input: DefineSandboxInput) -> adam_definitions::sandbox::OwnSandboxDefinition {
    match define_sandbox(input).expect("definition normalizes") {
        SandboxDefinition::Own(own) => own,
        SandboxDefinition::Parent(_) => panic!("expected an owned definition"),
    }
}

fn backend_name(own: &adam_definitions::sandbox::OwnSandboxDefinition) -> String {
    match own.backend.as_ref().expect("backend set") {
        SandboxBackendSource::Value(backend) => backend.name().to_string(),
        SandboxBackendSource::Factory(_) => panic!("factories are normalized to values"),
    }
}

fn value(backend: Arc<dyn SandboxBackend>) -> Option<SandboxBackendSource> {
    Some(SandboxBackendSource::Value(backend))
}

fn bootstrap() -> SandboxBootstrapFn {
    Arc::new(|_| Box::pin(async { Ok(()) }))
}

fn revalidation_key(key: &'static str) -> SandboxRevalidationKeyFn {
    Arc::new(move || Ok(key.to_string()))
}

#[test]
fn accepts_an_empty_definition() {
    let own = normalize(DefineSandboxInput::default());
    assert!(own.backend.is_none());
    assert!(own.description.is_none());
    assert!(own.bootstrap.is_none());
    assert!(own.on_session.is_none());
    assert!(own.revalidation_key.is_none());
}

#[test]
fn accepts_a_definition_that_names_a_backend_factory_result() {
    let own = normalize(DefineSandboxInput {
        backend: value(docker(DockerSandboxCreateOptions::default())),
        ..Default::default()
    });
    assert_eq!(backend_name(&own), "docker");
}

/// adam carries no `vercel` backend (adapted); the registry knows `docker` but not `vercel`.
#[test]
fn accepts_the_vercel_factory_result() {
    let _link = docker(DockerSandboxCreateOptions::default());
    assert!(find_backend("vercel").is_none());
    assert!(find_backend("docker").is_some());
}

#[test]
fn accepts_a_custom_inline_backend() {
    let own = normalize(DefineSandboxInput {
        backend: value(Arc::new(CustomBackend("custom"))),
        ..Default::default()
    });
    assert_eq!(backend_name(&own), "custom");
}

#[test]
fn accepts_bootstrap_on_session_and_description_fields() {
    let bootstrap = bootstrap();
    let on_session: SandboxOnSessionFn = Arc::new(|_| Box::pin(async { Ok(()) }));
    let own = normalize(DefineSandboxInput {
        backend: value(docker(DockerSandboxCreateOptions::default())),
        bootstrap: Some(bootstrap.clone()),
        description: Some("A test sandbox.".into()),
        on_session: Some(on_session.clone()),
        ..Default::default()
    });
    assert_eq!(own.description.as_deref(), Some("A test sandbox."));
    assert!(Arc::ptr_eq(own.bootstrap.as_ref().unwrap(), &bootstrap));
    assert!(own.revalidation_key.is_none());
    assert!(Arc::ptr_eq(own.on_session.as_ref().unwrap(), &on_session));
}

#[test]
fn accepts_bootstrap_with_a_revalidation_key() {
    let bootstrap = bootstrap();
    let revalidation_key = revalidation_key("test-bootstrap");
    let own = normalize(DefineSandboxInput {
        bootstrap: Some(bootstrap.clone()),
        revalidation_key: Some(revalidation_key.clone()),
        ..Default::default()
    });
    assert!(Arc::ptr_eq(own.bootstrap.as_ref().unwrap(), &bootstrap));
    assert!(Arc::ptr_eq(
        own.revalidation_key.as_ref().unwrap(),
        &revalidation_key
    ));
}

#[test]
fn rejects_revalidation_key_without_bootstrap() {
    let error = define_sandbox(DefineSandboxInput {
        revalidation_key: Some(revalidation_key("unused")),
        ..Default::default()
    })
    .unwrap_err();
    assert!(
        error.contains("\"revalidationKey\" field can only be set"),
        "{error}"
    );
}

/// The `name` accessor is required by the trait; an empty one is still rejected.
#[test]
fn rejects_a_backend_without_a_name() {
    let error = define_sandbox(DefineSandboxInput {
        backend: value(Arc::new(CustomBackend(""))),
        ..Default::default()
    })
    .unwrap_err();
    assert!(error.contains("non-empty string \"name\""), "{error}");
}

#[test]
fn accepts_a_backend_factory_callback_and_invokes_it_lazily_once() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let own = normalize(DefineSandboxInput {
        backend: Some(SandboxBackendSource::Factory(Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            Arc::new(CustomBackend("lazy-test")) as Arc<dyn SandboxBackend>
        }))),
        ..Default::default()
    });
    // Not yet invoked at normalize time.
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(backend_name(&own), "lazy-test");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    // Subsequent accesses reuse the cached value.
    assert_eq!(backend_name(&own), "lazy-test");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
