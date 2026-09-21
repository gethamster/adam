//! A plain [`tower::Service`] wrapper around the adam router, for embedding into a host app that
//! programs against `tower::Service` rather than pulling in `axum::Router` itself (a generic
//! `tower`/`hyper` server, or a framework whose own router type only knows how to delegate to a
//! boxed service). eve has no equivalent of this: JavaScript has no `tower`-shaped service trait
//! to implement, so every one of its framework adapters instead configured a *dev-server proxy*
//! (see the crate docs). [`AdamService`] and [`into_tower_service`] are the in-process substitute.

use std::convert::Infallible;
use std::task::{Context, Poll};

use axum::Router;
use axum::body::Body;
use axum::response::Response;
use http::Request;
use tower::Service;
use tower::util::BoxCloneService;

/// A type-erased, `Clone`-able [`tower::Service`] over an adam router: boxes away the concrete
/// [`axum::Router`] type so an embedding app's own service stack does not need to name it.
pub type BoxedAdamService = BoxCloneService<Request<Body>, Response, Infallible>;

/// Boxes `router` into a [`BoxedAdamService`].
///
/// Equivalent to `BoxCloneService::new(router)`; provided so callers do not need to depend on
/// `tower::util::BoxCloneService` directly just to embed adam.
pub fn into_tower_service(router: Router) -> BoxedAdamService {
    BoxCloneService::new(router)
}

/// A thin, `Clone`-able newtype around [`axum::Router`] that implements [`tower::Service`]
/// directly (`Router` already implements it once every route's state has been supplied, which
/// [`crate::router()`] guarantees — this wrapper exists so a caller can name a concrete adam type
/// instead of reaching into `axum::Router`'s own `Service` impl, and as the extension point for
/// future adam-side middleware without changing the embedder-facing API).
#[derive(Clone)]
pub struct AdamService {
    router: Router,
}

impl AdamService {
    pub fn new(router: Router) -> Self {
        Self { router }
    }

    /// Boxes this service, for an embedder that wants a type-erased handle.
    pub fn boxed(self) -> BoxedAdamService {
        BoxCloneService::new(self)
    }

    /// Returns the wrapped router, for a caller that wants to nest or merge it further before
    /// boxing.
    pub fn into_router(self) -> Router {
        self.router
    }
}

impl From<Router> for AdamService {
    fn from(router: Router) -> Self {
        Self::new(router)
    }
}

impl Service<Request<Body>> for AdamService {
    type Response = Response;
    type Error = Infallible;
    type Future = <Router as Service<Request<Body>>>::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Service::<Request<Body>>::poll_ready(&mut self.router, cx)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        Service::<Request<Body>>::call(&mut self.router, request)
    }
}
