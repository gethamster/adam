//! Retains one mount's configuration across channel callbacks and deferred work.

use crate::activity_renderer::{
    ActivityDisposeInput, ActivityRenderInput, ChannelActivityPresentation, ChannelActivityRenderer,
};
use crate::adapter::{
    AdapterBehavior, AdapterDelivery, AdapterInstrumentation, ChannelAdapter, FetchFileFn,
};
use crate::adapter_context::AdapterContext;
use crate::routes::{
    HttpRouteDefinition, RouteDefinition, RouteHandlerArgs, WebSocketRouteDefinition,
    WebSocketRouteHooks,
};
use crate::{BoxError, BoxFuture};
use adam_definitions::extension_scope::ExtensionConfigScope;
use adam_protocol::{DeliverPayload, StepInput, StreamEventBody};
use std::sync::Arc;

fn route_args(args: RouteHandlerArgs, scope: &ExtensionConfigScope) -> RouteHandlerArgs {
    let wait_until = args.wait_until.clone();
    let scope = scope.clone();
    RouteHandlerArgs {
        wait_until: Arc::new(move |future| wait_until(scope.call_future(|| future))),
        ..args
    }
}

pub(crate) fn routes(
    routes: &[RouteDefinition],
    scope: &ExtensionConfigScope,
) -> Vec<RouteDefinition> {
    routes
        .iter()
        .map(|route| {
            let scope = scope.clone();
            match route {
                RouteDefinition::Http(route) => {
                    let callback = route.handler.clone();
                    RouteDefinition::Http(HttpRouteDefinition {
                        method: route.method,
                        path: route.path.clone(),
                        handler: Arc::new(move |request, args| {
                            scope.call_future(|| callback(request, route_args(args, &scope)))
                        }),
                    })
                }
                RouteDefinition::WebSocket(route) => {
                    let callback = route.handler.clone();
                    RouteDefinition::WebSocket(WebSocketRouteDefinition {
                        path: route.path.clone(),
                        handler: Arc::new(move |request, args| {
                            let future =
                                scope.call_future(|| callback(request, route_args(args, &scope)));
                            let scope = scope.clone();
                            Box::pin(async move {
                                future.await.map(|hooks| websocket_hooks(hooks, &scope))
                            })
                        }),
                    })
                }
            }
        })
        .collect()
}

fn websocket_hooks(
    hooks: WebSocketRouteHooks,
    scope: &ExtensionConfigScope,
) -> WebSocketRouteHooks {
    macro_rules! scoped {
        ($callback:expr, $($arg:ident),+) => {{
            let scope = scope.clone();
            $callback.map(move |callback| Arc::new(move |$($arg),+| scope.call_future(|| callback($($arg),+))) as _)
        }};
    }
    WebSocketRouteHooks {
        open: scoped!(hooks.open, peer),
        message: scoped!(hooks.message, peer, message),
        close: scoped!(hooks.close, peer, code, reason),
        error: scoped!(hooks.error, peer, error),
        upgrade: scoped!(hooks.upgrade, request),
    }
}

struct ScopedBehavior {
    inner: Arc<dyn AdapterBehavior>,
    scope: ExtensionConfigScope,
}
impl AdapterBehavior for ScopedBehavior {
    fn has_deliver(&self) -> bool {
        self.scope.run(|| self.inner.has_deliver())
    }
    fn deliver<'a>(
        &'a self,
        payload: &'a DeliverPayload,
        context: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<Option<StepInput>, BoxError>> {
        self.scope
            .call_future(|| self.inner.deliver(payload, context))
    }
    fn deliver_with_source_indices<'a>(
        &'a self,
        payload: &'a DeliverPayload,
        context: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<AdapterDelivery, BoxError>> {
        self.scope
            .call_future(|| self.inner.deliver_with_source_indices(payload, context))
    }
    fn event_types(&self) -> Vec<&'static str> {
        self.scope.run(|| self.inner.event_types())
    }
    fn on_event<'a>(
        &'a self,
        event: &'a StreamEventBody,
        context: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        self.scope
            .call_future(|| self.inner.on_event(event, context))
    }
    fn has_adapter_context_factory(&self) -> bool {
        self.scope.run(|| self.inner.has_adapter_context_factory())
    }
    fn fetch_file(&self) -> Option<FetchFileFn> {
        self.scope.run(|| self.inner.fetch_file()).map(|callback| {
            let scope = self.scope.clone();
            Arc::new(move |input, context| scope.call_future(|| callback(input, context)))
                as FetchFileFn
        })
    }
    fn instrumentation(&self) -> AdapterInstrumentation {
        let source = self.scope.run(|| self.inner.instrumentation());
        AdapterInstrumentation {
            metadata: source.metadata.map(|callback| {
                let scope = self.scope.clone();
                Arc::new(move |state: Option<&adam_protocol::JsonObject>| {
                    scope.run(|| callback(state))
                }) as _
            }),
            audience: source.audience.map(|callback| {
                let scope = self.scope.clone();
                Arc::new(move |state: &crate::audience::AudienceContext| {
                    scope.run(|| callback(state))
                }) as _
            }),
        }
    }
}

struct ScopedRenderer {
    inner: Arc<dyn ChannelActivityRenderer>,
    scope: ExtensionConfigScope,
}
impl ChannelActivityRenderer for ScopedRenderer {
    fn id(&self) -> &str {
        self.scope.run(|| self.inner.id())
    }
    fn render(
        &self,
        input: ActivityRenderInput,
    ) -> BoxFuture<'_, Result<adam_protocol::JsonValue, BoxError>> {
        self.scope.call_future(|| self.inner.render(input))
    }
    fn dispose(&self, input: ActivityDisposeInput) -> BoxFuture<'_, Result<(), BoxError>> {
        self.scope.call_future(|| self.inner.dispose(input))
    }
}

pub(crate) fn adapter(source: &ChannelAdapter, scope: &ExtensionConfigScope) -> ChannelAdapter {
    let presentation = source.activity_presentation.as_ref().map(|presentation| {
        let destination = presentation.destination.clone();
        let scope_for_destination = scope.clone();
        Arc::new(ChannelActivityPresentation {
            destination: Arc::new(move |state| scope_for_destination.run(|| destination(state))),
            renderers: presentation
                .renderers
                .iter()
                .map(|inner| {
                    Arc::new(ScopedRenderer {
                        inner: inner.clone(),
                        scope: scope.clone(),
                    }) as Arc<dyn ChannelActivityRenderer>
                })
                .collect(),
        })
    });
    ChannelAdapter {
        behavior: Arc::new(ScopedBehavior {
            inner: source.behavior.clone(),
            scope: scope.clone(),
        }),
        activity_presentation: presentation,
        ..source.clone()
    }
}

#[cfg(test)]
#[path = "extension_scope_tests.rs"]
mod tests;
