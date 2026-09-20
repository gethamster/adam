//! Dynamic connections (`public/definitions/connections/dynamic.ts`).
//!
//! A dynamic connection resolver runs at session and turn boundaries and returns one connection
//! definition, a map of them (whose keys become connection names), or nothing.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_definitions::connection::DynamicConnectionResult;
use adam_definitions::dynamic::{
    ALLOWED_DYNAMIC_CONNECTION_EVENTS, DynamicDefinition, DynamicEvent, DynamicResolver,
};

/// Session and turn handlers supported by dynamic connections.
pub type DynamicConnectionEvents = BTreeMap<DynamicEvent, DynamicResolver<DynamicConnectionResult>>;

/// Defines a runtime connection resolver for session and turn boundaries.
pub fn define_dynamic_connections(
    events: DynamicConnectionEvents,
) -> Arc<DynamicDefinition<DynamicConnectionResult>> {
    let definition = DynamicDefinition::new(events).with_key_prefix("dynamic-connections");
    definition
        .validate_events(&ALLOWED_DYNAMIC_CONNECTION_EVENTS, "connection")
        .expect("dynamic connection resolvers only support session.started and turn.started");
    Arc::new(definition)
}

/// Builds a resolver from an async closure.
pub fn dynamic_connection_resolver<F, Fut>(resolver: F) -> DynamicResolver<DynamicConnectionResult>
where
    F: Fn(adam_protocol::JsonValue, adam_definitions::dynamic::DynamicResolveContext) -> Fut
        + Send
        + Sync
        + 'static,
    Fut: std::future::Future<Output = Result<DynamicConnectionResult, adam_definitions::BoxError>>
        + Send
        + 'static,
{
    Arc::new(move |event, ctx| Box::pin(resolver(event, ctx)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resolver() -> DynamicResolver<DynamicConnectionResult> {
        dynamic_connection_resolver(|_event, _ctx| async { Ok(DynamicConnectionResult::None) })
    }

    #[test]
    fn stamps_a_definition_key_from_the_declared_events() {
        let definition = define_dynamic_connections(BTreeMap::from([
            (DynamicEvent::SessionStarted, resolver()),
            (DynamicEvent::TurnStarted, resolver()),
        ]));
        assert_eq!(
            definition.definition_key.0,
            "dynamic-connections:session.started,turn.started"
        );
        assert_eq!(
            definition.event_names(),
            vec!["session.started", "turn.started"]
        );
    }

    #[test]
    fn exposes_a_handler_per_declared_event() {
        let definition =
            define_dynamic_connections(BTreeMap::from([(DynamicEvent::TurnStarted, resolver())]));
        assert!(definition.handler(DynamicEvent::TurnStarted).is_some());
        assert!(definition.handler(DynamicEvent::SessionStarted).is_none());
    }

    #[test]
    #[should_panic(expected = "session.started and turn.started")]
    fn rejects_an_unsupported_event() {
        define_dynamic_connections(BTreeMap::from([(DynamicEvent::StepStarted, resolver())]));
    }
}
