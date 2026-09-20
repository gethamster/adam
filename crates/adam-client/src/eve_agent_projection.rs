//! Owns reducer replay when optimistic events are replaced by server events (`client/eve-agent-projection.ts`).

use crate::reducer::{EveAgentReducer, EveAgentReducerEvent};

pub struct EveAgentProjection<TData, R: EveAgentReducer<TData>> {
    reducer: R,
    events: Vec<EveAgentReducerEvent>,
    data: TData,
}

impl<TData, R: EveAgentReducer<TData>> EveAgentProjection<TData, R> {
    pub fn new(reducer: R, events: Vec<EveAgentReducerEvent>) -> Self {
        let data = Self::reduce_from(&reducer, &events);
        Self {
            reducer,
            events,
            data,
        }
    }

    pub fn data(&self) -> &TData {
        &self.data
    }

    pub fn events(&self) -> &[EveAgentReducerEvent] {
        &self.events
    }

    pub fn reset(&mut self) {
        self.events.clear();
        self.data = self.reducer.initial();
    }

    pub fn append(&mut self, event: EveAgentReducerEvent) {
        self.data = self.reducer.reduce(
            std::mem::replace(&mut self.data, self.reducer.initial()),
            &event,
        );
        self.events.push(event);
    }

    pub fn remove(&mut self, predicate: impl Fn(&EveAgentReducerEvent) -> bool) {
        self.events.retain(|e| !predicate(e));
        self.data = Self::reduce_from(&self.reducer, &self.events);
    }

    pub fn replace(
        &mut self,
        predicate: impl Fn(&EveAgentReducerEvent) -> bool,
        replacement: EveAgentReducerEvent,
    ) {
        match self.events.iter().position(&predicate) {
            Some(index) => self.events[index] = replacement,
            None => self.events.push(replacement),
        }
        self.data = Self::reduce_from(&self.reducer, &self.events);
    }

    fn reduce_from(reducer: &R, events: &[EveAgentReducerEvent]) -> TData {
        let mut data = reducer.initial();
        for event in events {
            data = reducer.reduce(data, event);
        }
        data
    }
}
