use std::any::Any;
use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::sync::Arc;

use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::event::{ActState, Event, Ledger};

pub struct Handle<T> {
    index: usize,
    kind: Kind,
    marker: PhantomData<fn() -> T>,
}

impl<T> Clone for Handle<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for Handle<T> {}

#[derive(Clone, Copy)]
enum Kind {
    Durable,
    Derived,
}

pub(crate) trait Reducer: Send + Sync {
    fn name(&self) -> &str;
    fn apply(&mut self, event: &Event);
    fn value(&self) -> &dyn Any;
    fn fresh(&self) -> Box<dyn Reducer>;
}

type ReduceFn<S, E> = Arc<dyn Fn(&S, &E, &Event) -> S + Send + Sync>;

struct Durable<S, E> {
    name: String,
    initial: S,
    state: S,
    reduce: ReduceFn<S, E>,
}

impl<S, E> Reducer for Durable<S, E>
where
    S: Clone + Send + Sync + 'static,
    E: DeserializeOwned + 'static,
{
    fn name(&self) -> &str {
        &self.name
    }

    fn apply(&mut self, event: &Event) {
        if let Ok(input) = E::deserialize(&event.body) {
            self.state = (self.reduce)(&self.state, &input, event);
        }
    }

    fn value(&self) -> &dyn Any {
        &self.state
    }

    fn fresh(&self) -> Box<dyn Reducer> {
        Box::new(Self {
            name: self.name.clone(),
            initial: self.initial.clone(),
            state: self.initial.clone(),
            reduce: Arc::clone(&self.reduce),
        })
    }
}

type DerivedFn = Arc<dyn Fn(&Get<'_>) -> Box<dyn Any> + Send + Sync>;

pub(crate) struct Graph {
    durable: Vec<Box<dyn Reducer>>,
    derived: Vec<DerivedFn>,
    pub(crate) ledger: Ledger,
}

impl Graph {
    pub(crate) fn new() -> Self {
        Self {
            durable: Vec::new(),
            derived: Vec::new(),
            ledger: Ledger::default(),
        }
    }

    pub(crate) fn fresh(&self) -> Self {
        Self {
            durable: self.durable.iter().map(|atom| atom.fresh()).collect(),
            derived: self.derived.clone(),
            ledger: Ledger::default(),
        }
    }

    pub(crate) fn durable<S, E>(
        &mut self,
        name: &str,
        initial: S,
        reduce: impl Fn(&S, &E, &Event) -> S + Send + Sync + 'static,
    ) -> Handle<S>
    where
        S: Clone + Send + Sync + 'static,
        E: DeserializeOwned + 'static,
    {
        assert!(
            self.durable.iter().all(|atom| atom.name() != name),
            "durable atom {name} is declared once"
        );
        self.durable.push(Box::new(Durable {
            name: name.to_owned(),
            initial: initial.clone(),
            state: initial,
            reduce: Arc::new(reduce),
        }));
        Handle {
            index: self.durable.len() - 1,
            kind: Kind::Durable,
            marker: PhantomData,
        }
    }

    pub(crate) fn derived<T: 'static>(
        &mut self,
        derive: impl Fn(&Get<'_>) -> T + Send + Sync + 'static,
    ) -> Handle<T> {
        self.derived
            .push(Arc::new(move |get| Box::new(derive(get)) as Box<dyn Any>));
        Handle {
            index: self.derived.len() - 1,
            kind: Kind::Derived,
            marker: PhantomData,
        }
    }

    pub(crate) fn apply(&mut self, event: &Event) {
        self.ledger.apply(event);
        for atom in &mut self.durable {
            atom.apply(event);
        }
    }

    pub(crate) fn get(&self) -> Get<'_> {
        Get { graph: self }
    }
}

pub struct Get<'a> {
    graph: &'a Graph,
}

impl Get<'_> {
    pub fn get<T: Clone + 'static>(&self, handle: Handle<T>) -> T {
        match handle.kind {
            Kind::Durable => self.graph.durable[handle.index]
                .value()
                .downcast_ref::<T>()
                .expect("a handle reads the atom it was minted for")
                .clone(),
            Kind::Derived => *(self.graph.derived[handle.index])(self)
                .downcast::<T>()
                .expect("a handle reads the atom it was minted for"),
        }
    }

    pub fn named<T: Clone + 'static>(&self, name: &str) -> Option<T> {
        self.graph
            .durable
            .iter()
            .find(|atom| atom.name() == name)
            .and_then(|atom| atom.value().downcast_ref::<T>().cloned())
    }

    pub fn act(&self, key: &str) -> Option<&ActState> {
        self.graph.ledger.acts.get(key)
    }

    pub fn acts(&self) -> &BTreeMap<String, ActState> {
        &self.graph.ledger.acts
    }

    pub fn called(&self, id: &str) -> Option<&(String, Value)> {
        self.graph.ledger.calls.get(id)
    }

    pub fn emitted(&self, key: &str) -> bool {
        self.graph.ledger.emitted.contains(key)
    }

    pub fn head(&self) -> u64 {
        self.graph.ledger.head
    }
}
