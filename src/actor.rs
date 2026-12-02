use std::collections::BTreeMap;
use std::sync::Arc;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::act::Request;
use crate::event::Event;
use crate::graph::{Get, Graph, Handle};

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Proposal {
    pub(crate) events: Vec<(String, Value)>,
    pub(crate) acts: Vec<(String, Request)>,
}

impl Proposal {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn event(mut self, key: impl Into<String>, body: Value) -> Self {
        self.events.push((key.into(), body));
        self
    }

    #[must_use]
    pub fn act(mut self, key: impl Into<String>, request: Request) -> Self {
        self.acts.push((key.into(), request));
        self
    }

    #[must_use]
    pub fn merge(mut self, other: Self) -> Self {
        self.events.extend(other.events);
        self.acts.extend(other.acts);
        self
    }
}

#[derive(Clone, Debug)]
pub struct Ctx {
    pub id: String,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    Completed(Value),
    Failed(Value),
    Pending,
}

type ReceiveFn = Arc<dyn Fn(&Value, &Ctx) -> Result<Vec<Value>, String> + Send + Sync>;
type ResultFn = Arc<dyn Fn(&Value, &Get<'_>, &Ctx) -> Option<Outcome> + Send + Sync>;
pub(crate) type EffectFn = Arc<dyn Fn(&Get<'_>) -> Proposal + Send + Sync>;

#[derive(Clone)]
pub(crate) struct Method {
    pub(crate) receive: ReceiveFn,
    pub(crate) result: ResultFn,
}

pub struct Builder {
    pub(crate) graph: Graph,
    pub(crate) effects: Vec<(String, EffectFn)>,
    pub(crate) methods: BTreeMap<String, Method>,
}

impl Builder {
    pub(crate) fn new() -> Self {
        Self {
            graph: Graph::new(),
            effects: Vec::new(),
            methods: BTreeMap::new(),
        }
    }

    pub fn durable<S, E>(
        &mut self,
        name: &str,
        initial: S,
        reduce: impl Fn(&S, &E) -> S + Send + Sync + 'static,
    ) -> Handle<S>
    where
        S: Clone + Send + Sync + 'static,
        E: DeserializeOwned + 'static,
    {
        self.graph
            .durable(name, initial, move |state, input: &E, _| {
                reduce(state, input)
            })
    }

    pub fn durable_at<S, E>(
        &mut self,
        name: &str,
        initial: S,
        reduce: impl Fn(&S, &E, &Event) -> S + Send + Sync + 'static,
    ) -> Handle<S>
    where
        S: Clone + Send + Sync + 'static,
        E: DeserializeOwned + 'static,
    {
        self.graph.durable(name, initial, reduce)
    }

    pub fn family<K, S, E>(
        &mut self,
        name: &str,
        initial: S,
        key: impl Fn(&E) -> K + Send + Sync + 'static,
        reduce: impl Fn(&S, &E) -> S + Send + Sync + 'static,
    ) -> Handle<BTreeMap<K, S>>
    where
        K: Ord + Clone + Send + Sync + 'static,
        S: Clone + Send + Sync + 'static,
        E: DeserializeOwned + 'static,
    {
        self.graph.durable(
            name,
            BTreeMap::new(),
            move |members: &BTreeMap<K, S>, input: &E, _| {
                let key = key(input);
                let next = reduce(members.get(&key).unwrap_or(&initial), input);
                let mut members = members.clone();
                members.insert(key, next);
                members
            },
        )
    }

    pub fn log<T, E>(
        &mut self,
        name: &str,
        project: impl Fn(&E) -> T + Send + Sync + 'static,
    ) -> Handle<Arc<Vec<(u64, T)>>>
    where
        T: Clone + Send + Sync + 'static,
        E: DeserializeOwned + 'static,
    {
        self.graph.durable(
            name,
            Arc::new(Vec::new()),
            move |rows: &Arc<Vec<(u64, T)>>, input: &E, event: &Event| {
                let mut rows = Arc::clone(rows);
                Arc::make_mut(&mut rows).push((event.seq, project(input)));
                rows
            },
        )
    }

    pub fn derived<T: 'static>(
        &mut self,
        derive: impl Fn(&Get<'_>) -> T + Send + Sync + 'static,
    ) -> Handle<T> {
        self.graph.derived(derive)
    }

    pub fn effect(
        &mut self,
        name: &str,
        propose: impl Fn(&Get<'_>) -> Proposal + Send + Sync + 'static,
    ) {
        assert!(
            self.effects.iter().all(|(declared, _)| declared != name),
            "effect atom {name} is declared once"
        );
        self.effects.push((name.to_owned(), Arc::new(propose)));
    }

    pub fn method<I, O>(
        &mut self,
        name: &str,
        receive: impl Fn(&I, &Ctx) -> Vec<Value> + Send + Sync + 'static,
        result: impl Fn(&I, &Get<'_>, &Ctx) -> Option<Result<O, Value>> + Send + Sync + 'static,
    ) where
        I: DeserializeOwned + 'static,
        O: Serialize + 'static,
    {
        let method = name.to_owned();
        let decode = move |input: &Value| {
            serde_json::from_value::<I>(input.clone())
                .map_err(|error| format!("method {method} cannot read its input: {error}"))
        };
        let read = decode.clone();
        let receive: ReceiveFn = Arc::new(move |input, ctx| Ok(receive(&decode(input)?, ctx)));
        let result: ResultFn = Arc::new(move |input, get, ctx| {
            let input = read(input).ok()?;
            result(&input, get, ctx).map(|outcome| match outcome {
                Ok(output) => Outcome::Completed(
                    serde_json::to_value(output).expect("a method's output serializes"),
                ),
                Err(error) => Outcome::Failed(error),
            })
        });
        assert!(
            self.methods
                .insert(name.to_owned(), Method { receive, result })
                .is_none(),
            "method {name} is declared once"
        );
    }
}

pub(crate) struct Body {
    pub(crate) graph: Graph,
    pub(crate) effects: Arc<Vec<(String, EffectFn)>>,
    pub(crate) methods: Arc<BTreeMap<String, Method>>,
}

impl Body {
    pub(crate) fn fresh(&self) -> Self {
        Self {
            graph: self.graph.fresh(),
            effects: Arc::clone(&self.effects),
            methods: Arc::clone(&self.methods),
        }
    }
}

#[derive(Clone)]
pub struct Actor {
    name: String,
    build: Arc<dyn Fn(&mut Builder) + Send + Sync>,
}

impl Actor {
    pub fn new(name: &str, build: impl Fn(&mut Builder) + Send + Sync + 'static) -> Self {
        assert!(
            !name.is_empty() && !name.contains('/'),
            "an actor's name is one path segment"
        );
        Self {
            name: name.to_owned(),
            build: Arc::new(build),
        }
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn body(&self) -> Body {
        let mut builder = Builder::new();
        (self.build)(&mut builder);
        Body {
            graph: builder.graph,
            effects: Arc::new(builder.effects),
            methods: Arc::new(builder.methods),
        }
    }
}
