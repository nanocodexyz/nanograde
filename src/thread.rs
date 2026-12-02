use std::collections::BTreeMap;
use std::sync::Arc;

use nanocode_durability_core::StoreError;
use nanocode_turnlog::{EffectClass, FIRST_ROW, LogHost, child_scope_key};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::act::Acts;
use crate::actor::{Actor, Body, Ctx, Outcome};
use crate::event::{ActState, Builtin, Event, event};
use crate::graph::Get;
use crate::sim::{Mutation, mutated};

#[derive(Debug)]
pub enum Error {
    Store(StoreError),
    Row { seq: u64, error: String },
    UnknownMethod(String),
    UnknownAct(String),
    Input(String),
    IdReused { id: String },
    Proposed { key: String },
    Steps(usize),
    Halted { head: u64 },
    Reopen,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for Error {}

impl From<StoreError> for Error {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Policy {
    pub steps: Option<usize>,
    pub halt_at: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Coordinate {
    pub actor: String,
    pub instance: String,
    pub thread: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Allocated {
    pub thread: String,
    pub name: String,
    pub parent: Option<String>,
    pub depth: u32,
}

#[derive(Clone)]
pub struct Host {
    log: Arc<dyn LogHost>,
    actor: Actor,
    acts: Acts,
    policy: Policy,
    body: Arc<Body>,
}

impl Host {
    pub fn new(log: Arc<dyn LogHost>, actor: Actor, acts: Acts) -> Self {
        let body = Arc::new(actor.body());
        Self {
            log,
            actor,
            acts,
            policy: Policy::default(),
            body,
        }
    }

    #[must_use]
    pub fn with_policy(mut self, policy: Policy) -> Self {
        self.policy = policy;
        self
    }

    #[must_use]
    pub fn log(&self) -> &Arc<dyn LogHost> {
        &self.log
    }

    fn supervisor(&self, instance: &str) -> String {
        format!("{}/{instance}/supervisor", self.actor.name())
    }

    pub async fn threads(&self, instance: &str) -> Result<Vec<Allocated>, Error> {
        let rows = self.log.load(&self.supervisor(instance)).await?;
        rows.into_iter()
            .map(|(seq, row)| {
                serde_json::from_str::<Allocated>(&row).map_err(|error| Error::Row {
                    seq,
                    error: error.to_string(),
                })
            })
            .collect()
    }

    async fn allocate(&self, instance: &str, wanted: Allocated) -> Result<(), Error> {
        let scope = self.supervisor(instance);
        loop {
            let rows = self.threads(instance).await?;
            if let Some(held) = rows.iter().find(|row| row.thread == wanted.thread) {
                assert_eq!(
                    held, &wanted,
                    "a thread's scope names one place in the tree"
                );
                return Ok(());
            }
            let seq = FIRST_ROW + rows.len() as u64;
            let row = serde_json::to_string(&wanted).expect("an allocation serializes");
            match self.log.append(&scope, &[(seq, row)]).await {
                Ok(()) => return Ok(()),
                Err(StoreError::Fenced) => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }

    pub async fn root(&self, instance: &str, name: &str) -> Result<Thread, Error> {
        assert!(
            !instance.contains('/') && !name.contains('/') && !name.is_empty(),
            "an instance and a thread name are path segments"
        );
        let thread = format!("{}/{instance}/{name}", self.actor.name());
        self.allocate(
            instance,
            Allocated {
                thread: thread.clone(),
                name: name.to_owned(),
                parent: None,
                depth: 0,
            },
        )
        .await?;
        self.open(Coordinate {
            actor: self.actor.name().to_owned(),
            instance: instance.to_owned(),
            thread,
        })
        .await
    }

    pub async fn child(&self, parent: &Coordinate, name: &str) -> Result<Thread, Error> {
        let rows = self.threads(&parent.instance).await?;
        let depth = rows
            .iter()
            .find(|row| row.thread == parent.thread)
            .map(|row| row.depth + 1)
            .ok_or_else(|| Error::Input(format!("thread {} was never allocated", parent.thread)))?;
        let thread = child_scope_key(&parent.thread, name);
        self.allocate(
            &parent.instance,
            Allocated {
                thread: thread.clone(),
                name: name.to_owned(),
                parent: Some(parent.thread.clone()),
                depth,
            },
        )
        .await?;
        self.open(Coordinate {
            actor: parent.actor.clone(),
            instance: parent.instance.clone(),
            thread,
        })
        .await
    }

    pub async fn open(&self, coordinate: Coordinate) -> Result<Thread, Error> {
        let mut rows = self.log.load(&coordinate.thread).await?;
        if mutated(Mutation::ReopenSkipsLast) {
            rows.pop();
        }
        let mut thread = Thread {
            host: self.clone(),
            coordinate,
            body: self.body.fresh(),
            events: Vec::with_capacity(rows.len()),
            poisoned: false,
        };
        for (seq, row) in rows {
            let body = serde_json::from_str::<Value>(&row).map_err(|error| Error::Row {
                seq,
                error: error.to_string(),
            })?;
            thread.fold(Event { seq, body });
        }
        thread.recover().await?;
        Ok(thread)
    }
}

pub struct Thread {
    host: Host,
    coordinate: Coordinate,
    body: Body,
    events: Vec<Event>,
    poisoned: bool,
}

impl Thread {
    #[must_use]
    pub fn coordinate(&self) -> &Coordinate {
        &self.coordinate
    }

    #[must_use]
    pub fn events(&self) -> &[Event] {
        &self.events
    }

    #[must_use]
    pub fn get(&self) -> Get<'_> {
        self.body.graph.get()
    }

    pub async fn child(&self, name: &str) -> Result<Self, Error> {
        self.host.child(&self.coordinate, name).await
    }

    fn fold(&mut self, event: Event) {
        self.body.graph.apply(&event);
        self.events.push(event);
    }

    async fn recover(&mut self) -> Result<(), Error> {
        let unknown: Vec<Value> = self
            .body
            .graph
            .ledger
            .acts
            .iter()
            .filter_map(|(key, state)| match state {
                ActState::Requested {
                    act,
                    class: EffectClass::External,
                    ..
                } if !mutated(Mutation::UncertainReruns) => Some(event(
                    "ActUncertain",
                    serde_json::json!({ "key": key, "act": act }),
                )),
                _ => None,
            })
            .collect();
        self.append(unknown).await
    }

    pub async fn append(&mut self, bodies: Vec<Value>) -> Result<(), Error> {
        if self.poisoned {
            return Err(Error::Reopen);
        }
        if bodies.is_empty() {
            return Ok(());
        }
        let head = self.body.graph.ledger.head;
        let mut bodies = bodies;
        if let Some(halt) = self.host.policy.halt_at
            && head + bodies.len() as u64 > halt
        {
            self.poisoned = true;
            if !mutated(Mutation::HaltWritesPartly) || halt <= head {
                return Err(Error::Halted { head });
            }
            bodies.truncate(usize::try_from(halt - head).expect("a batch fits in memory"));
        }
        let rows: Vec<(u64, String)> = bodies
            .iter()
            .zip(head + 1..)
            .map(|(body, seq)| {
                (
                    seq,
                    serde_json::to_string(body).expect("an event serializes"),
                )
            })
            .collect();
        if let Err(error) = self.host.log.append(&self.coordinate.thread, &rows).await
            && !(error == StoreError::Fenced && mutated(Mutation::FenceIgnored))
        {
            self.poisoned = true;
            return Err(error.into());
        }
        for (body, seq) in bodies.into_iter().zip(head + 1..) {
            self.fold(Event { seq, body });
        }
        if self.poisoned {
            return Err(Error::Halted { head });
        }
        Ok(())
    }

    pub async fn invoke(&mut self, method: &str, id: &str, input: Value) -> Result<Outcome, Error> {
        let declared = self
            .body
            .methods
            .get(method)
            .cloned()
            .ok_or_else(|| Error::UnknownMethod(method.to_owned()))?;
        let ctx = Ctx { id: id.to_owned() };
        match self.body.graph.ledger.calls.get(id) {
            Some((called, recorded)) if called == method && recorded == &input => {}
            Some(_) if mutated(Mutation::IdReuseAccepted) => {}
            Some(_) => return Err(Error::IdReused { id: id.to_owned() }),
            None => {
                let mut bodies = vec![
                    serde_json::to_value(Builtin::MethodCalled {
                        id: id.to_owned(),
                        method: method.to_owned(),
                        input: input.clone(),
                    })
                    .expect("a call serializes"),
                ];
                bodies.extend((declared.receive)(&input, &ctx).map_err(Error::Input)?);
                self.append(bodies).await?;
            }
        }
        self.settle().await?;
        Ok((declared.result)(&input, &self.get(), &ctx).unwrap_or(Outcome::Pending))
    }

    pub async fn call<I: Serialize, O: DeserializeOwned>(
        &mut self,
        method: &str,
        id: &str,
        input: &I,
    ) -> Result<Result<O, Value>, Error> {
        let input = serde_json::to_value(input).expect("a method's input serializes");
        match self.invoke(method, id, input).await? {
            Outcome::Completed(output) => serde_json::from_value(output)
                .map(Ok)
                .map_err(|error| Error::Input(error.to_string())),
            Outcome::Failed(error) => Ok(Err(error)),
            Outcome::Pending => Ok(Err(Value::String("pending".into()))),
        }
    }

    fn proposed(&self) -> Result<Vec<Value>, Error> {
        let get = self.get();
        let mut events = BTreeMap::new();
        let mut acts = BTreeMap::new();
        for (_, propose) in self.body.effects.iter() {
            let proposal = propose(&get);
            for (key, body) in proposal.events {
                if get.emitted(&key) && !mutated(Mutation::ProposalsReland) {
                    continue;
                }
                if events.insert(key.clone(), body).is_some() {
                    return Err(Error::Proposed { key });
                }
            }
            for (key, request) in proposal.acts {
                if get.act(&key).is_some() {
                    continue;
                }
                if acts.insert(key.clone(), request).is_some() {
                    return Err(Error::Proposed { key });
                }
            }
        }
        let mut bodies = Vec::with_capacity(events.len() + acts.len());
        for (key, mut body) in events {
            match &mut body {
                Value::Object(map) => {
                    map.insert("proposal".into(), Value::String(key));
                }
                _ => return Err(Error::Proposed { key }),
            }
            bodies.push(body);
        }
        for (key, request) in acts {
            let class = self
                .host
                .acts
                .class(&request.act)
                .ok_or_else(|| Error::UnknownAct(request.act.clone()))?;
            bodies.push(
                serde_json::to_value(Builtin::ActRequested {
                    key,
                    act: request.act,
                    input: request.input,
                    class,
                })
                .expect("a request serializes"),
            );
        }
        Ok(bodies)
    }

    pub async fn settle(&mut self) -> Result<(), Error> {
        let mut steps = 0;
        loop {
            if let Some(halt) = self.host.policy.halt_at
                && self.body.graph.ledger.head >= halt
            {
                self.poisoned = true;
                return Err(Error::Halted {
                    head: self.body.graph.ledger.head,
                });
            }
            steps += 1;
            if let Some(cap) = self.host.policy.steps
                && steps > cap
            {
                return Err(Error::Steps(cap));
            }
            let bodies = self.proposed()?;
            if !bodies.is_empty() {
                self.append(bodies).await?;
                continue;
            }
            let open: Vec<(String, String, Value)> = self
                .body
                .graph
                .ledger
                .acts
                .iter()
                .filter_map(|(key, state)| match state {
                    ActState::Requested { act, input, .. } => {
                        Some((key.clone(), act.clone(), input.clone()))
                    }
                    _ => None,
                })
                .collect();
            if open.is_empty() {
                return Ok(());
            }
            let mut running = Vec::with_capacity(open.len());
            for (key, act, input) in open {
                let future = self
                    .host
                    .acts
                    .dispatch(&act, input)
                    .ok_or_else(|| Error::UnknownAct(act.clone()))?;
                running.push(async move { (key, act, future.await) });
            }
            let finished = futures_util::future::join_all(running).await;
            let outcomes = finished
                .into_iter()
                .map(|(key, act, result)| {
                    serde_json::to_value(match result {
                        Ok(output) => Builtin::ActSucceeded { key, act, output },
                        Err(error) => Builtin::ActFailed { key, act, error },
                    })
                    .expect("an outcome serializes")
                })
                .collect();
            self.append(outcomes).await?;
        }
    }
}
