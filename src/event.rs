use std::collections::{BTreeMap, BTreeSet};

use nanocode_turnlog::EffectClass;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub seq: u64,
    pub body: Value,
}

impl Event {
    #[must_use]
    pub fn kind(&self) -> &str {
        self.body.get("type").and_then(Value::as_str).unwrap_or("")
    }
}

pub fn event<T: Serialize>(kind: &str, fields: T) -> Value {
    let mut body = serde_json::to_value(fields).expect("an event's fields serialize");
    match &mut body {
        Value::Object(map) => {
            map.insert("type".into(), Value::String(kind.into()));
            body
        }
        Value::Null => serde_json::json!({ "type": kind }),
        other => panic!("an event's fields are an object, not {other}"),
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Builtin {
    MethodCalled {
        id: String,
        method: String,
        input: Value,
    },
    ActRequested {
        key: String,
        act: String,
        input: Value,
        class: EffectClass,
    },
    ActSucceeded {
        key: String,
        act: String,
        output: Value,
    },
    ActFailed {
        key: String,
        act: String,
        error: Value,
    },
    ActUncertain {
        key: String,
        act: String,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum ActState {
    Requested {
        act: String,
        input: Value,
        class: EffectClass,
    },
    Succeeded {
        act: String,
        input: Value,
        output: Value,
    },
    Failed {
        act: String,
        input: Value,
        error: Value,
    },
    Uncertain {
        act: String,
        input: Value,
    },
}

impl ActState {
    #[must_use]
    pub fn act(&self) -> &str {
        match self {
            Self::Requested { act, .. }
            | Self::Succeeded { act, .. }
            | Self::Failed { act, .. }
            | Self::Uncertain { act, .. } => act,
        }
    }

    #[must_use]
    pub fn input(&self) -> &Value {
        match self {
            Self::Requested { input, .. }
            | Self::Succeeded { input, .. }
            | Self::Failed { input, .. }
            | Self::Uncertain { input, .. } => input,
        }
    }

    #[must_use]
    pub fn open(&self) -> bool {
        matches!(self, Self::Requested { .. })
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Ledger {
    pub(crate) head: u64,
    pub(crate) acts: BTreeMap<String, ActState>,
    pub(crate) calls: BTreeMap<String, (String, Value)>,
    pub(crate) emitted: BTreeSet<String>,
}

impl Ledger {
    pub(crate) fn apply(&mut self, event: &Event) {
        assert!(event.seq > self.head, "a log's rows rise in seq");
        self.head = event.seq;
        if let Some(key) = event.body.get("proposal").and_then(Value::as_str) {
            self.emitted.insert(key.to_owned());
        }
        if !matches!(
            event.kind(),
            "MethodCalled" | "ActRequested" | "ActSucceeded" | "ActFailed" | "ActUncertain"
        ) {
            return;
        }
        let Ok(builtin) = Builtin::deserialize(&event.body) else {
            return;
        };
        match builtin {
            Builtin::MethodCalled { id, method, input } => {
                self.calls.insert(id, (method, input));
            }
            Builtin::ActRequested {
                key,
                act,
                input,
                class,
            } => {
                assert!(!self.acts.contains_key(&key), "act {key} is requested once");
                self.acts
                    .insert(key, ActState::Requested { act, input, class });
            }
            Builtin::ActSucceeded { key, output, .. } => {
                let (act, input) = self.close(&key);
                self.acts
                    .insert(key, ActState::Succeeded { act, input, output });
            }
            Builtin::ActFailed { key, error, .. } => {
                let (act, input) = self.close(&key);
                self.acts
                    .insert(key, ActState::Failed { act, input, error });
            }
            Builtin::ActUncertain { key, .. } => {
                let (act, input) = self.close(&key);
                self.acts.insert(key, ActState::Uncertain { act, input });
            }
        }
    }

    fn close(&self, key: &str) -> (String, Value) {
        match self.acts.get(key) {
            Some(ActState::Requested { act, input, .. }) => (act.clone(), input.clone()),
            Some(other) => panic!("act {key} closes once, not again after {other:?}"),
            None => panic!("act {key} closes after its request"),
        }
    }
}
