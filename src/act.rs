use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use nanocode_turnlog::EffectClass;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

type Handler = Arc<dyn Fn(Value) -> BoxFuture<Result<Value, Value>> + Send + Sync>;

#[derive(Clone, Default)]
pub struct Acts {
    handlers: BTreeMap<String, (EffectClass, Handler)>,
}

impl Acts {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with<I, O, E, F, Fut>(mut self, name: &str, class: EffectClass, run: F) -> Self
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize,
        E: Serialize,
        F: Fn(I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O, E>> + Send + 'static,
    {
        let run = Arc::new(run);
        let act = name.to_owned();
        let handler: Handler = Arc::new(move |input: Value| {
            let run = Arc::clone(&run);
            let act = act.clone();
            Box::pin(async move {
                let input = serde_json::from_value::<I>(input).map_err(|error| {
                    Value::String(format!("act {act} cannot read its input: {error}"))
                })?;
                match run(input).await {
                    Ok(output) => {
                        Ok(serde_json::to_value(output).expect("an act's output serializes"))
                    }
                    Err(error) => {
                        Err(serde_json::to_value(error).expect("an act's error serializes"))
                    }
                }
            })
        });
        assert!(
            self.handlers
                .insert(name.to_owned(), (class, handler))
                .is_none(),
            "act {name} has one implementation"
        );
        self
    }

    #[must_use]
    pub fn merge(mut self, other: Self) -> Self {
        for (name, handler) in other.handlers {
            assert!(
                self.handlers.insert(name.clone(), handler).is_none(),
                "act {name} has one implementation"
            );
        }
        self
    }

    #[must_use]
    pub fn class(&self, name: &str) -> Option<EffectClass> {
        self.handlers.get(name).map(|(class, _)| *class)
    }

    pub(crate) fn dispatch(
        &self,
        name: &str,
        input: Value,
    ) -> Option<BoxFuture<Result<Value, Value>>> {
        self.handlers.get(name).map(|(_, handler)| handler(input))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Request {
    pub act: String,
    pub input: Value,
}

pub fn request<I: Serialize>(act: &str, input: I) -> Request {
    Request {
        act: act.to_owned(),
        input: serde_json::to_value(input).expect("an act's input serializes"),
    }
}
