use std::collections::BTreeSet;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::act::request;
use crate::actor::{Builder, Proposal};
use crate::event::{ActState, Event, event};
use crate::graph::Handle;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Tool {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
}

pub type Admit = Arc<dyn Fn(&crate::graph::Get<'_>, &str, &Value) -> Option<String> + Send + Sync>;

#[derive(Clone)]
pub struct Spec {
    pub model: String,
    pub max_tokens: u32,
    pub system: String,
    pub tools: Vec<Tool>,
    pub compact_at: Option<usize>,
    pub admit: Vec<Admit>,
}

pub const MODEL_ACT: &str = "model";

#[derive(Clone, Debug, PartialEq)]
pub struct Turn {
    pub seq: u64,
    pub origin: Option<String>,
    pub message: Value,
}

impl Turn {
    #[must_use]
    pub fn role(&self) -> &str {
        self.message["role"].as_str().unwrap_or("")
    }

    pub fn blocks(&self) -> impl Iterator<Item = &Value> {
        self.message["content"].as_array().into_iter().flatten()
    }

    pub fn tool_uses(&self) -> impl Iterator<Item = &Value> {
        self.blocks().filter(|block| block["type"] == "tool_use")
    }

    #[must_use]
    pub fn text(&self) -> String {
        self.blocks()
            .filter(|block| block["type"] == "text")
            .filter_map(|block| block["text"].as_str())
            .collect::<Vec<_>>()
            .join("")
    }

    fn chars(&self) -> usize {
        self.message.to_string().len()
    }
}

#[derive(Deserialize)]
#[serde(tag = "type")]
enum Feed {
    MessageReceived { id: String, text: String },
    ToolRejected { id: String, reason: String },
    ActSucceeded { key: String, output: Value },
    ActFailed { key: String, error: Value },
    ActUncertain { key: String },
}

#[derive(Clone, Copy)]
pub struct Agent {
    pub messages: Handle<Arc<Vec<Turn>>>,
    pub summary: Handle<Option<(String, usize)>>,
    pub context: Handle<Arc<Vec<Value>>>,
}

fn result(turns: &mut Vec<Turn>, seq: u64, id: &str, content: String, is_error: bool) {
    let block = json!({ "type": "tool_result", "tool_use_id": id, "content": content, "is_error": is_error });
    match turns.last_mut() {
        Some(last) if last.role() == "user" && last.origin.is_none() => {
            last.message["content"]
                .as_array_mut()
                .expect("a message's content is a list")
                .push(block);
        }
        _ => turns.push(Turn {
            seq,
            origin: None,
            message: json!({ "role": "user", "content": [block] }),
        }),
    }
}

fn render(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn answered(turns: &[Turn]) -> bool {
    let Some(last) = turns.last() else {
        return false;
    };
    if last.role() != "user" {
        return false;
    }
    if last.origin.is_some() {
        return true;
    }
    let Some(asked) = turns.len().checked_sub(2).map(|at| &turns[at]) else {
        return false;
    };
    let wanted: BTreeSet<&str> = asked
        .tool_uses()
        .filter_map(|block| block["id"].as_str())
        .collect();
    let got: BTreeSet<&str> = last
        .blocks()
        .filter_map(|block| block["tool_use_id"].as_str())
        .collect();
    wanted == got
}

pub fn agent(builder: &mut Builder, spec: Spec) -> Agent {
    let messages = builder.durable_at(
        "agent.messages",
        Arc::new(Vec::<Turn>::new()),
        |turns: &Arc<Vec<Turn>>, feed: &Feed, at: &Event| {
            let mut turns = Arc::clone(turns);
            let list = Arc::make_mut(&mut turns);
            match feed {
                Feed::MessageReceived { id, text } => list.push(Turn {
                    seq: at.seq,
                    origin: Some(id.clone()),
                    message: json!({ "role": "user", "content": [{ "type": "text", "text": text }] }),
                }),
                Feed::ToolRejected { id, reason } => {
                    result(list, at.seq, id, reason.clone(), true);
                }
                Feed::ActSucceeded { key, output } => {
                    if key.starts_with("model:") {
                        list.push(Turn {
                            seq: at.seq,
                            origin: None,
                            message: json!({ "role": "assistant", "content": output["content"] }),
                        });
                    } else if let Some(id) = key.strip_prefix("tool:") {
                        result(list, at.seq, id, render(output), false);
                    }
                }
                Feed::ActFailed { key, error } => {
                    if let Some(id) = key.strip_prefix("tool:") {
                        result(list, at.seq, id, render(error), true);
                    }
                }
                Feed::ActUncertain { key } => {
                    if let Some(id) = key.strip_prefix("tool:")
                        && !crate::sim::mutated(crate::sim::Mutation::UncertainToolSilent)
                    {
                        result(
                            list,
                            at.seq,
                            id,
                            "the process stopped while this call ran: it may or may not have taken effect; check before repeating it".into(),
                            true,
                        );
                    }
                }
            }
            turns
        },
    );
    let summary = builder.durable(
        "agent.summary",
        None::<(String, usize)>,
        |held: &Option<(String, usize)>, feed: &Feed| match feed {
            Feed::ActSucceeded { key, output } => key
                .strip_prefix("compact:")
                .and_then(|cut| cut.split(':').nth(1))
                .and_then(|cut| cut.parse::<usize>().ok())
                .map(|cut| {
                    let text = output["content"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|block| block["text"].as_str())
                        .collect::<String>();
                    (text, cut)
                })
                .or_else(|| held.clone()),
            _ => held.clone(),
        },
    );
    let context = builder.derived(move |get| {
        let turns = get.get(messages);
        let mut context = Vec::new();
        let from = match get.get(summary) {
            Some((text, cut)) => {
                context.push(json!({ "role": "user", "content": [{ "type": "text", "text": format!("Summary of the conversation so far:\n{text}") }] }));
                context.push(json!({ "role": "assistant", "content": [{ "type": "text", "text": "Understood." }] }));
                cut
            }
            None => 0,
        };
        context.extend(turns[from..].iter().map(|turn| turn.message.clone()));
        Arc::new(context)
    });
    let spec = Arc::new(spec);
    let tools: Arc<BTreeSet<String>> =
        Arc::new(spec.tools.iter().map(|tool| tool.name.clone()).collect());
    let admit = Arc::clone(&spec);
    let infer = Arc::clone(&spec);
    builder.effect("agent.infer", move |get| {
        let turns = get.get(messages);
        if !answered(&turns) {
            return Proposal::new();
        }
        if let Some(limit) = infer.compact_at {
            let from = get.get(summary).map_or(0, |(_, cut)| cut);
            let held: usize = turns[from..].iter().map(Turn::chars).sum();
            let cut = turns.iter().rposition(|turn| turn.origin.is_some());
            if held > limit
                && let Some(cut) = cut.filter(|cut| *cut > from)
            {
                let key = format!("compact:{}:{cut}", turns[cut].seq);
                let mut head: Vec<Value> = get.get(context).iter().cloned().collect();
                head.truncate(head.len() - (turns.len() - cut));
                head.push(json!({ "role": "user", "content": [{ "type": "text", "text": "Summarize the conversation above for your own later use: the goal, what was done, what was found and what is left. Reply with the summary only." }] }));
                let open = get.act(&key).is_none_or(ActState::open);
                if open {
                    return Proposal::new().act(
                        key,
                        request(MODEL_ACT, json!({ "model": infer.model, "max_tokens": infer.max_tokens, "messages": head })),
                    );
                }
            }
        }
        let last = turns.last().expect("an answered conversation has a turn");
        let mut body = json!({
            "model": infer.model,
            "max_tokens": infer.max_tokens,
            "system": infer.system,
            "messages": *get.get(context),
        });
        if !infer.tools.is_empty() {
            body["tools"] = serde_json::to_value(&infer.tools).expect("tools serialize");
        }
        Proposal::new().act(format!("model:{}", last.seq), request(MODEL_ACT, body))
    });
    builder.effect("agent.tools", move |get| {
        let turns = get.get(messages);
        let Some(last) = turns.last().filter(|turn| turn.role() == "assistant") else {
            return Proposal::new();
        };
        let mut proposal = Proposal::new();
        for block in last.tool_uses() {
            let id = block["id"].as_str().unwrap_or("").to_owned();
            let name = block["name"].as_str().unwrap_or("").to_owned();
            let denied = if tools.contains(&name) {
                admit
                    .admit
                    .iter()
                    .find_map(|admit| admit(get, &name, &block["input"]))
            } else {
                Some(format!("no tool is named {name}"))
            };
            proposal = if denied.is_none() {
                proposal.act(
                    format!("tool:{id}"),
                    crate::act::Request {
                        act: name,
                        input: block["input"].clone(),
                    },
                )
            } else {
                proposal.event(
                    format!("rejected:{id}"),
                    event("ToolRejected", json!({ "id": id, "reason": denied })),
                )
            };
        }
        proposal
    });
    builder.method::<Message, String>(
        "message",
        |input, ctx| {
            vec![event(
                "MessageReceived",
                json!({ "id": ctx.id, "text": input.text }),
            )]
        },
        move |_, get, ctx| {
            let turns = get.get(messages);
            let at = turns
                .iter()
                .position(|turn| turn.origin.as_deref() == Some(&ctx.id))?;
            let after = &turns[at + 1..];
            if let Some(done) = after
                .iter()
                .find(|turn| turn.role() == "assistant" && turn.tool_uses().next().is_none())
            {
                return Some(Ok(done.text()));
            }
            let since = turns[at].seq;
            get.acts().iter().find_map(|(key, state)| match state {
                ActState::Failed { error, .. }
                    if key.starts_with("model:")
                        && key[6..].parse::<u64>().is_ok_and(|seq| seq >= since) =>
                {
                    Some(Err(error.clone()))
                }
                _ => None,
            })
        },
    );
    Agent {
        messages,
        summary,
        context,
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Message {
    pub text: String,
}
