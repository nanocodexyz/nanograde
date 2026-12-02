use std::path::PathBuf;
use std::sync::Arc;

use nanograde::agent::{Spec, Tool, agent};
use nanograde::{Actor, Acts, EffectClass, Error, Host, MemoryLog, Policy};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
struct Path {
    path: String,
}

fn files(root: PathBuf) -> Acts {
    let listed = root.clone();
    Acts::new()
        .with("list_files", EffectClass::None, move |input: Path| {
            let dir = listed.join(input.path.trim_start_matches('/'));
            async move {
                let mut names: Vec<String> = std::fs::read_dir(&dir)
                    .map_err(|error| error.to_string())?
                    .filter_map(Result::ok)
                    .map(|entry| entry.file_name().to_string_lossy().into_owned())
                    .collect();
                names.sort();
                Ok::<_, String>(names.join("\n"))
            }
        })
        .with("read_file", EffectClass::None, move |input: Path| {
            let file = root.join(input.path.trim_start_matches('/'));
            async move { std::fs::read_to_string(&file).map_err(|error| error.to_string()) }
        })
}

fn tool(name: &str, description: &str) -> Tool {
    Tool {
        name: name.into(),
        description: description.into(),
        input_schema: json!({ "type": "object", "properties": { "path": { "type": "string" } }, "required": ["path"] }),
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let root = PathBuf::from(std::env::args().nth(1).unwrap_or_else(|| ".".into()));
    let model = std::env::var("NANOGRADE_MODEL").unwrap_or_else(|_| "claude-sonnet-4-6".into());
    let key = std::env::var("ANTHROPIC_API_KEY").expect("ANTHROPIC_API_KEY is set");
    let actor = Actor::new("meeseeks", move |builder| {
        agent(
            builder,
            Spec {
                model: model.clone(),
                max_tokens: 2048,
                system: "You are Meeseeks. Start your first reply with \"I'm Mr. Meeseeks! Look at me!\" Paths are relative to the project root.".into(),
                tools: vec![
                    tool("list_files", "List the entries of a directory under the project root."),
                    tool("read_file", "Read a text file under the project root."),
                ],
                compact_at: None,
                admit: Vec::new(),
            },
        );
    });
    let acts = nanograde::claude::claude("https://api.anthropic.com/v1", &key)
        .expect("the Claude client builds")
        .merge(files(root));
    let log = Arc::new(MemoryLog::new());
    let host = Host::new(log, actor, acts);

    let crashing = host.clone().with_policy(Policy {
        steps: None,
        halt_at: Some(5),
    });
    let mut main = crashing.root("local", "main").await?;
    let ask = json!({ "text": "List the files here, read the Cargo.toml and src/lib.rs, and summarize in three lines what this crate is." });
    match main.invoke("message", "first", ask.clone()).await {
        Err(Error::Halted { head }) => {
            println!("crashed at seq {head}: the model asked for tools, none ran yet")
        }
        other => println!("expected a crash, got {other:?}"),
    }
    drop(main);

    let mut main = host.root("local", "main").await?;
    let started = std::time::Instant::now();
    let reply = main.invoke("message", "first", ask).await?;
    println!(
        "resumed and answered in {:?}:\n{reply:?}\n",
        started.elapsed()
    );
    for event in main.events() {
        let detail = match event.kind() {
            "ActRequested" | "ActSucceeded" | "ActFailed" | "ActUncertain" => {
                format!("{} {}", event.body["act"], event.body["key"])
            }
            other => other.to_owned(),
        };
        println!("  #{} {} {}", event.seq, event.kind(), detail);
    }
    let usage: Vec<Value> = main
        .events()
        .iter()
        .filter(|event| event.kind() == "ActSucceeded" && event.body["act"] == "model")
        .map(|event| event.body["output"]["usage"].clone())
        .collect();
    println!("model calls: {}", usage.len());
    Ok(())
}
