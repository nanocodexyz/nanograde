use std::sync::Arc;
use std::time::Instant;

use nanograde::{Actor, Acts, Error, Host, MemoryLog, event};
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
#[serde(tag = "type")]
enum Counted {
    Incremented,
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let events: u64 = std::env::args()
        .nth(1)
        .map_or(100_000, |n| n.parse().expect("a count"));
    let actor = Actor::new("counter", |builder| {
        builder.durable("count", 0_u64, |count: &u64, _: &Counted| count + 1);
        builder.method::<Value, u64>(
            "increment",
            |_, _| vec![event("Incremented", Value::Null)],
            |_, _, _| Some(Ok(0)),
        );
    });
    let host = Host::new(Arc::new(MemoryLog::new()), actor, Acts::new());
    let mut thread = host.root("bench", "main").await?;
    let started = Instant::now();
    for call in 0..events / 2 {
        thread
            .invoke("increment", &call.to_string(), Value::Null)
            .await?;
    }
    let wrote = started.elapsed();
    drop(thread);
    let started = Instant::now();
    let rows = host.log().load("counter/bench/main").await?;
    let loaded = started.elapsed();
    let parsed: Vec<Value> = rows
        .iter()
        .map(|(_, row)| serde_json::from_str(row).expect("json"))
        .collect();
    let parse = started.elapsed() - loaded;
    drop(parsed);
    println!("load {loaded:?}, parse {parse:?}");
    let started = Instant::now();
    let thread = host.root("bench", "main").await?;
    let opened = started.elapsed();
    let count = thread.get().named::<u64>("count").expect("count");
    println!(
        "{} events: invoke {:.2} us/call, reopen+fold {:?} ({:.0} ns/event), count {count}",
        thread.events().len(),
        wrote.as_secs_f64() * 1e6 / (events / 2) as f64,
        opened,
        opened.as_nanos() as f64 / thread.events().len() as f64
    );
    Ok(())
}
