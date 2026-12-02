use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use nanograde::{
    Actor, Acts, EffectClass, Error, Host, MemoryLog, Policy, Proposal, event, request,
};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
#[serde(tag = "type")]
enum Counted {
    Incremented,
    Decremented,
}

fn counter() -> Actor {
    Actor::new("counter", |builder| {
        let count = builder.durable("count", 0_i64, |count: &i64, event: &Counted| match event {
            Counted::Incremented => count + 1,
            Counted::Decremented => count - 1,
        });
        let doubled = builder.derived(move |get| get.get(count) * 2);
        builder.effect("notify", move |get| {
            let count = get.get(count);
            if count > 0 && count % 2 == 0 {
                Proposal::new().act(format!("notify:{count}"), request("notify", count))
            } else {
                Proposal::new()
            }
        });
        builder.method::<Value, i64>(
            "increment",
            |_, _| vec![event("Incremented", Value::Null)],
            move |_, get, _| Some(Ok(get.get(doubled) / 2)),
        );
    })
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let sent = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&sent);
    let acts = Acts::new().with("notify", EffectClass::External, move |count: i64| {
        let counted = Arc::clone(&counted);
        async move {
            counted.fetch_add(1, Ordering::Relaxed);
            println!("  notify: {count} is even");
            Ok::<_, String>(Value::Null)
        }
    });
    let log = Arc::new(MemoryLog::new());
    let host = Host::new(log.clone(), counter(), acts);

    let mut main = host.root("rick", "main").await?;
    for call in 0..3 {
        let count: Result<i64, Value> = main
            .call("increment", &format!("inc-{call}"), &json!({}))
            .await?;
        println!("increment {call} -> {count:?}");
    }
    let again: Result<i64, Value> = main.call("increment", "inc-2", &json!({})).await?;
    println!(
        "retry inc-2 (same id) -> {again:?}, log head {}",
        main.get().head()
    );
    drop(main);

    let reopened = host.root("rick", "main").await?;
    let count = reopened
        .get()
        .named::<i64>("count")
        .expect("counter declares count");
    println!(
        "reopened from the log: count {count}, {} events, notify ran {}x",
        reopened.events().len(),
        sent.load(Ordering::Relaxed)
    );

    let mut a = host.root("rick", "lab").await?;
    let mut b = host.root("rick", "lab").await?;
    let _: Result<i64, Value> = a.call("increment", "a", &json!({})).await?;
    match b.call::<_, i64>("increment", "b", &json!({})).await {
        Err(error) => println!("second writer on rick/lab: {error}"),
        Ok(result) => println!("second writer on rick/lab unexpectedly wrote: {result:?}"),
    }

    let halting = host.clone().with_policy(Policy {
        steps: None,
        halt_at: Some(5),
    });
    let mut crashing = halting.root("morty", "main").await?;
    let _ = crashing.call::<_, i64>("increment", "m0", &json!({})).await;
    let _ = crashing.call::<_, i64>("increment", "m1", &json!({})).await;
    drop(crashing);
    let recovered = host.root("morty", "main").await?;
    for event in recovered.events() {
        println!("  morty/main #{}: {}", event.seq, event.body);
    }
    let child = host.root("rick", "main").await?.child("researcher").await?;
    let grandchild = child.child("fact-checker").await?;
    for allocated in host.threads("rick").await? {
        println!(
            "  rick thread {} name {} depth {}",
            allocated.thread, allocated.name, allocated.depth
        );
    }
    let _ = grandchild;
    Ok(())
}
