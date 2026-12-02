use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use nanograde::agent::{MODEL_ACT, Spec, Tool, Turn, agent};
use nanograde::check::Rng;
use nanograde::sim::{self, Mutation};
use nanograde::{
    ActState, Actor, Acts, Coordinate, EffectClass, Error, Host, LogHost, MemoryLog, Outcome,
    Policy, Proposal, StoreError, Thread, event, request,
};
use serde::Deserialize;
use serde_json::{Value, json};

static SEEN: [std::sync::atomic::AtomicU64; 6] =
    [const { std::sync::atomic::AtomicU64::new(0) }; 6];
const SEEN_NAMES: [&str; 6] = [
    "crashes",
    "uncertain acts",
    "fenced writers",
    "failed acts",
    "tool calls",
    "compactions",
];

fn saw(what: usize, count: u64) {
    SEEN[what].fetch_add(count, std::sync::atomic::Ordering::Relaxed);
}

fn tally(thread: &Thread) {
    for state in thread.get().acts().values() {
        match state {
            ActState::Uncertain { .. } => saw(1, 1),
            ActState::Failed { .. } => saw(3, 1),
            _ => {}
        }
    }
    for key in thread.get().acts().keys() {
        if key.starts_with("tool:") {
            saw(4, 1);
        }
        if key.starts_with("compact:") {
            saw(5, 1);
        }
    }
}

const POLLS: usize = 1 << 20;
const STEPS: usize = 4096;

fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..POLLS {
        if let Poll::Ready(value) = future.as_mut().poll(&mut cx) {
            return value;
        }
    }
    panic!("the simulated world answers every call without waiting")
}

#[derive(Debug)]
struct Broke {
    invariant: &'static str,
    detail: String,
}

type Checked<T = ()> = Result<T, Broke>;

fn broke(invariant: &'static str, detail: impl Into<String>) -> Broke {
    Broke {
        invariant,
        detail: detail.into(),
    }
}

fn ensure(holds: bool, invariant: &'static str, detail: impl FnOnce() -> String) -> Checked {
    if holds {
        Ok(())
    } else {
        Err(broke(invariant, detail()))
    }
}

fn ok<T>(result: Result<T, Error>, doing: &str) -> Checked<T> {
    result.map_err(|error| broke("calls succeed", format!("{doing}: {error}")))
}

fn digest(text: &str) -> u64 {
    text.bytes().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3)
    })
}

type Runs = Arc<Mutex<BTreeMap<String, u32>>>;

fn counted(acts: Acts, name: &'static str, class: EffectClass, seed: u64, runs: &Runs) -> Acts {
    let runs = Arc::clone(runs);
    acts.with(name, class, move |input: Value| {
        let runs = Arc::clone(&runs);
        async move {
            let job = input["job"].as_str().unwrap_or("").to_owned();
            *runs
                .lock()
                .expect("the run counter is never poisoned")
                .entry(format!("{name}:{job}"))
                .or_default() += 1;
            if Rng::new(seed ^ digest(&job)).below(5) == 0 {
                Err(format!("{name} refused {job}"))
            } else {
                Ok(json!({ "job": job, "by": name }))
            }
        }
    })
}

const CLASSES: [(&str, EffectClass); 3] = [
    ("pure", EffectClass::None),
    ("idem", EffectClass::Idempotent),
    ("ext", EffectClass::External),
];

#[derive(Deserialize)]
#[serde(tag = "type")]
enum Queued {
    JobQueued { job: String, act: String },
}

#[derive(Deserialize)]
#[serde(tag = "type")]
enum Audited {
    JobAudited { job: String },
}

#[derive(Clone, Deserialize)]
struct Job {
    job: String,
    act: String,
}

fn world() -> Actor {
    Actor::new("world", |builder| {
        let queued = builder.durable(
            "world.queued",
            BTreeMap::<String, String>::new(),
            |queued: &BTreeMap<String, String>, Queued::JobQueued { job, act }: &Queued| {
                let mut queued = queued.clone();
                queued.insert(job.clone(), act.clone());
                queued
            },
        );
        builder.durable(
            "world.audits",
            BTreeMap::<String, u32>::new(),
            |audits: &BTreeMap<String, u32>, Audited::JobAudited { job }: &Audited| {
                let mut audits = audits.clone();
                *audits.entry(job.clone()).or_default() += 1;
                audits
            },
        );
        builder.effect("world.run", move |get| {
            get.get(queued)
                .iter()
                .fold(Proposal::new(), |proposal, (job, act)| {
                    proposal.act(format!("job:{job}"), request(act, json!({ "job": job })))
                })
        });
        builder.effect("world.audit", move |get| {
            get.get(queued)
                .keys()
                .fold(Proposal::new(), |proposal, job| {
                    match get.act(&format!("job:{job}")) {
                        Some(state) if !state.open() => proposal.event(
                            format!("audit:{job}"),
                            event("JobAudited", json!({ "job": job })),
                        ),
                        _ => proposal,
                    }
                })
        });
        builder.method::<Job, String>(
            "job",
            |input, _| {
                vec![event(
                    "JobQueued",
                    json!({ "job": input.job, "act": input.act }),
                )]
            },
            |input, get, _| {
                let state = get.act(&format!("job:{}", input.job))?;
                if !get.emitted(&format!("audit:{}", input.job)) {
                    return None;
                }
                Some(Ok(match state {
                    ActState::Succeeded { .. } => "succeeded".to_owned(),
                    ActState::Failed { .. } => "failed".to_owned(),
                    ActState::Uncertain { .. } => "uncertain".to_owned(),
                    ActState::Requested { .. } => return None,
                }))
            },
        );
    })
}

fn rows(log: &MemoryLog, coordinate: &Coordinate) -> Checked<Vec<(u64, Value)>> {
    let rows = ok(
        block_on(log.load(&coordinate.thread)).map_err(Error::from),
        "load",
    )?;
    Ok(rows
        .into_iter()
        .map(|(seq, row)| (seq, serde_json::from_str(&row).expect("rows are JSON")))
        .collect())
}

fn mirrored(log: &MemoryLog, thread: &Thread) -> Checked {
    let stored = rows(log, thread.coordinate())?;
    let held: Vec<(u64, Value)> = thread
        .events()
        .iter()
        .map(|event| (event.seq, event.body.clone()))
        .collect();
    ensure(stored == held, "a thread is its log", || {
        format!(
            "log holds {} rows, the thread folded {}",
            stored.len(),
            held.len()
        )
    })
}

fn settled(thread: &Thread) -> Checked {
    let get = thread.get();
    let open: Vec<&String> = get
        .acts()
        .iter()
        .filter(|(_, state)| state.open())
        .map(|(key, _)| key)
        .collect();
    ensure(open.is_empty(), "settle closes every act", || {
        format!("open: {open:?}")
    })
}

fn external_once(runs: &Runs) -> Checked {
    let runs = runs.lock().expect("the run counter is never poisoned");
    let twice: Vec<(&String, &u32)> = runs
        .iter()
        .filter(|(key, _)| key.starts_with("ext:") || key.starts_with("send:"))
        .filter(|(_, count)| **count > 1)
        .collect();
    ensure(
        twice.is_empty(),
        "an external act runs at most once",
        || format!("{twice:?}"),
    )
}

fn same_fold(a: &Thread, b: &Thread) -> Checked {
    ensure(
        a.events() == b.events(),
        "reopening folds the same log",
        || {
            format!(
                "{} events live, {} reopened",
                a.events().len(),
                b.events().len()
            )
        },
    )?;
    let live = a.get();
    let again = b.get();
    ensure(
        live.named::<BTreeMap<String, String>>("world.queued") == again.named("world.queued")
            && live.named::<BTreeMap<String, u32>>("world.audits") == again.named("world.audits")
            && live.acts() == again.acts(),
        "reopening folds the same state",
        String::new,
    )
}

struct World {
    log: Arc<MemoryLog>,
    host: Host,
    thread: Thread,
    runs: Runs,
    calls: Vec<(String, Value, Outcome)>,
    minted: u64,
}

impl World {
    fn fresh(&mut self, rng: &mut Rng) -> (String, Value) {
        self.minted += 1;
        let (act, _) = *rng.pick(&CLASSES);
        (
            format!("c{}", self.minted),
            json!({ "job": format!("j{}", self.minted), "act": act }),
        )
    }

    fn finish(&mut self, id: String, input: Value) -> Checked {
        let outcome = ok(
            block_on(self.thread.invoke("job", &id, input.clone())),
            "job",
        )?;
        ensure(outcome != Outcome::Pending, "every call completes", || {
            format!("{id} {input}")
        })?;
        self.calls.push((id, input, outcome));
        Ok(())
    }

    fn step(&mut self, rng: &mut Rng) -> Checked {
        let coordinate = self.thread.coordinate().clone();
        match rng.below(10) {
            0..=3 => {
                let (id, input) = self.fresh(rng);
                self.finish(id, input)?;
            }
            4 if !self.calls.is_empty() => {
                let (id, input, first) = rng.pick(&self.calls).clone();
                let again = ok(block_on(self.thread.invoke("job", &id, input)), "retry")?;
                ensure(
                    again == first,
                    "a retried call returns its first outcome",
                    || format!("{id}: {first:?} then {again:?}"),
                )?;
            }
            5 if !self.calls.is_empty() => {
                let (id, _, _) = rng.pick(&self.calls).clone();
                let (_, other) = self.fresh(rng);
                let reused = block_on(self.thread.invoke("job", &id, other));
                ensure(
                    matches!(reused, Err(Error::IdReused { .. })),
                    "a call id names one input",
                    || format!("{id}: {reused:?}"),
                )?;
            }
            6 | 7 => {
                let (id, input) = self.fresh(rng);
                let halt = self.thread.get().head() + 1 + rng.below(6);
                let halting = self.host.clone().with_policy(Policy {
                    steps: Some(STEPS),
                    halt_at: Some(halt),
                });
                let mut doomed = ok(block_on(halting.open(coordinate.clone())), "open to crash")?;
                match block_on(doomed.invoke("job", &id, input.clone())) {
                    Ok(_) => {}
                    Err(Error::Halted { .. }) => saw(0, 1),
                    Err(error) => {
                        return Err(broke("calls succeed", format!("crashing call: {error}")));
                    }
                }
                self.thread = ok(block_on(self.host.open(coordinate)), "recover")?;
                self.finish(id, input)?;
            }
            8 => {
                let mut stale = ok(block_on(self.host.open(coordinate)), "open stale")?;
                let (id, input) = self.fresh(rng);
                self.finish(id, input)?;
                let (id, input) = self.fresh(rng);
                let late = block_on(stale.invoke("job", &id, input));
                if matches!(late, Err(Error::Store(StoreError::Fenced))) {
                    saw(2, 1);
                }
                ensure(
                    matches!(late, Err(Error::Store(StoreError::Fenced))),
                    "a stale writer is fenced",
                    || format!("{late:?}"),
                )?;
                mirrored(&self.log, &stale).or_else(|_| {
                    if late.is_err() {
                        Ok(())
                    } else {
                        Err(broke(
                            "a stale writer is fenced",
                            "it folded rows the log refused",
                        ))
                    }
                })?;
            }
            _ => {
                let reopened = ok(block_on(self.host.open(coordinate)), "reopen")?;
                same_fold(&self.thread, &reopened)?;
            }
        }
        mirrored(&self.log, &self.thread)?;
        settled(&self.thread)?;
        external_once(&self.runs)?;
        let audits = self
            .thread
            .get()
            .named::<BTreeMap<String, u32>>("world.audits")
            .unwrap_or_default();
        ensure(
            audits.values().all(|count| *count == 1),
            "a proposal lands once",
            || format!("{audits:?}"),
        )
    }
}

const TOOLS: [(&str, EffectClass); 3] = [
    ("look", EffectClass::None),
    ("save", EffectClass::Idempotent),
    ("send", EffectClass::External),
];

fn helper() -> Actor {
    Actor::new("helper", |builder| {
        agent(
            builder,
            Spec {
                model: "scripted".into(),
                max_tokens: 256,
                system: "Help.".into(),
                tools: TOOLS
                    .iter()
                    .map(|(name, _)| Tool {
                        name: (*name).into(),
                        description: (*name).into(),
                        input_schema: json!({ "type": "object" }),
                    })
                    .collect(),
                compact_at: Some(4096),
                admit: Vec::new(),
            },
        );
    })
}

fn model(seed: u64) -> Acts {
    Acts::new().with(MODEL_ACT, EffectClass::Idempotent, move |input: Value| async move {
        let messages = input["messages"].as_array().map_or(0, Vec::len) as u64;
        let mut rng = Rng::new(seed ^ digest(&input.to_string()));
        let summarizing = input.get("system").is_none();
        let content = if summarizing {
            json!([{ "type": "text", "text": format!("summary of {messages} messages") }])
        } else if messages > 24 || rng.below(4) == 0 {
            json!([{ "type": "text", "text": "done" }])
        } else {
            let calls = 1 + rng.below(3);
            let tag = rng.draw();
            Value::Array(
                (0..calls)
                    .map(|call| {
                        let (name, _) = *rng.pick(&TOOLS);
                        json!({ "type": "tool_use", "id": format!("t{tag:x}{call}"), "name": name, "input": { "job": format!("{tag:x}{call}") } })
                    })
                    .collect(),
            )
        };
        Ok::<_, String>(json!({ "content": content }))
    })
}

fn answered_once(thread: &Thread) -> Checked {
    let turns = thread
        .get()
        .named::<Arc<Vec<Turn>>>("agent.messages")
        .unwrap_or_default();
    let mut asked = BTreeSet::new();
    let mut results: BTreeMap<String, u32> = BTreeMap::new();
    for turn in turns.iter() {
        for block in turn.tool_uses() {
            asked.insert(block["id"].as_str().unwrap_or("").to_owned());
        }
        for block in turn.blocks().filter(|block| block["type"] == "tool_result") {
            *results
                .entry(block["tool_use_id"].as_str().unwrap_or("").to_owned())
                .or_default() += 1;
        }
    }
    let unanswered: Vec<&String> = asked
        .iter()
        .filter(|id| results.get(*id) != Some(&1))
        .collect();
    ensure(
        unanswered.is_empty(),
        "every tool call is answered once",
        || format!("{unanswered:?}"),
    )
}

fn converse(seed: u64, rng: &mut Rng, runs: &Runs, messages: u64) -> Checked {
    let acts = TOOLS.iter().fold(model(seed), |acts, (name, class)| {
        counted(acts, name, *class, seed, runs)
    });
    let log = Arc::new(MemoryLog::new());
    let host = Host::new(log.clone(), helper(), acts).with_policy(Policy {
        steps: Some(STEPS),
        halt_at: None,
    });
    let mut thread = ok(block_on(host.root("sim", "agent")), "open agent")?;
    for message in 0..messages {
        let id = format!("m{message}");
        let input = json!({ "text": format!("task {message}") });
        if rng.below(2) == 0 {
            let halt = thread.get().head() + 1 + rng.below(12);
            let halting = host.clone().with_policy(Policy {
                steps: Some(STEPS),
                halt_at: Some(halt),
            });
            let mut doomed = ok(
                block_on(halting.open(thread.coordinate().clone())),
                "open to crash",
            )?;
            match block_on(doomed.invoke("message", &id, input.clone())) {
                Ok(_) => {}
                Err(Error::Halted { .. }) => saw(0, 1),
                Err(error) => {
                    return Err(broke("calls succeed", format!("crashing message: {error}")));
                }
            }
            thread = ok(
                block_on(host.open(thread.coordinate().clone())),
                "recover agent",
            )?;
        }
        let outcome = ok(block_on(thread.invoke("message", &id, input)), "message")?;
        ensure(
            matches!(outcome, Outcome::Completed(_)),
            "every message is answered",
            || format!("{id}: {outcome:?}"),
        )?;
        mirrored(&log, &thread)?;
        settled(&thread)?;
        answered_once(&thread)?;
        external_once(runs)?;
    }
    tally(&thread);
    Ok(())
}

fn run(seed: u64, steps: u64) -> Checked {
    let mut rng = Rng::new(seed);
    let runs: Runs = Arc::default();
    let acts = CLASSES.iter().fold(Acts::new(), |acts, (name, class)| {
        counted(acts, name, *class, seed, &runs)
    });
    let log = Arc::new(MemoryLog::new());
    let host = Host::new(log.clone(), world(), acts).with_policy(Policy {
        steps: Some(STEPS),
        halt_at: None,
    });
    let thread = ok(block_on(host.root("sim", "main")), "open world")?;
    let mut world = World {
        log,
        host,
        thread,
        runs: Arc::clone(&runs),
        calls: Vec::new(),
        minted: 0,
    };
    for _ in 0..steps {
        world.step(&mut rng)?;
    }
    tally(&world.thread);
    converse(seed, &mut rng, &runs, 1 + steps / 8)
}

fn guarded(seed: u64, steps: u64) -> Checked {
    match catch_unwind(AssertUnwindSafe(|| run(seed, steps))) {
        Ok(result) => result,
        Err(panic) => Err(broke(
            "no invariant assertion fires",
            panic
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
                .unwrap_or_default(),
        )),
    }
}

struct Args {
    from: u64,
    seeds: u64,
    steps: u64,
    mutation: Option<Mutation>,
    canaries: bool,
}

fn args() -> Args {
    let mut args = Args {
        from: 0,
        seeds: 256,
        steps: 64,
        mutation: None,
        canaries: false,
    };
    let mut given = std::env::args().skip(1);
    while let Some(flag) = given.next() {
        let mut value = || {
            given
                .next()
                .unwrap_or_else(|| panic!("{flag} takes a value"))
        };
        match flag.as_str() {
            "--from" => args.from = value().parse().expect("--from is a number"),
            "--seed" => {
                args.from = value().parse().expect("--seed is a number");
                args.seeds = 1;
            }
            "--seeds" => args.seeds = value().parse().expect("--seeds is a number"),
            "--steps" => args.steps = value().parse().expect("--steps is a number"),
            "--mutation" => {
                let name = value();
                args.mutation = Some(
                    Mutation::parse(&name).unwrap_or_else(|| panic!("no mutation is named {name}")),
                );
            }
            "--canaries" => args.canaries = true,
            other => panic!(
                "unknown flag {other}: --from N --seed N --seeds N --steps N --mutation NAME --canaries"
            ),
        }
    }
    args
}

fn hunt(mutation: Mutation, args: &Args) -> Option<(u64, Broke)> {
    sim::set(Some(mutation));
    let caught = (args.from..args.from + args.seeds)
        .find_map(|seed| guarded(seed, args.steps).err().map(|broke| (seed, broke)));
    sim::set(None);
    caught
}

fn main() {
    std::panic::set_hook(Box::new(|_| {}));
    let args = args();
    let started = Instant::now();
    let mutations: Vec<Mutation> = if args.canaries {
        Mutation::ALL.to_vec()
    } else {
        args.mutation.into_iter().collect()
    };
    if mutations.is_empty() {
        for seed in args.from..args.from + args.seeds {
            if let Err(broke) = guarded(seed, args.steps) {
                println!("red   seed {seed}: {} ({})", broke.invariant, broke.detail);
                std::process::exit(1);
            }
        }
        let seen: Vec<String> = SEEN
            .iter()
            .zip(SEEN_NAMES)
            .map(|(count, name)| {
                format!(
                    "{} {name}",
                    count.load(std::sync::atomic::Ordering::Relaxed)
                )
            })
            .collect();
        println!(
            "green {} seeds from {} x {} steps, every invariant held ({:?}): {}",
            args.seeds,
            args.from,
            args.steps,
            started.elapsed(),
            seen.join(", ")
        );
        return;
    }
    let mut escaped = false;
    for mutation in mutations {
        let started = Instant::now();
        match hunt(mutation, &args) {
            Some((seed, broke)) => println!(
                "green canary {:<22} caught at seed {seed} by \"{}\" ({:?})",
                mutation.name(),
                broke.invariant,
                started.elapsed()
            ),
            None => {
                escaped = true;
                println!(
                    "red   canary {:<22} escaped {} seeds ({:?})",
                    mutation.name(),
                    args.seeds,
                    started.elapsed()
                );
            }
        }
    }
    if escaped {
        std::process::exit(1);
    }
}
