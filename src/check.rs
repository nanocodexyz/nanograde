use std::sync::Arc;

use serde_json::Value;

use crate::act::Acts;
use crate::actor::Actor;
use crate::event::Event;
use crate::graph::Get;
use crate::thread::{Error, Host, Policy};
use nanocode_turnlog::MemoryLog;

#[derive(Clone, Debug)]
pub struct Rng(u64);

impl Rng {
    #[must_use]
    pub const fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn draw(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, bound: u64) -> u64 {
        assert!(bound > 0, "a draw has at least one outcome");
        self.draw() % bound
    }

    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len() as u64) as usize]
    }
}

type Holds = Arc<dyn Fn(&[Event]) -> bool + Send + Sync>;

#[derive(Clone)]
pub struct Rule {
    pub name: String,
    holds: Holds,
}

pub fn rule(name: &str, holds: impl Fn(&[Event]) -> bool + Send + Sync + 'static) -> Rule {
    Rule {
        name: name.to_owned(),
        holds: Arc::new(holds),
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Plan {
    pub runs: u64,
    pub calls: u64,
    pub crash_one_in: Option<u64>,
    pub steps: Option<usize>,
}

#[derive(Clone, Debug)]
pub struct Run {
    pub seed: u64,
    pub calls: Vec<(String, Value)>,
    pub crashes: Vec<u64>,
    pub events: Vec<Event>,
}

#[derive(Debug)]
pub struct Violation {
    pub rule: String,
    pub seq: u64,
    pub run: Run,
}

pub type Next = dyn Fn(&mut Rng, &Get<'_>) -> Option<(String, Value)> + Send + Sync;

pub async fn trajectory(
    actor: &Actor,
    acts: &(dyn Fn(u64) -> Acts + Send + Sync),
    next: &Next,
    seed: u64,
    plan: Plan,
) -> Result<Run, Error> {
    let mut rng = Rng::new(seed);
    let log = Arc::new(MemoryLog::new());
    let host = Host::new(log, actor.clone(), acts(rng.draw())).with_policy(Policy {
        steps: plan.steps,
        halt_at: None,
    });
    let mut thread = host.root("check", "main").await?;
    let mut run = Run {
        seed,
        calls: Vec::new(),
        crashes: Vec::new(),
        events: Vec::new(),
    };
    for call in 0..plan.calls {
        let Some((method, input)) = next(&mut rng, &thread.get()) else {
            break;
        };
        run.calls.push((method.clone(), input.clone()));
        let id = format!("call-{call}");
        let crash = plan.crash_one_in.is_some_and(|odds| rng.below(odds) == 0);
        if crash {
            let halt = thread.get().head() + 1 + rng.below(4);
            let halting = host.clone().with_policy(Policy {
                steps: plan.steps,
                halt_at: Some(halt),
            });
            let mut doomed = halting.open(thread.coordinate().clone()).await?;
            match doomed.invoke(&method, &id, input.clone()).await {
                Err(Error::Halted { head }) => run.crashes.push(head),
                other => {
                    other?;
                }
            }
            thread = host.open(thread.coordinate().clone()).await?;
        }
        thread.invoke(&method, &id, input).await?;
    }
    run.events = thread.events().to_vec();
    Ok(run)
}

pub async fn check(
    actor: &Actor,
    acts: &(dyn Fn(u64) -> Acts + Send + Sync),
    next: &Next,
    rules: &[Rule],
    seed: u64,
    plan: Plan,
) -> Result<Result<u64, Violation>, Error> {
    let mut seeds = Rng::new(seed);
    for _ in 0..plan.runs {
        let seed = seeds.draw();
        let run = trajectory(actor, acts, next, seed, plan).await?;
        for end in 1..=run.events.len() {
            if let Some(broken) = rules.iter().find(|rule| !(rule.holds)(&run.events[..end])) {
                return Ok(Err(Violation {
                    rule: broken.name.clone(),
                    seq: run.events[end - 1].seq,
                    run,
                }));
            }
        }
    }
    Ok(Ok(plan.runs))
}
