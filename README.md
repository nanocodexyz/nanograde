# nanograde

[Tardigrade](https://tardigrade.sh)'s idea, *behavior = f(log)*, rebuilt in Rust on nanocode primitives. An agent harness is a set of small components over one immutable event log: durable atoms fold the log into state, effect atoms propose actions from that state, and the runtime runs the actions and appends their outcomes.

| Tardigrade | nanograde | nanocode primitive |
| --- | --- | --- |
| event log | a thread's rows | `nanocode_turnlog::LogHost` scope (`MemoryLog`, `SqlLog`, `FileLog`) |
| `durableAtom`, `.family`, `.log` | `Builder::durable`, `family`, `log` | a pure fold over the scope's rows |
| `atom(get => …)` | `Builder::derived` | |
| `effectAtom` | `Builder::effect` → `Proposal` | keyed, so a proposal lands once |
| `act` + layer | `Acts::with(name, EffectClass, fn)` | `nanocode_turnlog::EffectClass` |
| `actorMethod` + idempotency key | `Builder::method`, `Thread::invoke(method, id, input)` | `MethodCalled` row |
| root and child threads, supervisor log | `Host::root`, `Thread::child`, `Host::threads` | `child_scope_key`, a supervisor scope |
| durable object per thread | one writer per thread | an append to a taken seq is `StoreError::Fenced` |
| actor checker | `check::check`, `check::trajectory` | seeded runs with injected crashes, rules over every prefix |
| `Agent.make`, `compact`, tools | `agent::agent(builder, Spec)` | model act over `nanocode-backend-claude-client` |

## Recovery

A crash between `ActRequested` and its outcome is resolved by the act's class when the thread reopens. `None` and `Idempotent` acts run again. `External` acts get `ActUncertain` and never silently replay, so the agent tells the model the call may or may not have happened.

## Simulator

`nanograde-sim` drives two actors through seeded runs: a job world with acts of every effect class that fail at random, and a Claude-shaped agent on a scripted model with tools of every class and compaction. Each run injects crashes (including mid-batch, after acts ran but before their outcomes landed), stale second writers, id retries and id reuse, and checks after every step that:

- a thread is its log, and reopening folds the same events and state
- an External act runs at most once, and settle closes every act
- a retried call returns its first outcome, and a call id names one input
- a stale writer is fenced, and a proposal lands once
- every call completes, every message is answered, and every tool call is answered once

Each invariant has a mutation in `src/sim.rs` that `--canaries` shows it catches.

```sh
cargo run --release --bin nanograde-sim -- --seeds 256    # green, with what the runs reached
cargo run --release --bin nanograde-sim -- --canaries     # every mutation is caught
cargo run --release --bin nanograde-sim -- --seed 17      # replay one seed
scripts/sweep.sh 16384                                    # all cores
scripts/check                                             # the gate
```

## Examples

```sh
cargo run --release --example counter           # atoms, acts, retries by id, replay, fencing, crash, child threads
cargo run --release --example factory           # the checker on Tardigrade's paperclip factory, unguarded vs guarded
ANTHROPIC_API_KEY=… cargo run --release --example agent .   # a Claude agent with file tools, crashed and resumed
cargo run --release --example replay 200000     # write and reopen throughput
```
