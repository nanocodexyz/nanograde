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

## Examples

```sh
cargo run --release --example counter           # atoms, acts, retries by id, replay, fencing, crash, child threads
cargo run --release --example factory           # the checker on Tardigrade's paperclip factory, unguarded vs guarded
ANTHROPIC_API_KEY=… cargo run --release --example agent .   # a Claude agent with file tools, crashed and resumed
cargo run --release --example replay 200000     # write and reopen throughput
```
