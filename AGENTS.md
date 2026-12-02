# nanograde

Tardigrade-style agent harnesses on nanocode's Rust crates: atoms, acts and actors over one turnlog scope per thread.

## Code

- Keep code simple and changes small. Match the surrounding code.
- No code comments, doc comments or tests. Checks live in the simulator.
- Build on nanocode crates (pinned by rev in Cargo.toml) rather than reimplementing what they hold: logs are `nanocode_turnlog::LogHost` scopes, effect classes are `nanocode_turnlog::EffectClass`, models go through nanocode's backend clients.
- Never silently replay an External act: recovery marks it ActUncertain.

## Simulator

- `src/bin/nanograde-sim.rs` is deterministic: every run is a seed, acts answer at once, and a failure replays with `--seed N`.
- A new invariant comes with a mutation in `src/sim.rs`, placed where the code it guards lives, that `--canaries` shows the invariant catches.
- `scripts/check` is the gate: fmt, clippy with warnings denied, a sim run, every canary and the factory checker. `scripts/sweep.sh [seeds] [steps]` runs a wide sweep across cores.
