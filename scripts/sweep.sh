#!/usr/bin/env bash
set -euo pipefail
seeds=${1:-4096}
steps=${2:-64}
jobs=${JOBS:-$(nproc)}
cargo build -q --release --bin nanograde-sim
per=$(( (seeds + jobs - 1) / jobs ))
seq 0 $((jobs - 1)) | xargs -P "$jobs" -I{} sh -c "./target/release/nanograde-sim --from \$(( {} * $per )) --seeds $per --steps $steps"
