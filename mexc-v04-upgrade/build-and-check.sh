#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
rm -f .v04-build-ok
# Cargo.lock from v0.3 is copied; package version change updates its root entry.
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"
cargo fmt --all
cargo check --all-targets
cargo test --locked --all-targets
# Do not hide lint failures; known structural lint allowances live in the repaired v0.3.
cargo clippy --locked --all-targets -- -D warnings
cargo build --locked --release
python3 -m py_compile auto_paper.py
# No live feature passed. No exchange API credentials needed for build.
sha256sum target/release/mexc-spread > .v04-build-ok
printf '\nBUILD AND TEST GATE PASSED. Now run public probe or auto_paper.py.\n'
