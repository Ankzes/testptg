#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
python3 -m unittest discover -s tests -p 'test_*.py' -v
cargo test --all-targets
cargo test --all-targets --features live-trading
cargo clippy --all-targets --all-features
cargo build --release
if command -v cargo-audit >/dev/null 2>&1; then cargo audit; else echo 'cargo-audit not installed; dependency advisory audit not run'; fi
printf '\nDefault build is read-only/paper/replay; no real orders were submitted.\n'
