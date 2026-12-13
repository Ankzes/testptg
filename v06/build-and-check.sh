#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
exec 9>.build.lock.tmp
flock -n 9 || { echo "Build already running" >&2; exit 1; }
rm -f .v04-build-ok
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"
cargo fmt --all -- --check
cargo check --locked --all-targets
cargo test --locked --all-targets
cargo clippy --locked --all-targets -- -D warnings
python3 -m unittest discover -s tests
python3 -m unittest test_scanner test_scan_v042 test_adaptive
cargo build --locked --release
sha256sum target/release/mexc-spread > .v04-build-ok.tmp
sha256sum -c .v04-build-ok.tmp
mv .v04-build-ok.tmp .v04-build-ok
