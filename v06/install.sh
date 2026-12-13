#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
if [[ -f "${HOME}/.cargo/env" ]] && ! command -v cargo >/dev/null; then
    source "${HOME}/.cargo/env"
fi
for tool in cargo rustc rustfmt cargo-clippy python3 cc flock sha256sum; do
    command -v "$tool" >/dev/null || { echo "Missing $tool (see README-RU.md)" >&2; exit 1; }
done
bash build-and-check.sh
