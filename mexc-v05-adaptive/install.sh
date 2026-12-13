#!/usr/bin/env bash
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd)
project=${1:-/root/mexc-spread-rs-v04}
cd -- "$project"
for f in Cargo.toml config.json scan_v042.py scan_v041.py auto_paper.py build-and-check.sh; do
  [[ -f "$f" ]] || { echo "Missing $project/$f; use current v0.4.2 directory" >&2; exit 2; }
done
[[ -x target/release/mexc-spread ]] || { echo 'Missing release binary' >&2; exit 2; }
for f in adaptive_paper.py patch_hold.py; do
  if [[ -e "$f" ]] && ! cmp -s -- "$here/$f" "$f"; then
    echo "Existing $f differs; back it up manually first" >&2; exit 2
  fi
done
# Validate against user's installed dependency modules before copying anything.
python3 -c 'import scan_v042 as s; assert all(hasattr(s,x) for x in ("discover","shortlist","market_data","classify","probe","paper_config")); assert s.base.build_verified(s.ROOT/"target/release/mexc-spread",s.ROOT/".v04-build-ok")' || { echo 'Dependency or build marker check failed; run build-and-check.sh' >&2; exit 2; }
for f in adaptive_paper.py patch_hold.py; do
  if [[ ! -e "$f" ]]; then install -m 0644 -- "$here/$f" "$f"; fi
done
python3 -m py_compile adaptive_paper.py patch_hold.py
printf '\nInstalled only adaptive_paper.py and patch_hold.py. Existing Rust, config and state unchanged.\n'
