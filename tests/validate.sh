#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
for test in tests/*_test.py; do [[ "$test" == tests/crash_test.py || "$test" == tests/playground_test.py ]] && continue; python3 "$test"; done
node --check assets/app.js
for script in deploy/*.sh tests/validate.sh; do bash -n "$script"; done
python3 -c 'import tomllib; tomllib.load(open("hookflow.example.toml","rb")); tomllib.load(open("Cargo.toml","rb"))'
if [[ ${1:-} == --static-only ]]; then echo 'Static/SQLite validation only; not release approval'; exit 0; fi
command -v cargo >/dev/null || { echo 'Cargo missing: release gate failed' >&2; exit 1; }
cargo test --locked
cargo build --release --locked
python3 tests/smoke.py
python3 tests/p0_smoke.py
python3 tests/crash_test.py
python3 tests/playground_test.py --isolated
python3 tests/rc5_e2e.py
