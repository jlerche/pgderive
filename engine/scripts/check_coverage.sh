#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/gate_tee.sh
profile=${PGDERIVE_CHECK_PROFILE:-full}
case "$profile" in
    core) export PGDERIVE_S3_LATENCY_SCALE=0 ;;
    full) ;;
    *) printf 'Invalid check profile: %s\n' "$profile" >&2; exit 2 ;;
esac
mkdir -p artifacts/coverage
output=$(mktemp -d "$PWD/artifacts/coverage/run-XXXXXXXX")
printf 'Coverage evidence: %s\n' "$output"
exec > >("$gate_tee" "$output/gate.log") 2>&1
export CARGO_TARGET_DIR="$PWD/target/llvm-cov-target"
# Discard previous counters while retaining Cargo's instrumented build cache.
cargo llvm-cov clean --profraw-only
export PGDERIVE_GATE_BUILD="$output/build/manifest.json"
PGDERIVE_COVERAGE=1 ./scripts/build_gate.sh "$output/build"
source "$output/build/coverage.env"
# Always execute the checked-in oracles, regardless of benchmark shell settings.
unset PGDERIVE_SEMANTICS_REPLAY PGDERIVE_FAST_REPLAY PGDERIVE_FAST_REPORT
export PGDERIVE_SEMANTICS_REPORT="$output/semantics.json"
# Units use no live PostgreSQL. Both phases must stop before generating reports.
PGDERIVE_GATE_REPLICATION=1 PGDERIVE_COVERAGE=1 ./scripts/check_worker.sh &
live_pid=$!
# Even a unit/oracle failure must await live cleanup and evidence preservation.
trap 'wait "$live_pid" || true' EXIT
cargo test --locked --all-targets --all-features --profile gate | "$gate_tee" "$output/unit-tests.log"
python3 scripts/check_semantics_report.py "$output/semantics.json" "$output/unit-tests.log"
wait "$live_pid"
trap - EXIT
report=(cargo llvm-cov report --profile gate --ignore-filename-regex '/tests(/|\.rs$)'
    --json --output-path "$output/coverage.json")
report_status=0
"${report[@]}" --fail-under-lines 80 || report_status=$?
if (( report_status )) && [[ ! -s "$output/coverage.json" ]]; then
    # Retain diagnostics when the threshold fails before LLVM writes JSON.
    "${report[@]}" || true
fi
if [[ -s "$output/coverage.json" ]]; then
    python3 - "$output/coverage.json" <<'PYTHON' | "$gate_tee" "$output/summary.txt" || (( report_status ))
import json
import pathlib
import sys

totals = json.loads(pathlib.Path(sys.argv[1]).read_text())['data'][0]['totals']
for kind in ('lines', 'functions', 'regions'):
    count = totals[kind]
    print(f"{kind.title()} covered: {count['covered']}/{count['count']} ({count['percent']:.2f}%)")
PYTHON
elif (( report_status == 0 )); then
    printf 'Coverage JSON was not written\n' >&2
    exit 1
fi
exit "$report_status"
