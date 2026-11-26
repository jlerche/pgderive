#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p artifacts/control-plane
evidence=$(mktemp -d "$PWD/artifacts/control-plane/run-XXXXXXXX")
printf 'Control plane evidence: %s\n' "$evidence"

export CARGO_TARGET_DIR="$PWD/target/control-plane-coverage"
source <(cargo llvm-cov show-env --sh)
# Discard stale API binaries so coverage only counts the current source.
cargo llvm-cov clean --workspace
cargo build --locked -p pgderive-api

# Package the instrumented executable with the same ELF closure used by the
# engine's runtime packager, so host and container libc versions can differ.
coverage_image="pgderive-api-coverage-$$"
python3 - "$CARGO_TARGET_DIR/debug/pgderive-api" "$evidence/runtime" <<'PYTHON'
import pathlib
import shutil
import sys
sys.path.insert(0, "engine/scripts")
from build_container import copy_libraries

binary, output = map(pathlib.Path, sys.argv[1:])
root = output / "rootfs"
executable = root / "usr/local/bin/pgderive-api"
executable.parent.mkdir(parents=True)
shutil.copy2(binary, executable)
(output / "runtime-libraries.log").write_text(copy_libraries(binary, root))
(root / "etc").mkdir(exist_ok=True)
(root / "etc/nsswitch.conf").write_text("hosts: files dns\n")
certs = root / "etc/ssl/certs"
certs.mkdir(parents=True)
shutil.copyfile("/etc/ssl/certs/ca-certificates.crt", certs / "ca-certificates.crt")
(output / "Dockerfile").write_text(
    'FROM scratch\nCOPY rootfs/ /\nUSER 10001:10001\nSTOPSIGNAL SIGINT\n'
    'ENTRYPOINT ["/usr/local/bin/pgderive-api"]\n'
)
PYTHON
cleanup_image() {
    docker image rm "$coverage_image" >> "$evidence/cleanup.log" 2>&1 || true
}
trap cleanup_image EXIT
docker build --network=none -t "$coverage_image" "$evidence/runtime" > "$evidence/runtime-build.log" 2>&1

cat > "$evidence/compose.yaml" <<YAML
services:
  envoy:
    ports: !override
      - "127.0.0.1::8080"
  worker:
    build: !reset null
    image: "$coverage_image"
    volumes:
      - "$evidence/profiles:/coverage"
    environment:
      LLVM_PROFILE_FILE: /coverage/worker-%p.profraw
  api:
    build: !reset null
    image: "$coverage_image"
    volumes:
      - "$evidence/profiles:/coverage"
    environment:
      LLVM_PROFILE_FILE: /coverage/api-%p.profraw
YAML

# The coverage build writes as the API container's unprivileged UID.
mkdir "$evidence/profiles"
chmod 1777 "$evidence/profiles"
compose=(docker compose -p "pgderive-control-plane-check-$$" -f compose.yaml -f "$evidence/compose.yaml")
cleanup() {
    "${compose[@]}" logs --no-color > "$evidence/compose.log" || true
    "${compose[@]}" down > "$evidence/cleanup.log" 2>&1
    cleanup_image
}
trap cleanup EXIT
"${compose[@]}" up -d --no-deps envoy
address=$("${compose[@]}" port envoy 8080)
export PGDERIVE_HTTP_PORT="${address##*:}"
"${compose[@]}" up --build -d
for ((attempt = 0; attempt < 30; attempt++)); do
    if curl --silent --fail --output /dev/null "http://localhost:$PGDERIVE_HTTP_PORT/api/auth/ok"; then
        break
    fi
    sleep 1
done
export PGDERIVE_TEST_SOURCE_CONTAINER=$("${compose[@]}" ps -q source-db)
export PGDERIVE_TEST_WORKER_CONTAINER=$("${compose[@]}" ps -q worker)
python3 scripts/check_control_plane.py
source_state=$("${compose[@]}" exec -T source-db psql -U postgres -d pgderive_fixture -Atc     "SELECT (SELECT count(*) FROM public.orders), (SELECT count(*) FROM pg_replication_slots)")
printf '%s\n' "$source_state" > "$evidence/source-state.txt"
[[ "$source_state" =~ ^1\|[1-9][0-9]*$ ]]
"${compose[@]}" stop worker api
cp "$evidence"/profiles/*.profraw "$CARGO_TARGET_DIR/"
cargo llvm-cov report --fail-under-lines 80 | tee "$evidence/coverage.txt"
