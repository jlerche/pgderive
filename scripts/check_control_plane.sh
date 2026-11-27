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

python3 - "$evidence" <<'PYTHON'
import pathlib
import sys
sys.path.insert(0,"engine/scripts")
from query_postgres_tls_harness import certificates
root=pathlib.Path(sys.argv[1])
for directory,host in [("tls","tls-source-db"),("untrusted","tls-untrusted-db")]:
    target=root/directory
    target.mkdir()
    certificates(target,host)
    (target/"pg_hba.conf").write_text("local all all trust\nhostnossl all all 0.0.0.0/0 reject\nhostnossl all all ::/0 reject\nhostssl all all 0.0.0.0/0 scram-sha-256\nhostssl all all ::/0 scram-sha-256\n")
PYTHON

cat > "$evidence/compose.yaml" <<YAML
services:
  mailpit:
    ports: !override
      - "127.0.0.1::8025"
  envoy:
    ports: !override
      - "127.0.0.1::8080"
  credential-key:
    build: !reset null
    image: "$coverage_image"
    volumes:
      - "$evidence/profiles:/coverage"
    environment:
      LLVM_PROFILE_FILE: /coverage/key-%p.profraw
  worker:
    build: !reset null
    image: "$coverage_image"
    volumes:
      - "$evidence/profiles:/coverage"
      - "$evidence/tls/ca.pem:/run/pgderive-ca.pem:ro"
    environment:
      PGDERIVE_PG_CA_FILE: /run/pgderive-ca.pem
      LLVM_PROFILE_FILE: /coverage/worker-%p.profraw
  api:
    build: !reset null
    image: "$coverage_image"
    volumes:
      - "$evidence/profiles:/coverage"
      - "$evidence/tls/ca.pem:/run/pgderive-ca.pem:ro"
    environment:
      PGDERIVE_PG_CA_FILE: /run/pgderive-ca.pem
      LLVM_PROFILE_FILE: /coverage/api-%p.profraw
  tls-source-db: &tls_source
    image: postgres:17
    environment:
      POSTGRES_PASSWORD: local_tls
      POSTGRES_DB: pgderive_fixture
    entrypoint:
      - sh
      - -c
      - |
        cp /certs/server.key /tmp/server.key
        chown postgres:postgres /tmp/server.key
        chmod 600 /tmp/server.key
        exec /usr/local/bin/docker-entrypoint.sh postgres -c ssl=on -c ssl_cert_file=/certs/server.pem -c ssl_key_file=/tmp/server.key -c hba_file=/certs/pg_hba.conf -c client_connection_check_interval=100ms -c wal_level=logical -c max_replication_slots=32 -c max_wal_senders=32
    tmpfs: [/var/lib/postgresql/data]
    volumes:
      - "$evidence/tls:/certs:ro"
      - "$PWD/deploy/local/query-fixture.sql:/docker-entrypoint-initdb.d/fixture.sql:ro"
    networks:
      default:
        aliases: [tls-wrong-host]
    healthcheck:
      test: [CMD-SHELL, "pg_isready -U postgres -d pgderive_fixture"]
      interval: 2s
      retries: 30
  tls-untrusted-db:
    <<: *tls_source
    volumes:
      - "$evidence/untrusted:/certs:ro"
      - "$PWD/deploy/local/query-fixture.sql:/docker-entrypoint-initdb.d/fixture.sql:ro"
    networks: [default]
YAML

# The coverage build writes as the API container's unprivileged UID.
mkdir "$evidence/profiles"
chmod 1777 "$evidence/profiles"
compose=(docker compose -p "pgderive-control-plane-check-$$" -f compose.yaml -f "$evidence/compose.yaml")
cleanup() {
    "${compose[@]}" logs --no-color > "$evidence/compose.log" || true
    "${compose[@]}" down --volumes > "$evidence/cleanup.log" 2>&1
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
mail_address=$("${compose[@]}" port mailpit 8025)
export PGDERIVE_MAIL_PORT="${mail_address##*:}"
export PGDERIVE_TEST_MAIL_CONTAINER=$("${compose[@]}" ps -q mailpit)
export PGDERIVE_TEST_AUTH_SERVICE_CONTAINER=$("${compose[@]}" ps -q auth)
export PGDERIVE_TEST_AUTH_CONTAINER=$("${compose[@]}" ps -q auth-db)
export PGDERIVE_TEST_API_CONTAINER=$("${compose[@]}" ps -q api)
export PGDERIVE_TEST_CONTROL_CONTAINER=$("${compose[@]}" ps -q control-db)
export PGDERIVE_TEST_SOURCE_CONTAINER=$("${compose[@]}" ps -q source-db)
export PGDERIVE_TEST_WORKER_CONTAINER=$("${compose[@]}" ps -q worker)
export PGDERIVE_TEST_TLS_SOURCE_CONTAINER=$("${compose[@]}" ps -q tls-source-db)
python3 scripts/check_control_plane.py
source_state=$("${compose[@]}" exec -T source-db psql -U postgres -d pgderive_fixture -Atc     "SELECT (SELECT count(*) FROM public.orders), (SELECT count(*) FROM pg_replication_slots)")
printf '%s\n' "$source_state" > "$evidence/source-state.txt"
[[ "$source_state" =~ ^1\|[1-9][0-9]*$ ]]
"${compose[@]}" stop worker api
cp "$evidence"/profiles/*.profraw "$CARGO_TARGET_DIR/"
cargo llvm-cov report --fail-under-lines 80 | tee "$evidence/coverage.txt"
