#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source engine/scripts/gate_tee.sh
source engine/scripts/check_parallel.sh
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
auth_image="pgderive-auth-check-$$"
dashboard_image="pgderive-dashboard-check-$$"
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
(root / "var/tmp").mkdir(parents=True, exist_ok=True)
(root / "var/tmp").chmod(0o1777)
(root / "etc/nsswitch.conf").write_text("hosts: files dns\n")
certs = root / "etc/ssl/certs"
certs.mkdir(parents=True)
shutil.copyfile("/etc/ssl/certs/ca-certificates.crt", certs / "ca-certificates.crt")
(output / "Dockerfile").write_text(
    'FROM scratch\nCOPY rootfs/ /\nUSER 10001:10001\nSTOPSIGNAL SIGINT\n'
    'ENTRYPOINT ["/usr/local/bin/pgderive-api"]\n'
)
PYTHON
cleanup_images() {
    docker image rm "$coverage_image" "$auth_image" "$dashboard_image" >> "$evidence/cleanup.log" 2>&1 || true
}
trap cleanup_images EXIT
docker build --network=none -t "$coverage_image" "$evidence/runtime" > "$evidence/runtime-build.log" 2>&1

python3 - "$evidence" <<'PYTHON'
import pathlib
import sys
sys.path.insert(0,"engine/scripts")
from harness_tls import certificates
root=pathlib.Path(sys.argv[1])
for directory,host in [("tls","tls-source-db"),("untrusted","tls-untrusted-db")]:
    target=root/directory
    target.mkdir()
    certificates(target,host)
    (target/"pg_hba.conf").write_text("local all all trust\nhostnossl all all 0.0.0.0/0 reject\nhostnossl all all ::/0 reject\nhostssl all all 0.0.0.0/0 scram-sha-256\nhostssl all all ::/0 scram-sha-256\n")
PYTHON

write_compose_override() {
local output=$1
cat > "$output/compose.yaml" <<YAML
services:
  auth:
    image: "$auth_image"
  auth-migrate:
    image: "$auth_image"
  dashboard:
    image: "$dashboard_image"
  mailpit:
    ports: !override
      - "127.0.0.1::8025"
  source-db:
    ports:
      - "127.0.0.1::5432"
  envoy:
    ports: !override
      - "127.0.0.1::8080"
  credential-key:
    build: !reset null
    image: "$coverage_image"
    volumes:
      - "$output/profiles:/coverage"
    environment:
      LLVM_PROFILE_FILE: /coverage/key-%p-%m.profraw
  worker:
    build: !reset null
    image: "$coverage_image"
    volumes:
      - "$output/profiles:/coverage"
      - "$evidence/tls/ca.pem:/run/pgderive-ca.pem:ro"
    environment:
      PGDERIVE_PG_CA_FILE: /run/pgderive-ca.pem
      LLVM_PROFILE_FILE: /coverage/worker-%p-%m.profraw
      PGDERIVE_WORKER_POLL_INTERVAL_MS: "250"
      TOKIO_WORKER_THREADS: "2"
  api:
    build: !reset null
    image: "$coverage_image"
    volumes:
      - "$output/profiles:/coverage"
      - "$evidence/tls/ca.pem:/run/pgderive-ca.pem:ro"
    environment:
      PGDERIVE_PG_CA_FILE: /run/pgderive-ca.pem
      LLVM_PROFILE_FILE: /coverage/api-%p-%m.profraw
      PGDERIVE_MONITOR_INTERVAL_MS: "750"
      TOKIO_WORKER_THREADS: "2"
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
}

run_lane() (
    local lane=$1
    local output="$evidence/$lane"
    mkdir -p "$output/profiles"
    chmod 1777 "$output/profiles"
    write_compose_override "$output"
    if [[ "$lane" == placement ]]; then
        export PGDERIVE_WORKER_MAX_QUERIES=6
    elif [[ "$lane" == benchmark ]]; then
        export PGDERIVE_WORKER_MAX_QUERIES=50
        sed -i '/^  source-db:$/a\    command: ["postgres", "-c", "wal_level=logical", "-c", "max_replication_slots=64", "-c", "max_wal_senders=64", "-c", "max_connections=600", "-c", "max_slot_wal_keep_size=${PGDERIVE_SOURCE_SLOT_WAL_LIMIT:-512MB}"]' "$output/compose.yaml"
        cat >> "$output/compose.yaml" <<YAML
  control-db:
    command: ["postgres", "-c", "max_connections=600"]
YAML
    fi
    local project="pgderive-control-plane-check-$$-$lane"
    local -a compose=(docker compose -p "$project" -f compose.yaml -f "$output/compose.yaml")
    local lane_completed=0
    cleanup_lane() {
        "${compose[@]}" logs --no-color > "$output/compose.log" || true
        local -a shutdown=()
        # On success the instrumented processes have already stopped and saved coverage.
        if (( lane_completed )); then
            shutdown=(--timeout 0)
        fi
        "${compose[@]}" down --volumes "${shutdown[@]}" > "$output/cleanup.log" 2>&1
    }
    trap cleanup_lane EXIT

    local -a extra=()
    case "$lane" in
        access|connections|benchmark|placement|queries|lifecycle|worker-restart|operations|rotation) extra+=(worker) ;;
        tls) extra+=(worker tls-source-db tls-untrusted-db) ;;
    esac
    local -a infrastructure=(envoy mailpit auth-db control-db source-db credential-key)
    local -a application=(api auth)
    if [[ "$lane" == tls ]]; then
        infrastructure+=(tls-source-db tls-untrusted-db)
    elif [[ "$lane" == recovery || "$lane" == access ]]; then
        infrastructure+=(dashboard)
        application+=(dashboard)
    fi
    # Begin independent services while Docker allocates Envoy's host port.
    # Auth and the API need that port in their origin configuration.
    "${compose[@]}" up --no-build -d --no-deps "${infrastructure[@]}"
    local address
    address=$("${compose[@]}" port envoy 8080)
    export PGDERIVE_HTTP_PORT="${address##*:}"
    "${compose[@]}" up --no-build -d "${application[@]}" "${extra[@]}"
    local ready_deadline=$((SECONDS+30))
    until curl --silent --fail --output /dev/null "http://localhost:$PGDERIVE_HTTP_PORT/api/auth/ok"; do
        (( SECONDS < ready_deadline )) || return 1
        sleep .25
    done
    local listing service container mail_address source_address
    listing=$(docker ps --filter "label=com.docker.compose.project=$project"         --format '{{.Label "com.docker.compose.service"}} {{.ID}}')
    local -A containers=()
    while read -r service container; do
        containers["$service"]=$container
    done <<< "$listing"
    mail_address=$(docker port "${containers[mailpit]}" 8025/tcp)
    source_address=$(docker port "${containers[source-db]}" 5432/tcp)
    export PGDERIVE_MAIL_PORT="${mail_address##*:}"
    export PGDERIVE_TEST_SOURCE_PORT="${source_address##*:}"
    export PGDERIVE_TEST_MAIL_CONTAINER="${containers[mailpit]}"
    export PGDERIVE_TEST_AUTH_SERVICE_CONTAINER="${containers[auth]}"
    export PGDERIVE_TEST_AUTH_CONTAINER="${containers[auth-db]}"
    export PGDERIVE_TEST_API_CONTAINER="${containers[api]}"
    export PGDERIVE_TEST_CONTROL_CONTAINER="${containers[control-db]}"
    export PGDERIVE_TEST_SOURCE_CONTAINER="${containers[source-db]}"
    export PGDERIVE_TEST_WORKER_CONTAINER="${containers[worker]:-}"
    export PGDERIVE_TEST_TLS_SOURCE_CONTAINER="${containers[tls-source-db]:-}"

    export PGDERIVE_TEST_PROJECT="$project"
    export PGDERIVE_TEST_OVERRIDE="$output/compose.yaml"
    local started=$SECONDS
    local status=0
    python3 -u scripts/check_control_plane.py "$lane" || status=$?
    printf 'Control-plane %s test execution: %ss (exit %s)\n' "$lane" "$((SECONDS-started))" "$status"
    (( status == 0 )) || return "$status"
    if [[ "$lane" == queries || "$lane" == lifecycle || "$lane" == worker-restart || "$lane" == rotation ]]; then
        local source_state
        source_state=$("${compose[@]}" exec -T source-db psql -U postgres -d pgderive_fixture -Atc             "SELECT (SELECT count(*) FROM public.orders), (SELECT count(*) FROM pg_replication_slots)")
        printf '%s\n' "$source_state" > "$output/source-state.txt"
        if [[ "$lane" != rotation ]]; then
            [[ "$source_state" =~ ^1\|[1-9][0-9]*$ ]]
        else
            [[ "$source_state" == '1|0' ]]
        fi
    fi
    if [[ -n "$PGDERIVE_TEST_WORKER_CONTAINER" ]]; then
        "${compose[@]}" stop worker api
        if [[ "$lane" == benchmark ]]; then
            local exit_code
            exit_code=$(docker inspect -f '{{.State.ExitCode}}' "$PGDERIVE_TEST_WORKER_CONTAINER")
            printf 'Benchmark supervisor exit code %s\n' "$exit_code"
            [[ "$exit_code" == 0 ]] || return 1
        fi
    else
        "${compose[@]}" stop api
    fi
    shopt -s nullglob
    local -a api_profiles=("$output"/profiles/api-*.profraw)
    local -a worker_profiles=("$output"/profiles/worker-*.profraw)
    if (( ${#api_profiles[@]} == 0 )) || { [[ -n "$PGDERIVE_TEST_WORKER_CONTAINER" ]] && (( ${#worker_profiles[@]} == 0 )); }; then
        printf 'Control-plane %s is missing coverage profiles\n' "$lane" >&2
        return 1
    fi
    local profile
    for profile in "$output"/profiles/*.profraw; do
        [[ -s "$profile" ]]
        cp "$profile" "$CARGO_TARGET_DIR/$lane-${profile##*/}"
    done
    lane_completed=1
)

write_compose_override "$evidence"
docker compose -p "pgderive-control-plane-check-$$" -f compose.yaml -f "$evidence/compose.yaml" build auth dashboard
if [[ ${1:-} == --compare-refresh ]]; then
    mkdir -p "$evidence/benchmark"
    run_lane benchmark 2>&1 | tee "$evidence/benchmark/gate.log"
    exit 0
fi
execution_started=$SECONDS
lanes=(placement lifecycle worker-restart queries operations tls rotation access connections recovery)
lane_pids=()
for lane in "${lanes[@]}"; do
    mkdir -p "$evidence/$lane"
    run_lane "$lane" > "$evidence/$lane/gate.log" 2>&1 &
    lane_pids+=("$!")
done
lane_status=0
wait_parallel_checks "${lane_pids[@]}" || lane_status=$?
printf 'Control-plane fixture wall time: %ss (exit %s)\n' "$((SECONDS-execution_started))" "$lane_status"
for lane in "${lanes[@]}"; do
    sed -n '/^Control-plane /p' "$evidence/$lane/gate.log"
done
(( lane_status == 0 )) || exit "$lane_status"
cargo llvm-cov report --fail-under-lines 80 | "$gate_tee" "$evidence/coverage.txt"
