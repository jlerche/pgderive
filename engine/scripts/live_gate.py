#!/usr/bin/env python3
"""Run unchanged live suites concurrently on independent owned PostgreSQL servers.

A lane never overlaps PostgreSQL-mutating harnesses. Different lanes never share
an instance. Failure stops new work and archives each lane before pool removal.
"""
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import uuid
import os
import pathlib
import queue
import signal
import subprocess
import sys
import threading
import time
import full_live_gate
from gate_postgres import PostgresPool
from run_with_s3_proxy import prepare
from verify_worker_core import LIVE_COUNTS, main as verify_worker

# Start slow suites early. Each shard still runs complete histories and
# each lane owns one isolated PostgreSQL instance.
SUITES = (
    ('tenant-storage', 1), *((name, 1) for name in full_live_gate.REPLICATION), ('postgres-support', 1),
    ('bytea-projection', 1), ('bytea-ordering', 2), ('bytea-join', 1), ('jsonb-projection', 2), ('jsonb-extraction', 2), ('text-array-projection', 2), ('text-array-operations', 1),
    ('nexmark-q1-float8', 1), ('nexmark-q14', 2), ('nexmark-calendar', 6), ('nexmark-q22', 4), ('query-expression-calendar', 2), ('correlated-top-one', 1), ('scalar-cardinality', 3), ('correlated-grouped-scalar', 2), ('lateral-top-one', 11), ('reflex-exposures', 1), ('reflex-ranking', 8), ('reflex-alert-threshold', 4), ('reflex-company-winners', 1),
    ('transactions', 1), ('crashes', 1), ('residual-subqueries', 48),
    ('quantified-subqueries', 36), ('text-ordering', 13), ('grouping-sets', 10),
    ('query-rebuild', 1), ('projection-compiler', 1), ('memtable', 1),
    ('string-agg', 1), ('query-lifecycle', 1), ('checkpoint', 1),
    ('result-table', 1), ('multi-query', 1), ('tenant-storage-commit', 1),
    ('operation-budget', 1),
)


def tasks(with_replication, full=False, replication_only=False):
    if replication_only:
        scheduled = [(name, 0, 1) for name in full_live_gate.REPLICATION]
        if full:
            count = full_live_gate.ERROR_ORDER_SHARDS
            scheduled.extend(('error-order', index, count) for index in range(count))
        return scheduled
    suites = SUITES
    if not full:
        split = {'crashes', 'transactions', 'postgres-support'}
        suites = [(name, LIVE_COUNTS[name] if name in split else shards)
                  for name, shards in suites]
    if full:
        shards_by_name = dict(SUITES)
        names = full_live_gate.suites()
        prioritized = (
            *full_live_gate.REPLICATION, 'error-order', 'residual-subqueries', 'quantified-subqueries',
            'subqueries', 'composition-matrix', 'outer-joins', 'join-predicates',
            'set-operations', 'temporal-arithmetic',
            'application', *full_live_gate.RELEASE, 'tenant-storage', 'text-ordering', 'grouping-sets',
        )
        names = (*prioritized, *(name for name in names if name not in prioritized))
        shards_by_name['error-order'] = full_live_gate.ERROR_ORDER_SHARDS
        shards_by_name.update(full_live_gate.MODE_SHARDS)
        shards_by_name.update(full_live_gate.CASE_SHARDS)
        shards_by_name.update(full_live_gate.OPERATION_SHARDS)
        shards_by_name['composition-matrix'] = full_live_gate.COMPOSITION_SHARDS
        suites = [(name, shards_by_name.get(name, 1)) for name in names]
    pending = [(name, index, shards) for name, shards in suites
               if with_replication or name not in (*full_live_gate.REPLICATION, 'error-order')
               for index in range(shards)]
    if not full:
        # Start long histories before short shards to limit the tail of the pool.
        long_histories = {
            'tenant-storage', 'string-agg', 'replication-stream', 'replication-paged',
            'query-rebuild', 'projection-compiler', 'memtable', 'query-lifecycle',
        }
        def priority(task):
            name, shard, shards = task
            if name in long_histories or name == 'crashes' and shard == shards - 1:
                return 0
            if name in {'residual-subqueries', 'postgres-support'}:
                return 1
            return 2
        pending.sort(key=priority)
    if full:
        # Interleave the long histories with replication and the error corpus
        # so no single suite occupies the entire pool while peers are pending.
        first = {*full_live_gate.REPLICATION, 'error-order', 'residual-subqueries', 'quantified-subqueries',
                 'composition-matrix', 'subqueries', 'outer-joins', 'join-predicates',
                 'set-operations', 'temporal-arithmetic', 'application', 'tenant-storage',
                 'text-ordering', 'grouping-sets',
                 *full_live_gate.MODE_SHARDS, *full_live_gate.CASE_SHARDS, *full_live_gate.OPERATION_SHARDS}
        pending.sort(key=lambda task: (task[0] not in first, task[1] if task[0] in first else 0))
    return pending


def workers(task_count, full=False):
    default = min(8 if full else 40, os.cpu_count() or 1)
    configured = int(os.environ.get('PGDERIVE_GATE_LANES', default))
    if configured < 1:
        raise ValueError('PGDERIVE_GATE_LANES must be positive')
    return min(configured, task_count)


def command(name, output, binaries):
    worker=[binaries['worker']]; admin=[binaries['admin']]
    if name in full_live_gate.REPLICATION:
        return full_live_gate.replication_command(name, output)
    if name in ('memtable','checkpoint','query-lifecycle'):
        boundary='lifecycle' if name=='query-lifecycle' else name
        executable=admin if boundary=='lifecycle' else worker
        return [sys.executable,'scripts/core_worker_harness.py',boundary,str(output),'--',*executable]
    if name=='transactions':
        return [sys.executable,'scripts/worker_harness.py','--faults','--kill','--ticks','4','--burst','8',str(output),'--',*worker]
    script='worker_crash' if name=='crashes' else name.replace('-','_')
    options=['--counts','2','--seconds','2','--mode','shared'] if name=='multi-query' else []
    if name=='multi-query':script='multi_query_memory'
    executable=admin if name=='query-rebuild' else worker
    return [sys.executable,'scripts/'+script+'_harness.py',str(output),*options,'--',*executable]


class Commands:
    def __init__(self, timeout):
        self.timeout = timeout
        self.lock=threading.Lock()
        self.active=set()
        self.cancelled=False

    @staticmethod
    def kill(process):
        try:os.killpg(process.pid,signal.SIGKILL)
        except ProcessLookupError:pass

    def cancel(self, *, kill_active):
        with self.lock:
            self.cancelled=True
            processes = list(self.active) if kill_active else []
        for process in processes:self.kill(process)

    def run(self, argv, environment, log):
        with log.open('w') as stream:
            with self.lock:
                if self.cancelled:raise RuntimeError('Live gate cancelled')
                process=subprocess.Popen(argv,env=environment,stdout=stream,stderr=stream,start_new_session=True)
                self.active.add(process)
            try:
                code=process.wait(timeout=self.timeout)
                if code:raise RuntimeError(f'Live suite failed (exit {code}); see {log}')
            finally:
                # Kill only descendants in this owned process group, including
                # workers orphaned by a harness timeout. Never touch the server.
                self.kill(process)
                process.wait(timeout=10)
                with self.lock:self.active.discard(process)


def provision(index, output, servers, postgres):
    evidence=output/f'lane-{index}'; evidence.mkdir()
    server=postgres.lane(index,evidence)
    servers.put(server)
    server.ready()
    return server


def lane(index, pending, output, binaries, commands, server, completed, timings, package, full):
    environment = {
        **{key: value for key, value in os.environ.items()
           if not key.startswith('PGDERIVE__') and key != 'PGDERIVE_TEST_CASE_SHARD'},
        # Each lane can start several Rust processes. Keep their async pools
        # small so runnable threads scale with the lane count, not CPU count squared.
        'TOKIO_WORKER_THREADS': os.environ.get('TOKIO_WORKER_THREADS') or ('2' if full else '1'),
        'PGDERIVE_TEST_POSTGRES_PORT': str(server.port),
        'PGPASSWORD': 'postgres', 'PGDERIVE__POSTGRES__PASSWORD': 'postgres',
        'PGDERIVE_S3_LATENCY_SCALE': '0',
        'PGDERIVE_GATE_STORAGE_READY': '1',
        'PGDERIVE_CHECK_PROFILE': 'full' if full else 'core',
    }
    if not full:
        environment['PGDERIVE__POSTGRES__PORT'] = str(server.port)
    while True:
        try:
            name, shard, shards = pending.get_nowait()
        except queue.Empty:
            return
        relative = pathlib.Path(name)
        task_environment = environment.copy()
        if shards > 1:
            relative /= f'shard-{shard + 1}'
            task_environment['PGDERIVE_TEST_CASE_SHARD'] = f'{shard}/{shards}'
        directory = output / relative
        if name in full_live_gate.RELEASE:
            package.result()
        started = time.monotonic()
        if name == 'query-container':
            full_live_gate.qualify_container(output, commands, task_environment)
        else:
            directory.mkdir(parents=True)
            if full:
                argv = full_live_gate.command(name, directory, binaries, environment['PGDERIVE_TEST_POSTGRES_PORT'])
                if name in full_live_gate.MATRIX:
                    task_environment['PGDERIVE_HARNESS_TIMEOUT_SECONDS'] = (
                        task_environment.get('PGDERIVE_HARNESS_TIMEOUT_SECONDS') or '1800')
                if name == 'crashes':
                    task_environment['PGDERIVE_S3_LATENCY_SCALE'] = (
                        os.environ.get('PGDERIVE_S3_LATENCY_SCALE') or '1')
            else:
                argv = command(name, directory, binaries)
                if name not in full_live_gate.REPLICATION:
                    # Retry count stays the same. Paused-time tests check timer scheduling.
                    task_environment['PGDERIVE__WORKER__RETRY_DELAY_MS'] = '1'
            if name == 'error-order':
                task_environment['PGDERIVE_ERROR_ORDER_EVIDENCE'] = str(directory / 'cases.json')
            elif name not in full_live_gate.REPLICATION:
                argv = [sys.executable, 'scripts/run_with_s3_proxy.py', str(directory), *argv]
            if name in full_live_gate.REPLICATION:
                task_environment['PGDERIVE_S3_LATENCY_SCALE'] = (
                    os.environ.get('PGDERIVE_S3_LATENCY_SCALE') or '0')
            commands.run(argv, task_environment, directory / 'console.log')
        elapsed = time.monotonic() - started
        completed.append(str(relative))
        timings[str(relative)] = elapsed
        print(f'Lane {index}: {relative} passed in {elapsed:.1f}s', flush=True)


def run(output, binaries, full=False, replication_only=False):
    output.mkdir(parents=True,exist_ok=True)
    commands = Commands(timeout=None if full else 1800)
    servers = queue.Queue()
    success = False
    started = time.monotonic()
    phases = {}
    with_replication = os.environ.get('PGDERIVE_GATE_REPLICATION') == '1'
    scheduled = tasks(with_replication, full, replication_only)
    pending = queue.Queue()
    for task in scheduled:
        pending.put(task)
    lane_count = workers(len(scheduled), full)
    print(f'Live gate: {len(scheduled)} tasks across {lane_count} PostgreSQL lanes', flush=True)
    completed = [[] for _ in range(lane_count)]
    timings = [{} for _ in range(lane_count)]
    package_required = full and not replication_only
    postgres = None
    try:
        # Initialize the shared object service/bucket once, before any lane.
        prepare()
        pool_name = f'pgderive-gate-{os.getpid()}-{uuid.uuid4().hex[:8]}'
        print(f'PostgreSQL fixture container: {pool_name}', flush=True)
        postgres = PostgresPool(pool_name, lane_count)
        with ThreadPoolExecutor(max_workers=lane_count + int(package_required)) as pool:
            try:
                package = None
                if package_required:
                    package = pool.submit(commands.run,
                                          ['bash', 'scripts/package_release.sh', str(output / 'package')],
                                          os.environ.copy(), output / 'package.log')
                prepared = {pool.submit(provision, index, output, servers, postgres): index
                            for index in range(lane_count)}
                owned = {}
                ports, identities = set(), set()
                jobs = []
                executing = None
                for completed_server in as_completed(prepared):
                    index = prepared[completed_server]
                    server = completed_server.result()
                    if server.port in ports or server.system_identifier in identities:
                        raise RuntimeError('Live lanes do not have distinct PostgreSQL servers')
                    owned[index] = server
                    ports.add(server.port)
                    identities.add(server.system_identifier)
                    if executing is None:
                        executing = time.monotonic()
                    jobs.append(pool.submit(lane, index, pending, output, binaries, commands, server,
                                            completed[index], timings[index], package, full))
                phases['provision'] = time.monotonic() - started
                if package is not None:
                    jobs.append(package)
                for job in as_completed(jobs):
                    job.result()
                phases['execute'] = time.monotonic() - executing
                verifying = time.monotonic()
                if replication_only:
                    if full:
                        full_live_gate.verify_error_order(output)
                elif full:
                    full_live_gate.verify(output, binaries, str(owned[0].port), with_replication)
                else:
                    verify_worker(output,[binaries['worker'],binaries['admin']])
                phases['verify'] = time.monotonic() - verifying
                success=True
            except BaseException:
                # Full harnesses may own additional fixtures. Let active jobs
                # finish their cleanup so that their failure evidence survives.
                commands.cancel(kill_active=not full)
                raise
    finally:
        cleaning = time.monotonic()
        owned = []
        while not servers.empty():
            owned.append(servers.get())
        records = [{'lane': server.output.name, 'container': server.container,
                    'cluster': server.name, 'port': server.port}
                   for server in owned]
        cleanup_error = None
        removable = success
        if not success and postgres is not None:
            removable = len(owned) == lane_count
            for server in owned:
                try:
                    server.preserve()
                except Exception as error:
                    removable = False
                    print(f'Archive failed for {server.name}: {error}', file=sys.stderr)
            try:
                postgres.preserve_logs(output)
            except Exception as error:
                removable = False
                print(f'Pool log archive failed: {error}', file=sys.stderr)
        if removable:
            try:
                postgres.cleanup()
            except Exception as error:
                if success:
                    cleanup_error = error
                print(f'Pool cleanup failed for {postgres.name}: {error}', file=sys.stderr)
        elif postgres is not None:
            print(f'Incomplete evidence, retained {postgres.name}', file=sys.stderr)
        records.sort(key=lambda record: int(record['lane'].split('-')[1]))
        phases['cleanup'] = time.monotonic() - cleaning
        phases['total'] = time.monotonic() - started
        evidence = {'passed': success and cleanup_error is None, 'servers': records, 'groups': completed,
                    'phase_seconds': phases,
                    'elapsed_seconds': {task: seconds for lane_timings in timings
                                        for task, seconds in lane_timings.items()}}
        (output / 'lanes.json').write_text(json.dumps(evidence, indent=2) + '\n')
        if cleanup_error is not None:
            raise cleanup_error


def interrupted(_signal,_frame):
    raise KeyboardInterrupt('Live gate interrupted')


if __name__=='__main__':
    signal.signal(signal.SIGTERM,interrupted)
    run(pathlib.Path(sys.argv[1]), json.loads(pathlib.Path(sys.argv[2]).read_text()),
        full=sys.argv[3] == 'full', replication_only=sys.argv[4:] == ['--replication-only'])
