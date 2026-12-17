#!/usr/bin/env python3
"""Sequential, isolated continuous-worker qualification; retain failures and metrics.

Run through run_with_s3_proxy.py for a recorded storage latency profile. The
command after -- is an instrumented or ordinary worker executable prefix.
"""
import argparse
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from harness_control import commit_proxy
from worker_case_shard import select_cases
import json
import uuid
import os
import pathlib
import queue
import re
import signal
import subprocess
import sys
import threading
import time


def harness_arguments():
    output = pathlib.Path(sys.argv[1])
    command = sys.argv[2:]
    return output, command[1:] if command and command[0] == '--' else command


def run_modes(modes, qualify, **options):
    run_cases(((mode, mode) for mode in modes), qualify, **options)


def run_cases(cases, qualify, **options):
    """Run named argument tuples sequentially, retaining the first failed case."""
    output, command = harness_arguments()
    for name, *arguments in cases:
        directory = output / name
        directory.mkdir()
        qualify(directory, command, *arguments, **options)


@dataclass
class History:
    changes: list[str]
    final: str
    normalized: str
    rejected: list[tuple[str, str]]
    session: str = ''
    verify_reopen: bool = True
    graceful: bool = False


class EventStream:
    def __init__(self, output):
        self.events = queue.Queue()
        self.latest_cache = None
        self.retried = None
        self.metrics = (output / 'metrics.jsonl').open('w')
        self.stderr = (output / 'stderr.log').open('w')

    def record(self, process):
        self.process = process
        self.reader = threading.Thread(target=self.read, daemon=True)
        self.reader.start()

    def read(self):
        retried = False
        for line in self.process.stdout:
            self.metrics.write(line)
            self.metrics.flush()
            try:
                value = json.loads(line)
            except json.JSONDecodeError:
                # SIGKILL can split the last write. Preserve the raw tail above.
                if line.endswith('\n') or self.process.wait(timeout=10) != -signal.SIGKILL:
                    raise
                # Only a complete leading event tag can rule out a torn retry.
                tag = re.match(r'\{"event":"([a-z_]+)",', line)
                if not tag:
                    retried = None
                elif tag[1] == 'retry':
                    retried = True
                break
            retried |= value.get('event') == 'retry'
            if 'cache' in value:
                self.latest_cache = value['cache']
            self.events.put(value)
        self.retried = retried
        self.events.put(None)

    def event(self, kind, seconds=240, minimum_time=None):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            event = self.events.get(timeout=max(.01, deadline - time.monotonic()))
            if event is None:
                raise RuntimeError(f'worker ended before {kind}; see {self.stderr.name}')
            if minimum_time is not None:
                if event['event'] in ('published', 'ready') and event['time'] >= minimum_time:
                    return event
            elif event['event'] == kind:
                return event
        raise TimeoutError(f'worker did not emit {kind}')

    def close_logs(self, require_joined=True):
        self.reader.join(timeout=10)
        if require_joined:
            assert not self.reader.is_alive(), 'stdout reader remained alive'
        self.metrics.close()
        self.stderr.close()


def blocked_diagnostic(worker):
    """Wait for a row-dependent expression failure and stop the still-running worker."""
    event = worker.event('evaluation_blocked',60)
    assert worker.process.poll() is None,'expression failure ended the worker'
    worker.abort()
    return event['error'].lower()


def blocked_recovery(fixture, worker, repair):
    """Hold a blocked view at its boundary, repair the source, and require it to publish."""
    progress = f"SELECT to_jsonb(p)-'fence' FROM {fixture.name}.pgderive_progress p"
    bag = f"SELECT COALESCE(jsonb_agg(jsonb_build_array(tuple,weight) ORDER BY tuple),'[]') FROM {fixture.bag_relation()}"
    before, sink = fixture.sql(progress), fixture.sql(bag)
    event = worker.event('evaluation_blocked',60)
    assert worker.process.poll() is None,'expression failure ended the worker'
    assert fixture.sql(progress) == before and fixture.sql(bag) == sink
    fixture.sql(repair)
    worker.event('published',60)
    assert fixture.sql(progress) != before and fixture.sql(bag) == sink
    worker.abort()
    return event['error'].lower()


class Worker(EventStream):
    def __init__(self, command, config, output, environment):
        super().__init__(output)
        self.record(subprocess.Popen(command + [str(config)], env=environment,
                                     stdout=subprocess.PIPE, stderr=self.stderr, text=True))

    def finish(self, graceful=False):
        if graceful:
            self.process.send_signal(signal.SIGINT)
        self.process.wait(timeout=240)
        self.close_logs()
        assert self.process.returncode == 0, f'worker failed; see {self.stderr.name}'

    def abort(self):
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=10)
        self.close_logs(require_joined=False)


class Fixture:
    def __init__(self, output, index, rows=256, auctions=32, database="pgderive_dev"):
        self.output = output
        self.database = database
        # Ownership outlives cleanup; unique roots must also fit the physical slot prefix.
        self.name = f'pgderive_{uuid.uuid4().hex[:16]}_'
        self.environment = os.environ.copy()
        self.environment['PGPASSWORD'] = os.environ.get('PGPASSWORD', 'postgres')
        self.environment['PGDERIVE__POSTGRES__PASSWORD'] = self.environment['PGPASSWORD']
        self.environment['PGDERIVE__TENANT_STORAGE__POSTGRES__PASSWORD'] = self.environment['PGPASSWORD']
        self.port = str(int(os.environ.get('PGDERIVE_TEST_POSTGRES_PORT', '55434')))
        assert 1 <= int(self.port) <= 65535, 'invalid test PostgreSQL port'
        self.pg = ['psql', '-h', '127.0.0.1', '-p', self.port, '-U', 'postgres',
                   '-d', self.database, '-v', 'ON_ERROR_STOP=1', '-Atc']
        self.sql_session = None
        self.workers = []
        self.rows = rows
        self.auctions = auctions
        self.sql(f'''CREATE SCHEMA {self.name};
          CREATE TABLE {self.name}.auction(id int PRIMARY KEY,category text);
          CREATE TABLE {self.name}.bid(id int PRIMARY KEY,auction int,price bigint);
          ALTER TABLE {self.name}.auction REPLICA IDENTITY FULL;
          ALTER TABLE {self.name}.bid REPLICA IDENTITY FULL;
          INSERT INTO {self.name}.auction SELECT i,CASE WHEN i%7=0 THEN NULL ELSE 'g'||(i%3) END FROM generate_series(1,{auctions}) i;
          INSERT INTO {self.name}.bid SELECT i,CASE WHEN i%11=0 THEN NULL ELSE 1+(i%{auctions}) END,CASE WHEN i%5=0 THEN NULL ELSE i END FROM generate_series(1,{rows}) i;
          CREATE PUBLICATION {self.name} FOR TABLE {self.name}.auction,{self.name}.bid''')

    def sql(self, text):
        from fixture_sql import Session

        arguments = tuple(self.pg)
        if self.sql_session is None or self.sql_session.argv != arguments:
            self.close_sql_session()
            self.sql_session = Session(arguments, self.environment['PGPASSWORD'])
        return self.sql_session.query(text)

    def close_sql_session(self):
        if self.sql_session is not None:
            self.sql_session.close()
            self.sql_session = None

    def config(self, maximum=0, *, query=None, execution=True):
        credentials = self.output / 's3.json'
        credentials.write_text(json.dumps({'access_key_id':'local','secret_access_key':'local'})+'\n')
        credentials.chmod(0o600)
        if query is None:
            query = f'SELECT a.category,COUNT(*),SUM(b.price) FROM {self.name}.auction a JOIN {self.name}.bid b ON a.id=b.auction GROUP BY a.category'
        query = 'sql='+json.dumps(query, ensure_ascii=False)+'\n'
        limits = '''[execution]
resident_entries=128
resident_bytes=65536
record_bytes=16384
''' if execution else ''
        path = self.output / 'config.toml'
        path.write_text(f'''[postgres]
host="127.0.0.1"
port={self.port}
database="{self.database}"
user="postgres"
tls="disable"
[replication]
slot="{self.name}"
publication="{self.name}"
[tenant_storage]
schema="{self.name}_storage"
object_prefix="tenant-{self.name}"
[tenant_storage.postgres]
host="127.0.0.1"
port={self.port}
database="pgderive_dev"
user="postgres"
tls="disable"
[object_store]
endpoint="http://127.0.0.1:8333"
bucket="pgderive-mvp-tests"
credentials_file={json.dumps(str(credentials.resolve()))}
[worker]
tenant_id="fixture"
catalog_schema="{self.name}"
query_id="grouped"
sink_table="groups"
object_prefix="{self.name}"
block_rows=64
maintenance_ticks=4
retry_attempts=8
retry_delay_ms=100
max_transactions={maximum}
[worker.query]
{query}{limits}''')
        return path

    def start(self, command, label, maximum=0):
        output = self.output / label
        output.mkdir()
        worker = Worker(command, self.config(maximum), output, self.environment)
        self.workers.append(worker)
        return worker

    def expected_query(self):
        return f"""SELECT a.category group_key,
          count(*) row_count,sum(b.price) total FROM {self.name}.auction a
          JOIN {self.name}.bid b ON a.id=b.auction GROUP BY a.category"""

    def verify(self):
        # Compare every weighted aggregate with an independent PostgreSQL query.
        expected = f'SELECT jsonb_build_array(NULL,jsonb_build_array(group_key,row_count,total)) tuple,1::bigint weight FROM ({self.expected_query()}) source'
        assert self.bag_difference(expected).strip() == '0', 'worker sink differs from independent SQL'
        beyond = self.acknowledgement_ahead().strip()
        assert beyond == '0', 'slot acknowledged beyond durable publication'

    def run_history(self, command, history, initial=None, after=None, *, step=None, after_stop=None):
        worker = self.start(command, 'first')
        ready = worker.event('ready')
        self.verify()
        if initial is not None:
            initial()
        for index, change in enumerate(history.changes, 1):
            with step(index) if step is not None else nullcontext():
                self.sql(history.session + 'BEGIN;' + change + ';COMMIT')
                worker.event('published', minimum_time=ready['time'] + index)
                self.verify()
        if after is not None:
            after()
        if history.graceful:
            worker.finish(graceful=True)
        else:
            worker.abort()
        if after_stop is not None:
            after_stop()
        progress_sql = f'SELECT row_to_json(p) FROM {self.name}.pgderive_progress p'
        prior = self.sql(progress_sql)
        for label, query in history.rejected:
            self.rejected(command, label, query)
        assert self.sql(progress_sql) == prior, 'rejected query changed durable progress'
        self.query = history.normalized
        resumed = self.start(command, 'resumed', maximum=1)
        reopened = resumed.event('ready')
        assert reopened['slot'] == ready['slot'], 'resume recreated physical slot'
        assert reopened['time'] == ready['time'] + len(history.changes), 'resume lost or duplicated a transaction'
        if history.verify_reopen:
            self.verify()
        self.sql(history.final)
        resumed.event('published')
        resumed.finish()
        self.verify()
        return ready

    def bag_relation(self):
        """Test-only weighted projection of ordinary typed destination occurrences."""
        columns = json.loads(self.sql(f"SELECT json_agg(attname ORDER BY attnum) FROM pg_attribute WHERE attrelid='{self.name}.groups'::regclass AND attnum>0 AND NOT attisdropped"))
        selected = ','.join('"'+name.replace('"','""')+'"' for name in columns)
        return f'(SELECT jsonb_build_array(NULL,jsonb_build_array({selected})) tuple,count(*)::bigint weight FROM {self.name}.groups GROUP BY 1)'

    def bag_difference(self, expected, context=''):
        return self.sql(context + f"""WITH expected AS ({expected}),
          actual AS (SELECT tuple,weight FROM {self.bag_relation()})
          SELECT count(*) FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)
          UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences""")

    def verify_sql(self, expected=None, context=''):
        if expected is None:
            values = ','.join(self.labels)
            expected = f'SELECT jsonb_build_array(NULL,jsonb_build_array({values})) tuple,count(*)::bigint weight FROM ({self.query}) q GROUP BY 1'
        assert self.bag_difference(expected, context=context).strip() == '0', self.query

    def acknowledgement_ahead(self):
        return self.sql(f"""SELECT count(*) FROM pg_replication_slots s
          JOIN {self.name}.pgderive_worker_registration r ON r.slot_name=s.slot_name
          CROSS JOIN {self.name}.pgderive_progress p
          WHERE s.confirmed_flush_lsn>GREATEST(p.checkpoint_lsn,p.idle_end)""")

    def verify_memory(self, expected, parse_float=float):
        rows = json.loads(self.sql(f"SELECT COALESCE(json_agg(g),'[]') FROM {self.bag_relation()} g"),
                          parse_float=parse_float)
        actual = {tuple(row['tuple'][1]): row['weight'] for row in rows}
        assert actual == expected, {'query': self.query, 'expected': expected, 'actual': actual}
        assert self.acknowledgement_ahead().strip() == '0', 'slot acknowledged beyond durable publication'

    @contextmanager
    def managed(self):
        try:
            yield self
            self.cleanup()
            self.cleanup_storage()
        except BaseException:
            self.preserve()
            raise
        finally:
            self.close_sql_session()

    def cleanup_storage(self):
        # The control database is independent of the source fixture database.
        command = ['psql', '-h', '127.0.0.1', '-p', self.port, '-U', 'postgres',
                   '-d', 'pgderive_dev', '-v', 'ON_ERROR_STOP=1', '-Atc',
                   f'DROP SCHEMA IF EXISTS {self.name}_storage CASCADE']
        subprocess.run(command, env=self.environment, check=True, capture_output=True)

    def cleanup(self):
        slots = self.sql(f'SELECT slot_name FROM {self.name}.pgderive_worker_registration').splitlines()
        for slot in slots:
            self.sql(f"SELECT pg_drop_replication_slot('{slot}')")
        self.sql(f'DROP PUBLICATION {self.name}; DROP SCHEMA {self.name} CASCADE')
        self.close_sql_session()

    def preserve(self):
        self.close_sql_session()
        for worker in self.workers:
            worker.abort()
        subprocess.run(['pg_dump', '-h', '127.0.0.1', '-p', self.port, '-U', 'postgres',
                        '-d', self.database, f'--schema={self.name}',
                        f'--file={self.output}/failure-fixture.sql'], env=self.environment, check=False)
        subprocess.run(['pg_dump', '-h', '127.0.0.1', '-p', self.port, '-U', 'postgres',
                        '-d', 'pgderive_dev', f'--schema={self.name}_storage',
                        f'--file={self.output}/failure-storage.sql'], env=self.environment, check=False)



def qualify(output, command, ticks, index=0, mode=None, target=None, kill=False, burst=0, rows=256, auctions=32):
    fixture = Fixture(output, index, rows=rows, auctions=auctions)
    proxy = None
    try:
        if mode:
            marker = {'journal': 'pgderive_worker_registration(query_id,',
                      'activation': 'pgderive_progress(query_id,binding',
                      'publication': '/* pgderive:epoch */'}[target]
            proxy, port = commit_proxy(output/'sql-fault.jsonl', mode, once=True, marker=marker)
            fixture.environment['PGDERIVE__POSTGRES__PORT'] = str(port)
        worker = fixture.start(command, 'first')
        ready = worker.event('ready')
        fixture.verify()
        last_time = ready['time']
        for tick in range(ticks):
            # Skew toward one join key, NULL sums, and both inputs in one transaction.
            fixture.sql(f'''BEGIN;
              UPDATE {fixture.name}.auction SET category='shift{tick%2}' WHERE id=1;
              UPDATE {fixture.name}.bid SET auction=1,price=CASE WHEN id%5=0 THEN NULL ELSE price+1 END WHERE id BETWEEN 1 AND 16;
              INSERT INTO {fixture.name}.bid VALUES({1000000+tick},1,{tick});
              DELETE FROM {fixture.name}.bid WHERE id={1000000+tick}; COMMIT''')
            last_time = worker.event('published', minimum_time=ready['time'] + tick + 1)['time']
            fixture.verify()
        # Let the producer run ahead, then drain all committed ticks. SQL comparison
        # is meaningful only after the complete burst has reached durable output.
        for tick in range(burst):
            fixture.sql(f'UPDATE {fixture.name}.bid SET price=price+1 WHERE id BETWEEN 1 AND 64')
        published_sources = 0
        while published_sources < burst:
            event = worker.event('published')
            published_sources += event.get('source_transactions', 1)
            last_time = event['time']
        assert published_sources == burst, 'epoch source count disagrees with burst'
        fixture.verify()
        ticks += burst
        if kill:
            worker.abort()
        else:
            worker.finish(graceful=True)
        fixture.verify()
        resumed = fixture.start(command, 'resumed', maximum=1)
        reopened = resumed.event('ready')
        assert reopened['slot'] == ready['slot'], 'resume recreated physical slot'
        assert reopened['time'] == last_time, 'resume lost or duplicated an epoch'
        fixture.sql(f'UPDATE {fixture.name}.bid SET price=price+1 WHERE id=1')
        resumed.event('published')
        resumed.finish()
        fixture.verify()
        (output / 'result.json').write_text(json.dumps({'ticks': ticks + 1,
            'slot': reopened['slot'], 'sql_oracle': 'exact', 'restart': 'same durable slot'}) + '\n')
        if proxy:
            faults = [json.loads(line) for line in (output / 'sql-fault.jsonl').read_text().splitlines()[1:]]
            assert len(faults) == 1 and faults[0]['server_committed'] == (mode == 'after'), faults
            events = [json.loads(line) for line in (output / 'first/metrics.jsonl').read_text().splitlines()]
            assert sum(event['event'] == 'retry' for event in events) == 1, events
        fixture.cleanup()
    except BaseException:
        fixture.preserve()
        raise
    finally:
        if proxy:
            proxy.terminate()
            proxy.wait(timeout=10)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=pathlib.Path)
    parser.add_argument('--ticks', type=int, default=12)
    parser.add_argument('--faults', action='store_true')
    parser.add_argument('--kill', action='store_true')
    parser.add_argument('--burst', type=int, default=0)
    parser.add_argument('--rows', type=int, default=256)
    parser.add_argument('--auctions', type=int, default=32)
    parser.add_argument('command', nargs=argparse.REMAINDER)
    arguments = parser.parse_args()
    command = arguments.command
    if command and command[0] == '--':
        command = command[1:]
    if not command:
        parser.error('provide the worker command after --')
    faults = [(mode, target) for target in ('journal', 'activation', 'publication')
              for mode in ('before', 'after')] if arguments.faults else []
    cases = [(None, None), *faults]
    for index, (mode, target) in select_cases(list(enumerate(cases))):
        if index == 0:
            qualify(arguments.output, command, arguments.ticks, kill=arguments.kill,
                    burst=arguments.burst, rows=arguments.rows, auctions=arguments.auctions)
        else:
            output = arguments.output / f'{mode}-{target}'
            output.mkdir()
            qualify(output, command, 3, index=index, mode=mode, target=target)
