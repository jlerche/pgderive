"""Run the live aggregate workload through the paused-clock SQL replay harness."""
import argparse
import json
import shutil
from pathlib import Path
import sqlite3
import sys
import time
import tomllib
from contextlib import closing

from common import QUERY, ROOT, encoded_cache, save, sha256
from workload import operation, transaction_size

sys.path.insert(0, str(ROOT / 'scripts'))
from fast_validation import run_replay, test_binary, validate_lifecycle

COLUMNS = ('id', 'book_id', 'quantity')
SQL = QUERY.replace('public.', 'source.')


def schedule(seconds, rate):
    # Finish a complete transaction even if it crosses the input deadline.
    steps = [dict(source_rows=0, restart=False)]
    rows = 0
    while rows < seconds * rate:
        size = transaction_size(len(steps) - 1, 1000, 'varied')
        steps.append(dict(source_rows=size, restart=False))
        rows += size
    return steps


def generate(db, args, steps):
    """Capture complete old/new tuples and independently aggregate the source."""
    db.execute('CREATE TABLE positions(id INTEGER PRIMARY KEY,book_id INTEGER NOT NULL,quantity INTEGER)')
    updates = []

    def capture(weight, identity, book, quantity):
        row = dict(id=str(identity), book_id=str(book), quantity=None if quantity is None else str(quantity))
        updates.append(dict(table='positions', row=row, weight=weight))

    db.create_function('capture', 4, capture)
    for event, images in [('insert', ['new']), ('delete', ['old']), ('update', ['old', 'new'])]:
        body = ''.join(f'SELECT capture({1 if image == "new" else -1},'
                       f'{image}.id,{image}.book_id,{image}.quantity);' for image in images)
        db.execute(f'CREATE TRIGGER log_{event} AFTER {event} ON positions BEGIN {body} END')
    db.execute('INSERT INTO positions VALUES(1,1,0)')
    db.executemany('INSERT INTO positions VALUES(?,?,NULL)',
                   ((i + 2, 2 + i % args.groups) for i in range(args.state_rows)))

    def step(size, check):
        expected = None
        if check:
            expected = [([None if cell is None else str(cell) for cell in row], 1)
                        for row in db.execute(QUERY.replace('public.', ''))]
        return dict(updates=updates, expected=expected, source_rows=size, measure=size > 0, restart=False)

    yield step(0, True)
    rows = 0
    for tx in steps[1:]:
        updates = []
        size = tx['source_rows']
        for tick in range(rows + 1, rows + size + 1):
            statement, values, _ = operation(tick, args)
            if db.execute(statement.replace('%s', '?'), values).rowcount != 1:
                raise ValueError(f'Expected one changed row at {tick}')
        rows += size
        yield step(size, rows >= args.seconds * args.rate)


def export(path, args, steps):
    config = tomllib.loads((ROOT / 'worker.example.toml').read_text())
    lifecycle = {key: config['worker'][key] for key in
                 ('memtable_bytes', 'checkpoint_interval_ms', 'maintenance_ticks')}
    lifecycle['source_rows_per_second'] = args.rate
    columns = [dict(position=i, name=name, oid=20 if name == 'quantity' else 23, modifier=-1,
                    nullable=name == 'quantity', primary=name == 'id', collation=0)
               for i, name in enumerate(COLUMNS, 1)]
    relation = dict(oid=1, schema='source', table='positions', primary_key_deferrable=False, columns=columns)
    case = dict(name=args.workload, sql=SQL, relations=[relation])
    suite = dict(version=2, limits=config['execution'], lifecycle=lifecycle)
    with closing(sqlite3.connect(':memory:')) as db, path.open('x') as out:
        out.write(json.dumps(suite)[:-1] + ',"cases":[' + json.dumps(case)[:-1] + ',"steps":[')
        for index, step in enumerate(generate(db, args, steps)):
            if index:
                out.write(',')
            out.write(json.dumps(step, separators=(',', ':')))
        out.write(']}]}\n')


def read_windows(samples, steps, rate):
    """Keep transaction boundaries intact across five-minute logical windows."""
    fields = ('gets', 'requested_bytes', 'fetched_bytes')
    previous = dict.fromkeys(fields, 0)
    rows = 0
    deadline = 300_000
    for index, (sample, tx) in enumerate(zip(samples, steps[1:], strict=True), 1):
        rows += tx['source_rows']
        elapsed = rows * 1000 // rate
        if sample['logical_ms'] != elapsed:
            raise ValueError('Replay clock diverged from transaction schedule')
        if elapsed >= deadline or index == len(samples):
            current = sample['cache']['io']['foreground']
            yield dict(end_ms=elapsed, **{key: current[key] - previous[key] for key in fields})
            previous = current
            deadline = (elapsed // 300_000 + 1) * 300_000


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--encoded-cache', action='store_true')
    parser.add_argument('--rate', type=int, default=1000, help='Changes per logical second')
    parser.add_argument('--seconds', type=int, default=5400)
    parser.add_argument('--workload', choices=['mixed', 'updates'], default='mixed')
    parser.add_argument('--reuse', type=Path, help='Previous logical soak directory with the same input')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if not 1 <= args.rate <= 1000:
        parser.error('Choose between 1 and 1000 changes per logical second')
    if not 1 <= args.seconds <= 86400:
        parser.error('Choose a logical duration between one second and one day')
    args.state_rows, args.groups = 12000, 1000
    output = args.output.resolve()
    output.mkdir(parents=True)
    start = time.monotonic()
    binary = test_binary(output, True)
    trace = output / 'replay.json'
    manifest = dict(workload=args.workload, seconds=args.seconds, rate=args.rate, state_rows=args.state_rows,
                    groups=args.groups, generator_sha256={path.name: sha256(path) for path in
                    (Path(__file__), ROOT/'scripts/performance/workload.py',
                     ROOT/'scripts/performance/common.py', ROOT/'worker.example.toml')})
    steps = schedule(args.seconds, args.rate)
    if args.reuse:
        previous = json.loads((args.reuse/'input.json').read_text())
        digest = previous.pop('trace_sha256')
        if previous != manifest:
            parser.error('Previous workload or generator differs')
        shutil.copyfile(args.reuse/'replay.json', trace)
        if sha256(trace) != digest:
            parser.error('Previous replay trace changed')
    else:
        export(trace, args, steps)
        digest = sha256(trace)
    save(output/'input.json', dict(manifest, trace_sha256=digest))
    cache = encoded_cache(output) if args.encoded_cache else None
    config = output / 'encoded-cache.json'
    if cache:
        save(config, cache)
    replay = run_replay(binary, output, cache_config=config if cache else None)
    report, = json.loads((output/'engine.json').read_text())
    life = report['lifecycle']
    validate_lifecycle(life, steps, report, args.rate)
    if (report['case'] != args.workload or report['cold_reopen_equal'] is not True
            or report['oracle_checks'] != 2 or report['logical_time'] != len(steps)):
        raise ValueError('Incomplete logical soak evidence')
    save(output/'foreground.json', list(read_windows(life['samples'], steps, args.rate)))
    io = life['samples'][-1]['cache']['io']['foreground']
    result = dict(scope='Unpaced component replay only', workload=args.workload,
                  rate=args.rate, logical_ms=life['logical_ms'], source_changes=life['source_rows'],
                  transactions=len(steps)-1, checkpoints=life['checkpoints'], foreground=io,
                  trace_sha256=digest, encoded_cache=cache, replay_seconds=replay['seconds'],
                  wall_seconds=time.monotonic()-start)
    save(output/'summary.json', result)
    print(json.dumps(result))


if __name__ == '__main__':
    main()
