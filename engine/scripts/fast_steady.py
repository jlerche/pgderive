"""Deterministic cold-probe work qualification, separate from worker freshness."""
import json

SIZES = (32000, 64000, 128000, 262144, 524288)
TEST = 'engine::reader::cache::filter::tests::growth::growing_statistics_compactions'
RECLAIMED_TEST = 'engine::reader::cache::filter::tests::growth::reclaimed_statistics_compactions'


def assess(retained, reclaimed):
    profiles = {'retained': matrix(retained, False), 'reclaimed': matrix(reclaimed, True)}
    return {
        'scope': 'Statistics, validation, flush and compaction with paused Tokio I/O and a cold-reopen weighted oracle after every cycle. Excludes live CDC, GC and freshness.',
        'state_sizes': list(SIZES), 'cycles_per_size': 2, 'profiles': profiles,
        'component_plateau': all(p['component_plateau'] for p in profiles.values()),
        'non_regression': all(p['non_regression'] for p in profiles.values()),
        'full_worker_steady_state_proven': False,
    }


def matrix(path, reclaimed):
    rows = [json.loads(line) for line in path.read_text().splitlines() if line.startswith('{')]
    expected = [(size, cycle, coalesced) for coalesced in (False, True) for size in SIZES for cycle in range(2)]
    counters = ('changes', 'reads', 'read_bytes', 'data_reads', 'data_read_bytes', 'index_reads',
                'index_read_bytes', 'decoded_bytes', 'virtual_io_us', 'wall_us', 'filter_bytes',
                'filter_entries', 'compactions', 'compaction_reads', 'compaction_read_bytes', 'compaction_wall_us')
    if len(rows) != len(expected):
        raise ValueError('Incomplete multi-compaction evidence')
    for row, identity in zip(rows, expected, strict=True):
        if (type(row.get('rows')) is not int or type(row.get('cycle')) is not int
                or type(row.get('coalesced')) is not bool or row.get('reclaimed') is not reclaimed
                or (row['rows'], row['cycle'], row['coalesced']) != identity
                or any(type(row.get(k)) is not int or row[k] < 0 for k in counters)
                or row['changes'] != 4096 or row['compactions'] < 1
                or row['data_reads'] + row['index_reads'] > row['reads']
                or row['data_read_bytes'] + row['index_read_bytes'] > row['read_bytes']):
            raise ValueError('Invalid multi-compaction evidence')
        if reclaimed:
            phases = row.get('phases')
            if (not isinstance(phases, list) or len(phases) != 8
                    or any(not isinstance(p, dict) or type(p.get('evaluate_data_gets')) is not int
                           or p['evaluate_data_gets'] < 0 for p in phases)
                    or not 0 < sum(p['evaluate_data_gets'] for p in phases) <= row['data_reads']
                    or not (row['decoded_bytes'] and row['data_read_bytes'] and row['virtual_io_us'])):
                raise ValueError('Reclaimed cycle did not exercise foreground storage')
    totals = {(size, coalesced): {key: (max if key in ('filter_bytes', 'filter_entries') else sum)(
                r[key] for r in rows if r['rows'] == size and r['coalesced'] == coalesced)
                for key in counters} for size in SIZES for coalesced in (False, True)}
    comparisons = []
    for size in SIZES:
        before, after = totals[size, False], totals[size, True]
        comparisons.append({'rows': size, 'control': before, 'candidate': after,
                            'reads_not_worse': after['reads'] <= before['reads'],
                            'bytes_not_worse': after['read_bytes'] <= before['read_bytes'],
                            'decode_not_worse': after['decoded_bytes'] <= before['decoded_bytes'] * 1.05,
                            'virtual_io_not_worse': after['virtual_io_us'] <= before['virtual_io_us'] * 1.05})
    # Predeclared fixed-work bounds on the final two state sizes. These are
    # component work bounds, not an assertion about CPU, RSS or worker freshness.
    checks = []
    for metric in ('reads', 'read_bytes', 'decoded_bytes', 'virtual_io_us'):
        early, late = (totals[size, True][metric] / totals[size, True]['changes'] for size in SIZES[-2:])
        limit = early * 1.25
        checks.append({'metric': metric + '_per_change', 'early': early, 'late': late,
                       'limit': limit, 'passed': late <= limit})
    return {
        'comparisons': comparisons, 'checks': checks,
        'component_plateau': all(c['passed'] for c in checks),
        'non_regression': all(c['reads_not_worse'] and c['bytes_not_worse']
                              and c['decode_not_worse'] and c['virtual_io_not_worse']
                              for c in comparisons),
    }
