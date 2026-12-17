"""Exercise the unpaced export without running Cargo or a database server."""
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from logical_soak import export, read_windows, schedule
from workload import VARIED_SIZES


class LogicalSoakTests(unittest.TestCase):
    def test_complete_transactions_and_independent_aggregate(self):
        for workload in ['mixed', 'updates']:
            with self.subTest(workload=workload), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / 'trace.json'
                args = SimpleNamespace(workload=workload, seconds=2, rate=1000, state_rows=2, groups=1)
                steps = schedule(args.seconds, args.rate)
                export(path, args, steps)
                case, = json.loads(path.read_text())['cases']
                initial, *transactions = case['steps']
                self.assertEqual(initial['expected'], [[['1', '1', '0'], 1], [['2', '2', None], 1]])
                self.assertEqual([s['source_rows'] for s in steps], [0, *VARIED_SIZES])
                self.assertEqual([s['source_rows'] for s in transactions], list(VARIED_SIZES))
                rows = {}
                for step in case['steps']:
                    for update in step['updates']:
                        row = update['row']
                        if update['weight'] == -1:
                            self.assertEqual(rows.pop(row['id']), row)
                        else:
                            self.assertNotIn(row['id'], rows)
                            rows[row['id']] = row
                if workload == 'updates':
                    self.assertEqual(transactions[-1]['expected'],
                                     [[['1', '1', str(sum(VARIED_SIZES))], 1], [['2', '2', None], 1]])
                else:
                    self.assertGreater(len(rows), 3)
                    self.assertNotIn('4', rows)
                    self.assertTrue(any(row['quantity'] is None and int(row['id']) > 3
                                        for row in rows.values()))

    def test_windows_keep_boundary_transaction_and_detect_clock_drift(self):
        def sample(end, count):
            io = dict(gets=count, requested_bytes=count * 2, fetched_bytes=count * 5)
            return dict(logical_ms=end, cache=dict(io=dict(foreground=io)))
        samples = [sample(299999, 1), sample(300001, 3), sample(300005, 4)]
        steps = [dict(source_rows=n) for n in (0, 299999, 2, 4)]
        self.assertEqual(list(read_windows(samples, steps, 1000)), [
            dict(end_ms=300001, gets=3, requested_bytes=6, fetched_bytes=15),
            dict(end_ms=300005, gets=1, requested_bytes=2, fetched_bytes=5)])
        slow = [sample(610000, 1), sample(611000, 2), sample(900000, 3)]
        transactions = [dict(source_rows=n) for n in (0, 610, 1, 289)]
        self.assertEqual([w['end_ms'] for w in read_windows(slow, transactions, 1)], [610000, 900000])
        samples[1]['logical_ms'] -= 1
        with self.assertRaises(ValueError):
            list(read_windows(samples, steps, 1000))
