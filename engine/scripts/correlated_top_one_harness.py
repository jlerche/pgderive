#!/usr/bin/env python3
"""Qualify a latest-status report over a correlated per-order cutoff."""
from collections import Counter
import json

from native_mv_oracle import binary_difference, expected
from sql_compiler_harness import SqlFixture
from worker_harness import History, harness_arguments


class LatestStatus(SqlFixture):
    def __init__(self, output):
        super().__init__(output, False, index='latest_status')
        self.orders, self.statuses = self.name + '.auction', self.name + '.bid'
        self.sql(f"""ALTER TABLE {self.statuses} ADD COLUMN status text COLLATE "C";
            DELETE FROM {self.orders}; DELETE FROM {self.statuses};
            INSERT INTO {self.orders}(id,category,group_id) VALUES
              (1,'first',1),(2,'first',1),(3,'missing',2),(4,'null-key',NULL);
            INSERT INTO {self.statuses}(id,auction,price,status) VALUES
              (1,1,10,'accepted'),(2,1,10,'shipped'),(3,1,NULL,'pending'),
              (4,NULL,15,'unmatched'),(5,9,20,'unrelated')""")
        self.ordering = 'ORDER BY s.price DESC NULLS LAST, s.id DESC'
        self.query = f"""SELECT a.category AS customer,
            (SELECT s.status FROM {self.statuses} s WHERE s.auction=a.group_id
             {self.ordering} LIMIT 1) AS latest_status
            FROM {self.orders} a"""

    def verify(self):
        self.verify_sql(expected(self, ['customer', 'latest_status']))
        assert binary_difference(self) == '0', 'latest-status send bytes differ'
        orders = json.loads(self.sql(f'SELECT json_agg(a) FROM {self.orders} a'))
        statuses = json.loads(self.sql(f'SELECT json_agg(s) FROM {self.statuses} s'))
        bag = Counter()
        for order in orders:
            key = order['group_id']
            candidates = [s for s in statuses if key is not None and s['auction'] == key]
            winner = max(candidates, key=lambda s: (s['price'] is not None, s['price'], s['id']),
                         default=None)
            bag[order['category'], winner['status'] if winner else None] += 1
        self.verify_memory(bag)

    def check_ambiguous_order(self, command):
        self.rejected(command, 'ambiguous-cutoff', self.query.replace(', s.id DESC', ''))
        error = (self.output / 'ambiguous-cutoff' / 'stderr.log').read_text()
        assert 'correlated row cutoff requires ORDER BY' in error, error
        assert self.sql(f"SELECT to_regclass('{self.name}.pgderive_worker_registration') IS NULL").strip() == 't'


def qualify(output, command):
    fixture = LatestStatus(output)
    a, b = fixture.orders, fixture.statuses
    with fixture.managed():
        fixture.check_ambiguous_order(command)
        fixture.run_history(command, History(
            changes=[
                f"DELETE FROM {b} WHERE id=2",
                f"INSERT INTO {b}(id,auction,price,status) VALUES(6,2,11,'paid'); "
                f"UPDATE {a} SET group_id=2 WHERE id=2",
                f"UPDATE {b} SET auction=2,price=12,status=NULL WHERE id=1",
                f"UPDATE {b} SET price=13,status='packed' WHERE id=3; "
                f"UPDATE {a} SET group_id=1 WHERE id=3",
            ],
            final=f"DELETE FROM {b} WHERE id=1; UPDATE {a} SET category='moved' WHERE id=2",
            normalized=fixture.query.replace('SELECT', 'select'),
            rejected=[],
        ))
        (output / 'result.json').write_text(json.dumps({
            'native_bag_and_binary': True, 'independent_oracle': True,
            'cold_restart': True, 'ambiguous_order_rejected': True,
        }) + '\n')


if __name__ == '__main__':
    qualify(*harness_arguments())
