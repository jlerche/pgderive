#!/usr/bin/env python3
"""Qualify a per-order report using an explicitly grouped scalar aggregate."""
from collections import Counter
import json

from native_mv_oracle import binary_difference, expected
from sql_compiler_harness import SqlFixture
from worker_case_shard import select_cases
from worker_harness import History, run_modes

MODES = ('scalar', 'lateral')


class GroupedScalar(SqlFixture):
    def __init__(self, output, mode):
        super().__init__(output, False, index='grouped_scalar')
        self.outer, self.inner = self.name + '.auction', self.name + '.bid'
        self.lateral = mode == 'lateral'
        self.query = f"""SELECT a.category AS customer,
            (SELECT count(b.price) FROM {self.inner} b
             WHERE b.auction=a.group_id GROUP BY b.auction HAVING count(*)>=2) AS priced
            FROM {self.outer} a"""
        self.labels = ['customer', 'priced']
        if self.lateral:
            self.labels.append('quotes')
            self.query = f"""SELECT a.category AS customer, p.priced, p.quotes
                FROM {self.outer} a
                LEFT JOIN LATERAL (
                    SELECT count(b.price) AS priced, count(*) AS quotes FROM {self.inner} b
                    WHERE b.auction=a.group_id GROUP BY b.auction HAVING count(*)>=2
                ) p ON true"""
        self.sql(f"""DELETE FROM {self.outer}; DELETE FROM {self.inner};
            INSERT INTO {self.outer}(id,category,group_id) VALUES
                (1,'duplicate',1),(2,'duplicate',1),(3,'zero',2),
                (4,'missing',3),(5,'null-key',NULL),(6,'below-having',4);
            INSERT INTO {self.inner} VALUES
                (1,1,7),(2,1,7),(3,2,NULL),(4,2,NULL),
                (5,4,10),(6,NULL,8),(7,NULL,8)""")

    def verify(self):
        self.verify_sql(expected(self, self.labels))
        assert binary_difference(self) == '0', 'grouped scalar send bytes differ'
        outer = json.loads(self.sql(f'SELECT json_agg(a) FROM {self.outer} a'))
        inner = json.loads(self.sql(f'SELECT json_agg(b) FROM {self.inner} b'))
        bag = Counter()
        for row in outer:
            key = row['group_id']
            matches = [b for b in inner if key is not None and b['auction'] == key]
            priced = sum(b['price'] is not None for b in matches) if len(matches) >= 2 else None
            values = (row['category'], priced)
            if self.lateral:
                values += (len(matches) if priced is not None else None,)
            bag[values] += 1
        self.verify_memory(bag)


def qualify(output, command, mode):
    fixture = GroupedScalar(output, mode)
    a, b = fixture.outer, fixture.inner
    with fixture.managed():
        fixture.rejected(command, 'extra-group-key',
                         fixture.query.replace('GROUP BY b.auction', 'GROUP BY b.auction,b.price'))
        error = (output / 'extra-group-key' / 'stderr.log').read_text()
        assert 'GROUP BY must match the inner correlation columns' in error, error
        fixture.rejected(command, 'fallible-aggregate',
                         fixture.query.replace('count(b.price)', 'sum(b.price)'))
        error = (output / 'fallible-aggregate' / 'stderr.log').read_text()
        assert 'support only COUNT aggregates' in error, error
        fixture.run_history(command, History(
            changes=[
                f'DELETE FROM {b} WHERE id=2',
                f'UPDATE {b} SET auction=1 WHERE id=5; UPDATE {a} SET group_id=1 WHERE id=6',
                f'UPDATE {b} SET price=9 WHERE id=3; INSERT INTO {b} VALUES(8,3,10),(9,3,NULL)',
            ],
            final=f'DELETE FROM {b} WHERE id IN (3,4); UPDATE {a} SET group_id=3 WHERE id=2',
            normalized=fixture.query.replace('SELECT', 'select'),
            rejected=[],
        ))
        (output / 'result.json').write_text(json.dumps({
            'native_bag_and_binary': True, 'independent_oracle': True,
            'cold_restart': True, 'extra_group_key_rejected': True,
            'fallible_aggregate_rejected': True, 'mode': mode,
        }) + '\n')


if __name__ == '__main__':
    run_modes(select_cases(MODES), qualify)
