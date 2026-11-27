#!/usr/bin/env python3
"""Qualify multi-column latest rows per key through CDC and restart."""
from collections import Counter
import json

from native_mv_oracle import binary_difference, expected
from sql_compiler_harness import SqlFixture
from worker_case_shard import select_cases
from worker_harness import History, run_modes

MODES = ('one', 'two', 'page', 'cross-page', 'left-on', 'inner-on', 'tree-on', 'all', 'distinct', 'distinct-page', 'ties')


class LatestStatus(SqlFixture):
    def __init__(self, output, mode):
        super().__init__(output, False, index='lateral_latest_status')
        self.orders, self.statuses = self.name + '.auction', self.name + '.bid'
        self.on = mode in ('left-on', 'inner-on', 'tree-on')
        self.region = self.name + '.region' if mode == 'tree-on' else None
        self.distinct = mode in ('distinct', 'distinct-page')
        self.ties = mode == 'ties'
        self.limit = None if mode in ('all', 'distinct') else 1 if mode == 'one' or self.on or self.ties else 2
        self.offset = 1 if mode in ('page', 'cross-page', 'distinct-page') else 0
        self.join = {'cross-page': 'CROSS', 'inner-on': 'INNER'}.get(mode, 'LEFT')
        self.sql(f"""ALTER TABLE {self.statuses} ADD COLUMN status text COLLATE "C",
                ADD COLUMN seen timestamp(3), ADD COLUMN eligible boolean;
            DELETE FROM {self.orders}; DELETE FROM {self.statuses};
            INSERT INTO {self.orders}(id,category,group_id) VALUES
                (1,'first',1),(2,'first',1),(3,'missing',2),(4,'null-key',NULL),(5,'third',3);
            INSERT INTO {self.statuses}(id,auction,price,status,seen,eligible) VALUES
                (1,1,10,'accepted','2024-01-01 02:00:00.123',true),
                (2,1,20,'shipped','2024-01-01 02:00:00.123',true),
                (3,1,30,'pending',NULL,true),
                (4,NULL,40,'unmatched','2024-01-03',true),
                (5,1,50,'ineligible','2024-01-03',false),
                (6,3,NULL,NULL,'2024-01-04',true)""")
        if self.limit != 1 or self.ties:
            self.sql(f"""INSERT INTO {self.statuses}(id,auction,price,status,seen,eligible)
                VALUES(8,1,20,'shipped','2024-01-01 02:00:00.123',true)""")
        if self.ties:
            self.sql(f"""UPDATE {self.statuses} SET seen=NULL WHERE id=6;
                INSERT INTO {self.statuses}(id,auction,price,status,seen,eligible)
                VALUES(9,3,17,'waiting',NULL,true)""")
        if self.distinct:
            self.sql(f"""INSERT INTO {self.statuses}(id,auction,price,status,seen,eligible)
                VALUES(9,2,20,'shipped','2024-01-01 02:00:00.123',true),
                      (10,3,NULL,NULL,'2024-01-04',true)""")
        if self.region:
            self.sql(f"""CREATE TABLE {self.region}(customer bigint PRIMARY KEY, ceiling bigint);
                ALTER TABLE {self.region} REPLICA IDENTITY FULL;
                ALTER PUBLICATION {self.name} ADD TABLE {self.region};
                INSERT INTO {self.region} VALUES(1,15),(2,25),(3,35),(4,45)""")
        elif self.on:
            self.sql(f"""ALTER TABLE {self.orders} ADD COLUMN ceiling bigint;
                UPDATE {self.orders} SET ceiling=CASE id WHEN 1 THEN 15 WHEN 2 THEN 25 END""")
        offset_clause = f' OFFSET {self.offset}' if self.offset else ''
        ordered = ''
        if self.limit is not None:
            keys = 's.seen DESC NULLS LAST, s.id DESC'
            if self.distinct:
                keys = 'seen DESC NULLS LAST, status DESC NULLS LAST, amount DESC NULLS LAST'
            ordered = f'ORDER BY {keys} LIMIT {self.limit}{offset_clause}'
        if self.ties:
            ordered = 'ORDER BY s.seen DESC NULLS LAST FETCH FIRST 1 ROW WITH TIES'
        condition = '' if self.join == 'CROSS' else ' ON true'
        if self.on:
            condition = ' ON p.amount <= a.ceiling'
        source = f'{self.orders} a'
        if self.region:
            source += f' JOIN {self.region} r ON r.customer=a.id'
            condition = ' ON p.amount <= r.ceiling'
        self.query = f"""SELECT a.category AS customer, p.status, p.seen, p.amount
            FROM {source}
            {self.join} JOIN LATERAL (
                SELECT {'DISTINCT ' if self.distinct else ''}s.status, s.seen, s.price AS amount FROM {self.statuses} s
                WHERE s.auction=a.group_id AND s.eligible=true
                {ordered}
            ) p{condition}"""

    def verify(self):
        labels = ['customer', 'status', 'seen', 'amount']
        self.verify_sql(expected(self, labels))
        assert binary_difference(self) == '0', 'lateral latest-row binary output differs'
        columns = """SELECT json_agg(json_build_array(attname,atttypid,atttypmod,attcollation)
            ORDER BY attnum) FROM pg_attribute WHERE attrelid='%s'::regclass
            AND attnum>0 AND NOT attisdropped"""
        assert self.sql(columns % (self.name + '.groups')) == self.sql(
            columns % (self.name + '.pgderive_native_oracle'))
        orders = json.loads(self.sql(f'SELECT json_agg(a) FROM {self.orders} a'))
        statuses = json.loads(self.sql(f'SELECT json_agg(s) FROM {self.statuses} s'))
        if self.region:
            ceilings = dict(json.loads(self.sql(f'SELECT json_agg(ARRAY[customer,ceiling]) FROM {self.region}')))
            orders = [dict(order, ceiling=ceilings[order['id']])
                      for order in orders if order['id'] in ceilings]
        bag = Counter()
        for order in orders:
            key = order['group_id']
            candidates = [s for s in statuses
                          if key is not None and s['auction'] == key and s['eligible'] is True]
            if self.distinct:
                candidates = list({(s['status'], s['seen'], s['price']): s for s in candidates}.values())
            winners = candidates
            if self.ties and candidates:
                latest = max((s['seen'] for s in candidates if s['seen'] is not None), default=None)
                winners = [s for s in candidates if s['seen'] == latest]
            elif self.limit is not None:
                winners = sorted(candidates, key=self.sort_key, reverse=True)[self.offset:self.offset + self.limit]
            if self.on:
                ceiling = order['ceiling']
                winners = [s for s in winners if ceiling is not None and s['price'] is not None
                           and s['price'] <= ceiling]
            if not winners and self.join == 'LEFT':
                bag[order['category'], None, None, None] += 1
            values = [(winner['status'], winner['seen'], winner['price']) for winner in winners]
            for payload in values:
                bag[(order['category'], *payload)] += 1
        self.verify_memory(bag)

    def sort_key(self, row):
        if self.distinct:
            return tuple((row[field] is not None, row[field]) for field in ('seen', 'status', 'price'))
        return row['seen'] is not None, row['seen'], row['id']


def qualify(output, command, mode):
    fixture = LatestStatus(output, mode)
    a, b = fixture.orders, fixture.statuses
    with fixture.managed():
        if fixture.limit is not None and not fixture.ties:
            tie_break = ', status DESC NULLS LAST, amount DESC NULLS LAST' if fixture.distinct else ', s.id DESC'
            fixture.rejected(command, 'ambiguous-cutoff', fixture.query.replace(tie_break, ''))
            error = (output / 'ambiguous-cutoff' / 'stderr.log').read_text()
            assert 'correlated row cutoff requires ORDER BY' in error, error
        if fixture.ties:
            offset = fixture.query.replace('FETCH FIRST', 'OFFSET 1 FETCH FIRST')
            fixture.rejected(command, 'ambiguous-offset', offset)
            error = (output / 'ambiguous-offset' / 'stderr.log').read_text()
            assert 'correlated row cutoff requires ORDER BY' in error, error
        if mode == 'two':
            fixture.rejected(command, 'excessive-cutoff', fixture.query.replace('LIMIT 2', 'LIMIT 1025'))
            error = (output / 'excessive-cutoff' / 'stderr.log').read_text()
            assert 'LIMIT + OFFSET <= 1024' in error, error
        if mode == 'page':
            fixture.rejected(command, 'excessive-page', fixture.query.replace('OFFSET 1', 'OFFSET 1023'))
            error = (output / 'excessive-page' / 'stderr.log').read_text()
            assert 'LIMIT + OFFSET <= 1024' in error, error
        if mode == 'distinct':
            distinct_on = fixture.query.replace('SELECT DISTINCT s.status', 'SELECT DISTINCT ON (s.status) s.status')
            fixture.rejected(command, 'distinct-on', distinct_on)
            error = (output / 'distinct-on' / 'stderr.log').read_text()
            assert 'lateral DISTINCT ON is unsupported' in error, error
        if mode == 'distinct-page':
            hidden = fixture.query.replace('ORDER BY seen', 'ORDER BY s.auction, seen')
            fixture.rejected(command, 'hidden-order-key', hidden)
            error = (output / 'hidden-order-key' / 'stderr.log').read_text()
            assert 'lateral DISTINCT ORDER BY requires visible output labels' in error, error
        cutoff_update = ''
        if fixture.region:
            cutoff_update = (f'; UPDATE {fixture.region} SET ceiling=60 WHERE customer=2'
                             f"; UPDATE {a} SET category='adjusted' WHERE id=1")
        elif fixture.on:
            cutoff_update = f'; UPDATE {a} SET ceiling=60 WHERE id=2'
        final = f"DELETE FROM {b} WHERE id IN (3,5,8); UPDATE {a} SET category='moved' WHERE id=2"
        if fixture.region:
            final += f'; DELETE FROM {fixture.region} WHERE customer=1'
        fixture.run_history(command, History(
            changes=[
                f'DELETE FROM {b} WHERE id=2',
                f"""INSERT INTO {b}(id,auction,price,status,seen,eligible)
                    VALUES(7,2,60,'paid','2024-01-03 03:00:00.321',true);
                    UPDATE {a} SET group_id=2 WHERE id=2""",
                f'UPDATE {b} SET auction=2 WHERE id=1; UPDATE {b} SET eligible=true WHERE id=5'
                + cutoff_update,
                f"UPDATE {b} SET seen='2024-01-05',status='packed' WHERE id=3; "
                f"UPDATE {a} SET group_id=1 WHERE id=3",
            ],
            final=final,
            normalized=fixture.query.replace('SELECT', 'select'),
            rejected=[],
        ))
        (output / 'result.json').write_text(json.dumps({
            'native_binary_and_metadata': True, 'independent_oracle': True,
            'cold_restart': True, 'ambiguous_order_rejected': fixture.limit is not None,
            'limit': fixture.limit, 'offset': fixture.offset,
            'join': fixture.join.lower(), 'post_cutoff_on': fixture.on,
            'distinct': fixture.distinct, 'with_ties': fixture.ties,
        }) + '\n')


if __name__ == '__main__':
    run_modes(select_cases(MODES), qualify)
