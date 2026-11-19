#!/usr/bin/env python3
"""Ordered bytea occurrences against PostgreSQL and a raw-bytes sort oracle."""
from collections import Counter
import json

from native_mv_oracle import binary_difference, expected
from sql_compiler_harness import SqlFixture
from worker_harness import History, run_modes
from worker_case_shard import select_cases


VALUES = (None, None, '', '00', '0000', '7f', '80', 'ff', 'ff', 'ff00')


class ByteaOrderingFixture(SqlFixture):
    def __init__(self, output, mode):
        super().__init__(output, False)
        self.source = self.name + '.auction'
        self.ties = mode == 'descending-ties'
        self.labels = ['payload', 'lt', 'le', 'gt', 'ge']
        ref = "decode('80','hex')"
        sort = ('ORDER BY a.payload DESC NULLS FIRST FETCH FIRST 4 ROWS WITH TIES' if self.ties
                else 'ORDER BY a.payload ASC NULLS LAST LIMIT 5 OFFSET 1')
        self.query = (f'SELECT a.payload, a.payload<{ref} AS lt, a.payload<={ref} AS le, '
                      f'a.payload>{ref} AS gt, a.payload>={ref} AS ge '
                      f'FROM {self.source} a {sort}')
        self.pg[1:1] = ['-q', '-c', "SET bytea_output='hex'"]
        rows = ','.join(f"({i},NULL,{self.literal(value)})" for i, value in enumerate(VALUES, 1))
        self.sql(f'''ALTER TABLE {self.source} ADD COLUMN payload bytea;
            DELETE FROM {self.source};
            INSERT INTO {self.source}(id,category,payload) VALUES {rows}''')

    @staticmethod
    def literal(value):
        return 'NULL' if value is None else f"decode('{value}','hex')"

    def verify(self):
        self.verify_sql(expected(self, self.labels))
        assert binary_difference(self) == '0'
        raw = json.loads(self.sql(f"SELECT json_agg(encode(payload,'hex')) FROM {self.source}"))
        nulls = [None for value in raw if value is None]
        values = sorted((bytes.fromhex(value) for value in raw if value is not None), reverse=self.ties)
        if self.ties:
            ordered = nulls + values
            cutoff = ordered[3]
            selected = ordered[:4] + [value for value in ordered[4:] if value == cutoff]
        else:
            selected = (values + nulls)[1:6]
        edge = bytes.fromhex('80')
        self.verify_memory(Counter(
            (None, None, None, None, None) if value is None else
            ('\\x' + value.hex(), value < edge, value <= edge, value > edge, value >= edge)
            for value in selected
        ))


def qualify(output, command, mode):
    fixture = ByteaOrderingFixture(output, mode)
    source = fixture.source
    with fixture.managed():
        fixture.run_history(command, History(
            changes=[
                f"INSERT INTO {source}(id,payload) VALUES (31,decode('ff','hex')),(32,decode('00','hex'))",
                f"UPDATE {source} SET payload=decode('00ff','hex') WHERE id=10; "
                f"UPDATE {source} SET payload=NULL WHERE id=7",
                f"DELETE FROM {source} WHERE id IN (1,6,8); "
                f"UPDATE {source} SET payload=decode('8000','hex') WHERE id=2",
            ],
            final=f'DELETE FROM {source} WHERE id IN (3,9,31,32)',
            normalized=fixture.query.replace('a.', '"B".').replace(' a ORDER', ' AS "B" ORDER'),
            rejected=[],
        ))
        (output/'result.json').write_text(json.dumps({
            'mode': mode, 'native_binary': 'exact', 'memory_oracle': 'unsigned byte sort',
            'cold_restart': 'same slot and time', 'transactions': 4,
        }) + '\n')


if __name__ == '__main__':
    run_modes(select_cases(('ascending-offset', 'descending-ties')), qualify)
