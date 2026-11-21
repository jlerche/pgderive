#!/usr/bin/env python3
"""Indexed bytea equality through real PostgreSQL snapshot, CDC, and restart."""
from collections import Counter
import json

from native_mv_oracle import binary_difference, expected
from sql_compiler_harness import SqlFixture
from worker_harness import History, run_modes


class ByteaJoinFixture(SqlFixture):
    def __init__(self, output):
        super().__init__(output, False)
        self.left = self.name + '.auction'
        self.right = self.name + '.bid'
        self.labels = ['left_bytes', 'right_bytes', 'category', 'price']
        self.pg[1:1] = ['-q', '-c', "SET bytea_output='hex'"]
        self.query = (f'SELECT a.payload AS left_bytes, b.payload AS right_bytes, a.category, b.price '
                      f'FROM {self.left} a INNER JOIN {self.right} b ON a.payload=b.payload')
        self.seed()

    def seed(self):
        all_bytes = bytes(range(256)).hex()
        self.sql(f"""
            ALTER TABLE {self.left} ADD COLUMN payload bytea;
            ALTER TABLE {self.right} ADD COLUMN payload bytea;
            DELETE FROM {self.left};
            DELETE FROM {self.right};
            INSERT INTO {self.left}(id,category,payload) VALUES
                (1,'duplicate',decode('00ff80','hex')),
                (2,'duplicate',decode('00ff80','hex')),
                (3,NULL,decode('','hex')),
                (4,'prefix',decode('00ff8000','hex')),
                (5,'all bytes',decode('{all_bytes}','hex')),
                (6,'null key',NULL);
            INSERT INTO {self.right}(id,price,payload) VALUES
                (1,7,decode('00ff80','hex')),
                (2,7,decode('00ff80','hex')),
                (3,NULL,decode('','hex')),
                (4,8,decode('00ff800000','hex')),
                (5,9,decode('{all_bytes}','hex')),
                (6,10,NULL)
        """)

    def verify(self):
        self.verify_sql(expected(self, self.labels))
        assert binary_difference(self) == '0'
        types = self.sql(f"""SELECT array_agg(atttypid ORDER BY attnum) FROM pg_attribute
            WHERE attrelid='{self.name}.groups'::regclass AND attnum>0 AND NOT attisdropped""").strip()
        assert types == '{17,17,25,20}', types

        left = json.loads(self.sql(f"""SELECT json_agg(json_build_array(encode(payload,'hex'),category))
            FROM {self.left}"""))
        right = json.loads(self.sql(f"""SELECT json_agg(json_build_array(encode(payload,'hex'),price))
            FROM {self.right}"""))
        left = [(bytes.fromhex(key), category) for key, category in left if key is not None]
        right = [(bytes.fromhex(key), price) for key, price in right if key is not None]
        self.verify_memory(Counter(
            ('\\x' + a.hex(), '\\x' + b.hex(), category, price)
            for a, category in left for b, price in right if a == b
        ))


def qualify(output, command, _mode):
    fixture = ByteaJoinFixture(output)
    left, right = fixture.left, fixture.right
    with fixture.managed():
        fixture.run_history(command, History(
            changes=[
                f"""INSERT INTO {left}(id,category,payload) VALUES
                    (20,'same transaction',decode('0080ff00','hex')),(21,'null key',NULL);
                    INSERT INTO {right}(id,price,payload) VALUES
                    (20,20,decode('0080ff00','hex')),(21,21,NULL)""",
                f"""UPDATE {left} SET payload=decode('','hex') WHERE id=1;
                    UPDATE {right} SET payload=decode('','hex') WHERE id=1""",
                f"""DELETE FROM {left} WHERE id=2;
                    DELETE FROM {right} WHERE id=2;
                    UPDATE {left} SET payload=decode('00ff800000','hex') WHERE id=4""",
            ],
            final=f'DELETE FROM {left} WHERE id IN (1,20); DELETE FROM {right} WHERE id IN (3,20)',
            normalized=fixture.query.replace('a.payload=b.payload', 'b.payload=a.payload'),
            rejected=[],
        ))
        (output/'result.json').write_text(json.dumps({
            'native_binary': 'exact',
            'memory_oracle': 'raw byte nested loop with duplicate occurrences',
            'cold_restart': 'same slot and time',
            'transactions': 4,
            'simultaneous_changes': 'both inputs',
        }) + '\n')


if __name__ == '__main__':
    run_modes(('indexed-bytea-inner-join',), qualify)
