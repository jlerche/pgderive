#!/usr/bin/env python3
"""Native bytea projection across snapshot, CDC, and a cold worker restart."""
from collections import Counter
import hashlib
import json
from uuid import uuid4

from multi_tenant_memory_harness import database
from native_mv_oracle import binary_difference, expected
from sql_compiler_harness import SqlFixture
from worker_harness import History, run_modes


def literal(payload):
    return f"'\\x{payload.hex()}'::bytea"


class ByteaFixture(SqlFixture):
    def __init__(self, output, db):
        super().__init__(output, False, database=db)
        self.source = self.name + '.auction'
        self.labels = ['bytes']
        self.query = f'SELECT a.payload AS bytes FROM {self.source} a WHERE a.category IS NOT NULL'

    def verify(self):
        self.verify_sql(expected(self, self.labels))
        assert binary_difference(self) == '0'
        assert self.sql(f"""SELECT atttypid FROM pg_attribute
            WHERE attrelid='{self.name}.groups'::regclass AND attname='bytes'""").strip() == '17'

        raw = json.loads(self.sql(f"""SELECT json_agg(json_build_array(category,encode(payload,'hex')))
            FROM {self.source}"""))
        expected_bytes = Counter(value for category, value in raw if category is not None)
        observed = json.loads(self.sql(f"""SELECT json_agg(encode(bytes,'hex'))
            FROM {self.name}.groups"""))
        assert Counter(observed) == expected_bytes
        assert self.acknowledgement_ahead().strip() == '0'


def qualify(output, command, _mode):
    with database('bytea_' + uuid4().hex, output) as db:
        fixture = ByteaFixture(output, db)
        source = fixture.source
        odd = literal(bytes(range(256)))
        empty = literal(b'')
        # Force external storage to exercise an unchanged TOAST value in pgoutput.
        large = literal(b''.join(hashlib.sha256(bytes([i])).digest() for i in range(96)))
        with fixture.managed():
            fixture.sql(f"ALTER DATABASE {db} SET bytea_output = 'escape'")
            assert fixture.sql('SHOW bytea_output').strip() == 'escape'
            fixture.sql(f"""ALTER TABLE {source} ADD COLUMN payload bytea;
                ALTER TABLE {source} ALTER COLUMN payload SET STORAGE EXTERNAL;
                UPDATE {source} SET payload=CASE id
                    WHEN 1 THEN {odd} WHEN 2 THEN {odd} WHEN 3 THEN {empty}
                    WHEN 4 THEN {large} END""")
            for label, expression, diagnostic in (
                ('encode', "encode(a.payload,'hex')", 'function encode is not available in-engine'),
                ('decode', "decode(a.category,'hex')", 'function decode is not available in-engine'),
                ('concat', 'a.payload || a.payload', 'concatenation requires text operands'),
                ('equality', 'a.payload = a.payload', 'unsupported comparison type'),
            ):
                query = fixture.query.replace('a.payload AS bytes', expression)
                fixture.sql('EXPLAIN ' + query)
                fixture.rejected(command, label, query)
                stderr = (output / label / 'stderr.log').read_text()
                assert diagnostic in stderr, stderr
            assert fixture.sql(f"SELECT to_regclass('{fixture.name}.pgderive_worker_registration') IS NULL").strip() == 't'
            assert fixture.sql(f"SELECT count(*) FROM pg_replication_slots WHERE database='{db}'").strip() == '0'
            fixture.run_history(command, History(
                changes=[
                    f"INSERT INTO {source}(id,category,payload) VALUES (100,'new',{odd}),(101,'new',{empty})",
                    f"UPDATE {source} SET payload={empty} WHERE id=1; DELETE FROM {source} WHERE id=2",
                    f"UPDATE {source} SET category=NULL WHERE id=4; UPDATE {source} SET payload=NULL WHERE id=3",
                    f"UPDATE {source} SET category='back' WHERE id=4",
                ],
                final=f'DELETE FROM {source} WHERE id IN (4,100)',
                normalized=fixture.query.replace('a.', '"A".').replace(' a WHERE', ' AS "A" WHERE'),
                rejected=[],
            ))
            (output/'result.json').write_text(json.dumps({
                'native_binary': 'exact', 'memory_oracle': 'exact',
                'database_bytea_output': 'escape', 'cold_restart': 'same slot and time',
                'postgres_types': ['bytea'], 'transactions': 5,
            })+'\n')


if __name__ == '__main__':
    run_modes(('native',), qualify)
