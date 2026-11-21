#!/usr/bin/env python3
"""Native bytea operations across snapshot, CDC, and a cold worker restart."""
from collections import Counter
import hashlib
import json
import subprocess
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
        self.labels = ['bytes', 'encoded', 'decoded', 'roundtrip', 'null_input', 'null_format',
                       'equal', 'unequal', 'same', 'joined', 'joined_null']
        self.query = (f"SELECT a.payload AS bytes, pg_catalog.encode(a.payload,'hEx') AS encoded, "
                      "decode(a.hex_input,'hex') AS decoded, "
                      "encode(decode(a.hex_input,'hex'),'hex') AS roundtrip, "
                      "encode(NULL,'hex') AS null_input, decode(a.hex_input,NULL) AS null_format, "
                      "a.payload = decode(a.hex_input,'hex') AS equal, "
                      "a.payload <> decode(a.hex_input,'hex') AS unequal, "
                      "a.payload IS NOT DISTINCT FROM decode(a.hex_input,'hex') AS same, "
                      "decode(a.hex_input,'hex') || decode('00FF','hex') AS joined, "
                      "a.payload || NULL AS joined_null "
                      f"FROM {self.source} a WHERE a.category IS NOT NULL "
                      "AND (a.payload IS NULL OR a.payload <> decode('ffff','hex'))")

    def verify(self):
        self.verify_sql(expected(self, self.labels))
        assert binary_difference(self) == '0'
        types = self.sql(f"""SELECT array_agg(atttypid ORDER BY attnum) FROM pg_attribute
            WHERE attrelid='{self.name}.groups'::regclass AND attnum>0 AND NOT attisdropped""").strip()
        assert types == '{17,25,17,25,25,17,16,16,16,17,17}', types

        raw = json.loads(self.sql(f"""SELECT json_agg(json_build_array(category,encode(payload,'hex'),hex_input))
            FROM {self.source}"""))
        def project(value, text):
            decoded = None if text is None else bytes.fromhex(text).hex()
            known = value is not None and decoded is not None
            same = value == decoded
            joined = None if decoded is None else decoded + '00ff'
            return (value, value, decoded, decoded, None, None,
                    same if known else None, not same if known else None, same, joined, None)

        expected_bytes = Counter(project(value, text) for category, value, text in raw
                                 if category is not None and value != 'ffff')
        observed = json.loads(self.sql(f"""SELECT json_agg(json_build_array(encode(bytes,'hex'),encoded,
            encode(decoded,'hex'),roundtrip,null_input,encode(null_format,'hex'),
            equal,unequal,same,encode(joined,'hex'),encode(joined_null,'hex'))) FROM {self.name}.groups"""))
        assert Counter(map(tuple, observed)) == expected_bytes
        assert self.acknowledgement_ahead().strip() == '0'

    def recover_bad_hex(self, command, label, payload, diagnostic):
        worker = self.start(command, label)
        worker.event('ready')
        progress = f"SELECT to_jsonb(p)-'fence' FROM {self.name}.pgderive_progress p"
        bag = f"SELECT jsonb_agg(g ORDER BY tuple) FROM {self.bag_relation()} g"
        prior, output = self.sql(progress), self.sql(bag)
        self.sql(f"INSERT INTO {self.source}(id,category,hex_input) VALUES (200,'invalid',{payload})")
        native = subprocess.run(self.pg + [self.query], env=self.environment, capture_output=True, text=True)
        (self.output / label / 'postgres-error.log').write_text(native.stderr)
        assert native.returncode != 0 and diagnostic in native.stderr, native.stderr
        event = worker.event('evaluation_blocked', 60)
        assert diagnostic in event['error'], event
        assert self.sql(progress) == prior and self.sql(bag) == output
        assert self.acknowledgement_ahead().strip() == '0'
        self.sql(f'DELETE FROM {self.source} WHERE id=200')
        worker.event('published', 60)
        assert self.sql(progress) != prior
        worker.abort()
        self.verify()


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
            fixture.sql(f"""ALTER TABLE {source} ADD COLUMN payload bytea, ADD COLUMN hex_input text;
                ALTER TABLE {source} ALTER COLUMN payload SET STORAGE EXTERNAL;
                UPDATE {source} SET payload=CASE id
                    WHEN 1 THEN {odd} WHEN 2 THEN {odd} WHEN 3 THEN {empty}
                    WHEN 4 THEN {large} WHEN 5 THEN decode('AF00ff','hex') END, hex_input=CASE id
                    WHEN 1 THEN E' aF\\t00\\r\\nFF ' WHEN 2 THEN 'Af00fF'
                    WHEN 3 THEN '' WHEN 4 THEN ' ' WHEN 5 THEN 'Af00 ff' END""")
            for label, query, diagnostic in (
                ('base64', f"SELECT encode(a.payload,'base64') FROM {source} a", 'supports only the hex format'),
                ('escape', f"SELECT decode(a.category,'escape') FROM {source} a", 'supports only the hex format'),
                ('variable-format', f'SELECT decode(a.hex_input,a.category) FROM {source} a',
                 'requires a constant hex format'),
                ('mixed-concat', f'SELECT a.payload || a.category FROM {source} a',
                 'bytea concatenation requires two bytea operands'),
                ('outer-bytea-join', f'SELECT a.payload FROM {source} a LEFT JOIN {source} b '
                 'ON a.payload=b.payload', 'bytea comparisons in JOIN ON are unsupported'),
                ('range-bytea-join', f'SELECT a.payload FROM {source} a JOIN {source} b '
                 'ON a.payload<b.payload', 'bytea comparisons in JOIN ON are unsupported'),
                ('computed-bytea-join', f'SELECT a.payload FROM {source} a JOIN {source} b '
                 "ON (a.payload || decode('','hex'))=b.payload",
                 'bytea comparisons in JOIN ON are unsupported'),
            ):
                fixture.sql('EXPLAIN ' + query)
                fixture.rejected(command, label, query)
                stderr = (output / label / 'stderr.log').read_text()
                assert diagnostic in stderr, stderr
            assert fixture.sql(f"SELECT to_regclass('{fixture.name}.pgderive_worker_registration') IS NULL").strip() == 't'
            assert fixture.sql(f"SELECT count(*) FROM pg_replication_slots WHERE database='{db}'").strip() == '0'
            fixture.run_history(command, History(
                changes=[
                    f"INSERT INTO {source}(id,category,payload,hex_input) VALUES (100,'new',{odd},'Af 00 Ff'),(101,'new',{empty},'')",
                    f"UPDATE {source} SET payload={empty}, hex_input=NULL WHERE id=1; DELETE FROM {source} WHERE id=2",
                    f"UPDATE {source} SET category=NULL WHERE id=4; UPDATE {source} SET payload=NULL WHERE id=3",
                    f"UPDATE {source} SET category='back' WHERE id=4; UPDATE {source} SET payload=decode('ffff','hex') WHERE id=101",
                ],
                final=f'DELETE FROM {source} WHERE id IN (4,100)',
                normalized=fixture.query.replace('a.', '"A".').replace(' a WHERE', ' AS "A" WHERE'),
                rejected=[],
            ))
            fixture.recover_bad_hex(command, 'odd-length', "'ABC'", 'odd number of digits')
            fixture.recover_bad_hex(command, 'invalid-digit', "'A f'", 'invalid hexadecimal digit: " "')
            (output/'result.json').write_text(json.dumps({
                'native_binary': 'exact', 'memory_oracle': 'exact',
                'database_bytea_output': 'escape', 'cold_restart': 'same slot and time',
                'postgres_types': ['bytea', 'text'], 'transactions': 5,
                'malformed_hex': 'native errors and durable recovery',
                'bytea_operators': ['=', '<>', 'IS NOT DISTINCT FROM', '||'],
            })+'\n')


if __name__ == '__main__':
    run_modes(('native',), qualify)
