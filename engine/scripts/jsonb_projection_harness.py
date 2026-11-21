#!/usr/bin/env python3
"""Native JSONB through snapshot, CDC, exact retractions and cold restart."""
from collections import Counter
import hashlib
import json

from native_mv_oracle import binary_difference, expected
from sql_compiler_harness import SqlFixture
from worker_case_shard import select_cases
from worker_harness import History, run_modes


class JsonbFixture(SqlFixture):
    def __init__(self, output, mode):
        super().__init__(output, False)
        self.source = self.name + '.auction'
        self.limit = 8 if mode == 'ordered-cutoff' else None
        self.labels = ['document', 'category']
        cutoff = '' if self.limit is None else f' ORDER BY a.id LIMIT {self.limit}'
        self.query = (f'SELECT a.payload AS document,a.category FROM {self.source} a '
                      f'WHERE a.enabled IS NOT FALSE{cutoff}')
        large = ''.join(hashlib.sha256(bytes([i])).hexdigest() for i in range(48))
        self.sql(rf"""ALTER TABLE {self.source} ADD COLUMN payload jsonb;
            ALTER TABLE {self.source} ALTER COLUMN payload SET STORAGE EXTERNAL;
            DELETE FROM {self.source};
            INSERT INTO {self.source}(id,enabled,payload,category) VALUES
                (1,true,NULL,'nulls'),
                (2,true,'null','nulls'),
                (3,true,'{{"n": 1.0}}','scaled'),
                (4,true,'{{"n": 1.00}}','scaled'),
                (5,true,'{{"z":0,"a":9007199254740993,"z":[null,{{"字":"line\n\\"}}]}}','nested'),
                (6,true,'{{"a":9007199254740993,"z":[null,{{"字":"line\n\\"}}]}}','nested'),
                (7,true,jsonb_build_object('large','{large}'),'toast'),
                (8,true,'[]','array'),
                (9,true,'{{}}','object'),
                (10,false,'true','hidden')""")

    def verify(self):
        self.verify_sql(expected(self, self.labels))
        assert binary_difference(self) == '0'
        types = self.sql(f"""SELECT array_agg(atttypid ORDER BY attnum) FROM pg_attribute
            WHERE attrelid='{self.name}.groups'::regclass AND attnum>0 AND NOT attisdropped""").strip()
        assert types == '{3802,25}', types
        rows = json.loads(self.sql(f"""SELECT json_agg(json_build_array(id,enabled,payload::text,category))
            FROM {self.source}"""))
        selected = sorted((row for row in rows if row[1] is not False), key=lambda row: row[0])
        observed = json.loads(self.sql(f"""SELECT COALESCE(json_agg(json_build_array(document::text,category)),'[]')
            FROM {self.name}.groups"""))
        assert Counter(map(tuple, observed)) == Counter(
            (value, category) for _, _, value, category in selected[:self.limit])
        assert self.acknowledgement_ahead().strip() == '0'


def qualify(output, command, mode):
    fixture = JsonbFixture(output, mode)
    source = fixture.source
    with fixture.managed():
        for label, query, diagnostic in (
            ('path', f"SELECT payload #> ARRAY['n'] FROM {source}", 'operator #>'),
            ('ordering', f'SELECT payload FROM {source} ORDER BY payload LIMIT 1', 'unsupported ORDER BY native type'),
        ):
            fixture.sql('EXPLAIN ' + query)
            fixture.rejected(command, label, query)
            stderr = (output / label / 'stderr.log').read_text()
            assert diagnostic in stderr, stderr
        fixture.run_history(command, History(
            changes=[
                f"""INSERT INTO {source}(id,enabled,payload,category)
                    VALUES (0,NULL,'{{"n":1.0}}','scaled');
                    UPDATE {source} SET category='toast moved' WHERE id=7""",
                f'DELETE FROM {source} WHERE id IN (3,5); '
                f'UPDATE {source} SET enabled=true WHERE id=10',
                f"UPDATE {source} SET payload=NULL WHERE id=2; "
                f"UPDATE {source} SET payload='null' WHERE id=1",
            ],
            final=f'DELETE FROM {source} WHERE id IN (0,2,7)',
            normalized=fixture.query.replace('a.', '"D".').replace(' a WHERE', ' AS "D" WHERE'),
            rejected=[],
        ))
        (output / 'result.json').write_text(json.dumps({
            'mode': mode, 'native_binary': 'exact', 'memory_oracle': 'canonical text occurrence bag',
            'cold_restart': 'same slot and time', 'transactions': 4,
        }) + '\n')


if __name__ == '__main__':
    run_modes(select_cases(('native', 'ordered-cutoff')), qualify)
