#!/usr/bin/env python3
"""Native text[] projection and exact retractions through cold restart."""
from collections import Counter
import hashlib
import json
from uuid import uuid4

from multi_tenant_memory_harness import database
from native_mv_oracle import binary_difference, expected
from sql_compiler_harness import SqlFixture
from worker_case_shard import select_cases
from worker_harness import History, run_modes


class TextArrayFixture(SqlFixture):
    def __init__(self, output, mode, db):
        super().__init__(output, False, database=db)
        self.source = self.name + '.auction'
        self.star = mode == 'ordered-star'
        self.labels = ['id', 'category', 'items'] if self.star else ['items', 'category']
        select = 'a.*' if self.star else 'a.items,a.category'
        cutoff = ' ORDER BY a.id LIMIT 8' if self.star else ''
        self.query = f'SELECT {select} FROM {self.source} a WHERE a.category IS NOT NULL{cutoff}'
        self.sql(f'ALTER DATABASE {db} SET array_nulls=off')
        assert self.sql('SHOW array_nulls').strip() == 'off'
        self.pg[1:1] = ['-q', '-c', 'SET array_nulls=on']
        large = ''.join(hashlib.sha256(bytes([i])).hexdigest() for i in range(48))
        self.sql(rf"""ALTER TABLE {self.source} DROP COLUMN enabled, DROP COLUMN token,
                DROP COLUMN group_id, ADD COLUMN items text[] COLLATE pg_catalog."C";
            ALTER TABLE {self.source} ALTER COLUMN items SET STORAGE EXTERNAL;
            DELETE FROM {self.source};
            INSERT INTO {self.source}(id,category,items) VALUES
                (1,'nulls',NULL), (2,'nulls','{{}}'),
                (3,'shape','{{x,NULL,"NULL"}}'),
                (4,'shape','[-2:0]={{x,NULL,"NULL"}}'),
                (5,'shape','{{{{x,NULL,"NULL"}}}}'),
                (6,'shape','[-2:0]={{x,NULL,"NULL"}}'),
                (7,'escapes',ARRAY[' a,b ','{{x}}','""',chr(92),'字','',NULL,'null']),
                (8,'toast',ARRAY['{large}',NULL]),
                (9,NULL,'{{hidden}}'),
                (10,'shape','[0:0][-3:-1]={{{{x,NULL,"NULL"}}}}')""")

    def verify(self):
        self.verify_sql(expected(self, self.labels))
        assert binary_difference(self) == '0'
        attribute = self.sql(f"""SELECT json_build_array(atttypid::integer,attcollation::regcollation::text)
            FROM pg_attribute WHERE attrelid='{self.name}.groups'::regclass AND attname='items'""")
        assert json.loads(attribute) == [1009, '"C"'], attribute
        rows = json.loads(self.sql(f"""SELECT json_agg(json_build_array(id,category,items::text) ORDER BY id)
            FROM {self.source} WHERE category IS NOT NULL"""))
        fields = 'id,category,items::text' if self.star else 'items::text,category'
        observed = json.loads(self.sql(f"SELECT json_agg(json_build_array({fields})) FROM {self.name}.groups"))
        selected = rows[:8] if self.star else [(items, category) for _, category, items in rows]
        assert Counter(map(tuple, observed)) == Counter(map(tuple, selected))
        assert self.acknowledgement_ahead().strip() == '0'


def qualify(output, command, mode):
    with database('arr_' + uuid4().hex, output) as db:
        fixture = TextArrayFixture(output, mode, db)
        source = fixture.source
        with fixture.managed():
            for label, sql, diagnostic in (
                ('cardinality', f'SELECT cardinality(items) FROM {source}', 'function cardinality is not available'),
                ('ordering', f'SELECT items FROM {source} ORDER BY items LIMIT 1', 'unsupported ORDER BY native type'),
            ):
                fixture.sql('EXPLAIN ' + sql)
                fixture.rejected(command, label, sql)
                stderr = (output / label / 'stderr.log').read_text()
                assert diagnostic in stderr, stderr
            normalized = fixture.query.replace('a.*', 'a.id,a.category,a.items')
            normalized = normalized.replace('a.', '"T".').replace(' a WHERE', ' AS "T" WHERE')
            fixture.run_history(command, History(
                changes=[
                    f"""INSERT INTO {source}(id,category,items) VALUES (0,'shape','[-2:0]={{x,NULL,"NULL"}}');
                        UPDATE {source} SET category='toast moved' WHERE id=8""",
                    f'DELETE FROM {source} WHERE id=4; '
                    f"UPDATE {source} SET category='arrived' WHERE id=9",
                    f"""UPDATE {source} SET items='[3:5]={{x,NULL,"NULL"}}' WHERE id=3;
                        UPDATE {source} SET items=NULL WHERE id=2""",
                ],
                final=f'DELETE FROM {source} WHERE id IN (0,6,8)',
                normalized=normalized,
                rejected=[],
            ))
            (output / 'result.json').write_text(json.dumps({
                'mode': mode, 'native_binary': 'exact', 'memory_oracle': 'canonical array text bag',
                'database_array_nulls': 'off', 'cold_restart': 'same slot and time', 'transactions': 4,
            }) + '\n')


if __name__ == '__main__':
    run_modes(select_cases(('direct', 'ordered-star')), qualify)
