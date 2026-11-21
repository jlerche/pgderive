#!/usr/bin/env python3
"""Native text[] cardinality and element selection through cold restart."""
from collections import Counter
import json

from native_mv_oracle import binary_difference, expected
from sql_compiler_harness import SqlFixture
from worker_harness import History, run_modes


def element_count(items):
    return sum(element_count(item) if isinstance(item, list) else 1 for item in items)


def evaluate(items, lower, index):
    if items is None:
        return None, None
    count = element_count(items)
    if not items or isinstance(items[0], list) or index is None:
        return count, None
    offset = index - lower
    return count, items[offset] if 0 <= offset < len(items) else None


class TextArrayOperationsFixture(SqlFixture):
    def __init__(self, output):
        super().__init__(output, False)
        self.source = self.name + '.auction'
        self.labels = ['n', 'element', 'guarded']
        self.query = (f'SELECT cardinality(a.items) AS n,a.items[a.idx] AS element, '
                      f'a.items[1/a.divisor] AS guarded '
                      f'FROM {self.source} a WHERE a.enabled IS NOT FALSE '
                      "AND 1/a.qual_divisor > 0 AND a.items[1] IS DISTINCT FROM 'drop'")
        multidim = ','.join(f"({20 + rank},true,'{'{' * rank}x,NULL{'}' * rank}',1)"
                            for rank in range(2, 7))
        self.sql(f"""ALTER TABLE {self.source} ADD COLUMN items text[] COLLATE pg_catalog."C",
                ADD COLUMN idx int, ADD COLUMN divisor int DEFAULT 1, ADD COLUMN qual_divisor int DEFAULT 1;
            DELETE FROM {self.source};
            INSERT INTO {self.source}(id,enabled,items,idx) VALUES
                (1,true,NULL,1), (2,true,'{{}}',1),
                (3,true,'[-2:0]={{x,NULL,"NULL"}}',-2),
                (4,true,'[-2:0]={{x,NULL,"NULL"}}',-2),
                (5,true,'[-2:0]={{x,NULL,"NULL"}}',-1),
                (6,true,'[-2:0]={{x,NULL,"NULL"}}',0),
                (7,true,'[-2:0]={{x,NULL,"NULL"}}',1),
                (8,true,'[-2:0]={{x,NULL,"NULL"}}',-2147483648),
                (9,true,'[-2:0]={{x,NULL,"NULL"}}',2147483647),
                (10,true,'{{x}}',NULL),
                (11,true,ARRAY[' a,b ','{{x}}','""',chr(92),'字','',NULL,'null'],3),
                (12,true,ARRAY[' a,b ','{{x}}','""',chr(92),'字','',NULL,'null'],4),
                (13,true,ARRAY[' a,b ','{{x}}','""',chr(92),'字','',NULL,'null'],6),
                (14,true,'[0:0][-3:-1]={{{{x,NULL,"NULL"}}}}',0),
                (15,false,'{{hidden}}',1),
                {multidim};
            UPDATE {self.source} SET divisor=0 WHERE id=1;
            INSERT INTO {self.source}(id,enabled,items,idx,qual_divisor)
                VALUES (16,true,'{{drop}}',1,0)""")

    def verify(self):
        self.verify_sql(expected(self, self.labels))
        assert binary_difference(self) == '0'
        metadata = self.sql(f"""SELECT json_agg(json_build_array(attname,atttypid::int,
                attcollation='pg_catalog."C"'::regcollation) ORDER BY attnum)
            FROM pg_attribute WHERE attrelid='{self.name}.groups'::regclass AND attnum>0 AND NOT attisdropped""")
        assert json.loads(metadata) == [['n', 23, False], ['element', 25, True], ['guarded', 25, True]], metadata
        rows = json.loads(self.sql(f"""SELECT json_agg(json_build_array(items,array_lower(items,1),idx,divisor))
            FROM {self.source} WHERE enabled IS NOT FALSE"""))
        def project(items, lower, index, divisor):
            count, element = evaluate(items, lower, index)
            guarded = None if items is None else evaluate(items, lower, int(1 / divisor))[1]
            return count, element, guarded

        self.verify_memory(Counter(project(*row) for row in rows
                                  if evaluate(row[0], row[1], 1)[1] != 'drop'))


def qualify(output, command, mode):
    fixture = TextArrayOperationsFixture(output)
    source = fixture.source
    with fixture.managed():
        normalized = fixture.query.replace('a.', '"T".').replace(' a WHERE', ' AS "T" WHERE')
        fixture.run_history(command, History(
            changes=[
                f"UPDATE {source} SET idx=0 WHERE id=3; DELETE FROM {source} WHERE id=4",
                f"""INSERT INTO {source}(id,enabled,items,idx) VALUES
                        (31,NULL,'[0:0]={{"雪"}}',0),(32,true,ARRAY[chr(92),''],1);
                    UPDATE {source} SET enabled=true WHERE id=15""",
                f"""UPDATE {source} SET items='[-4:-3]={{NULL,x}}',idx=-4 WHERE id=10;
                    UPDATE {source} SET idx=NULL WHERE id=31""",
            ],
            final=f'DELETE FROM {source} WHERE id IN (6,12,22,32)',
            normalized=normalized,
            rejected=[],
        ))
        (output / 'result.json').write_text(json.dumps({
            'mode': mode, 'native_binary': 'exact',
            'memory_oracle': 'nested input values and lower bounds',
            'cold_restart': 'same slot and time', 'transactions': 4,
        }) + '\n')


if __name__ == '__main__':
    run_modes(('cardinality-subscript',), qualify)
