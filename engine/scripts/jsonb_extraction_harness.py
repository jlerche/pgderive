#!/usr/bin/env python3
"""JSONB extraction against native PostgreSQL and an independent occurrence oracle."""
from collections import Counter
from decimal import Decimal
import json

from native_mv_oracle import binary_difference, expected
from sql_compiler_harness import SqlFixture
from worker_case_shard import select_cases
from worker_harness import History, run_modes


MISSING = object()
DOCUMENTS = (
    ('{"status":"active","region":"east","n":1.0}', 'n', 0, 5),
    ('{"status":"active","region":"east","n":1.00}', 'n', -1, -2),
    ('{"status":"active","region":null,"n":null}', 'n', 0, None),
    ('{"status":"closed","region":"east","n":"null"}', 'n', 0, 9),
    ('{"status":"active","n":{"long":[1.2300,null],"鍵":"line\\n\\\\"}}', 'n', None, 4),
    ('{"status":"active","region":"west","n":[null,9007199254740993]}', 'n', 0, None),
    ('9007199254740993', 'n', 0, 1),
    ('null', 'n', -1, None),
    (None, 'n', 0, None),
    ('[1.00,"字",null]', 'n', -1, 1),
    ('[1.00,"字",null]', 'n', -2, 2),
    ('true', 'n', 1, 1),
    ('{"鍵\\"x":"quote\\"slash\\\\tab\\t"}', '鍵"x', 0, 1),
    ('{"status":"active","region":"east","n":1.0}', 'n', 0, 5),
    ('[]', None, -2147483648, 1),
    ('"scalar\\n"', 'n', -1, 1),
    ('[{"b":1.000,"a":2},[true,false]]', None, 0, 1),
)


def literal(value):
    return 'NULL' if value is None else "'" + str(value).replace("'", "''") + "'"


def canonical(value):
    """Render Python-decoded fixture values in PostgreSQL's JSONB output format."""
    if isinstance(value, dict):
        keys = sorted(value, key=lambda key: (len(key.encode()), key.encode()))
        return '{' + ', '.join(f'{canonical(key)}: {canonical(value[key])}' for key in keys) + '}'
    if isinstance(value, list):
        return '[' + ', '.join(map(canonical, value)) + ']'
    if isinstance(value, Decimal):
        return format(value, 'f')
    return json.dumps(value, ensure_ascii=False)


def text(value):
    if value is MISSING or value is None:
        return None
    return value if isinstance(value, str) else canonical(value)


def member(value, key):
    return value.get(key, MISSING) if isinstance(value, dict) and key is not None else MISSING


def indexed(value, index):
    if index is None or value is MISSING or isinstance(value, dict):
        return MISSING
    if isinstance(value, list):
        return value[index] if -len(value) <= index < len(value) else MISSING
    return value if index in (0, -1) else MISSING


def direct(rows):
    projected = Counter()
    for document, key, index, _amount in rows:
        fields = member(document, key), indexed(document, index)
        projected[tuple(result for field in fields for result in (
            None if field is MISSING else canonical(field), text(field),
        ))] += 1
    return projected


def grouped(rows):
    totals = {}
    for document, _key, _index, amount in rows:
        if text(member(document, 'status')) != 'active':
            continue
        region = text(member(document, 'region'))
        count, total = totals.get(region, (0, None))
        totals[region] = (count + 1, total if amount is None else (total or 0) + amount)
    return Counter((region, count, total) for region, (count, total) in totals.items())


class JsonbExtractionFixture(SqlFixture):
    def __init__(self, output, mode):
        super().__init__(output, False)
        self.source = self.name + '.auction'
        self.mode = mode
        if mode == 'grouped':
            self.labels = ['region', 'n', 'total']
            self.query = (
                f'SELECT (a.payload->>\'region\') COLLATE pg_catalog."C" AS region,'
                f'COUNT(*) AS n,SUM(a.amount) AS total FROM {self.source} a '
                f'WHERE ((a.payload->>\'status\') COLLATE pg_catalog."C")=\'active\' GROUP BY region'
            )
        else:
            self.labels = ['member', 'member_text', 'indexed', 'indexed_text']
            self.query = (
                f'SELECT a.payload->a.category AS member,a.payload->>a.category AS member_text,'
                f'a.payload->a.group_id AS indexed,a.payload->>a.group_id AS indexed_text '
                f'FROM {self.source} a WHERE a.enabled IS NOT FALSE'
            )
        rows = ','.join(f"({index},true,{','.join(map(literal, values))})"
                        for index, values in enumerate(DOCUMENTS, 1))
        self.sql(f"""ALTER TABLE {self.source} ADD COLUMN payload jsonb,ADD COLUMN amount integer;
            DELETE FROM {self.source};
            INSERT INTO {self.source}(id,enabled,payload,category,group_id,amount) VALUES {rows}""")

    def verify(self):
        self.verify_sql(expected(self, self.labels))
        assert binary_difference(self) == '0', self.query
        fields = 'region,n,total' if self.mode == 'grouped' else 'member::text,member_text,indexed::text,indexed_text'
        observed = json.loads(self.sql(f"""SELECT COALESCE(json_agg(json_build_array({fields})),'[]')
            FROM {self.name}.groups"""))
        raw = json.loads(self.sql(f"""SELECT json_agg(json_build_array(payload::text,category,group_id,amount))
            FROM {self.source} WHERE enabled IS NOT FALSE"""))
        rows = [(MISSING if doc is None else json.loads(doc, parse_float=Decimal), key, index, amount)
                for doc, key, index, amount in raw]
        oracle = grouped(rows) if self.mode == 'grouped' else direct(rows)
        assert Counter(map(tuple, observed)) == oracle, (self.query, observed, oracle)
        assert self.acknowledgement_ahead().strip() == '0'


def qualify(output, command, mode):
    fixture = JsonbExtractionFixture(output, mode)
    source = fixture.source
    normalized = fixture.query.replace('a.', '"J".').replace(' a WHERE', ' AS "J" WHERE')
    with fixture.managed():
        fixture.run_history(command, History(
            changes=[
                f"""UPDATE {source} SET payload='{{"status":"active","region":"west","n":1.0}}'
                    WHERE id=1; UPDATE {source} SET group_id=-3 WHERE id=10""",
                f"""DELETE FROM {source} WHERE id IN (2,5);
                    UPDATE {source} SET payload='{{"status":"closed","region":"east","n":null}}' WHERE id=14;
                    INSERT INTO {source}(id,enabled,payload,category,group_id,amount)
                    VALUES (31,true,'{{"status":"active","region":"","n":"literal"}}','n',0,7)""",
                f"""UPDATE {source} SET payload='{{"status":"active","region":"east","n":null}}',amount=10
                    WHERE id=4; UPDATE {source} SET payload=NULL,group_id=0 WHERE id=8""",
            ],
            final=f'DELETE FROM {source} WHERE id IN (3,6,10,11,31)',
            normalized=normalized,
            rejected=[],
        ))
        (output / 'result.json').write_text(json.dumps({
            'mode': mode, 'native_binary': 'exact', 'memory_oracle': 'independent Python traversal',
            'cold_restart': 'same slot and time', 'transactions': 4,
        }) + '\n')


if __name__ == '__main__':
    run_modes(select_cases(('grouped', 'direct')), qualify)
