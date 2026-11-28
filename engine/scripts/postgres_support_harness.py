#!/usr/bin/env python3
"""Execute the declared scalar support matrix against native PostgreSQL and Python."""
import collections
import json
import pathlib
import re
import subprocess
from decimal import Decimal
from numeric_arithmetic_oracle import clean,division,number,rounding
from temporal_oracle import parse_civil,parse_interval,extract,truncate,encoded
from functions_compiler_harness import substring
from native_mv_oracle import binary_difference, expected
from sql_compiler_harness import SqlFixture
from worker_harness import History, harness_arguments, blocked_recovery
from worker_case_shard import select_cases

ROOT = pathlib.Path(__file__).resolve().parent.parent
MATRIX = ROOT / 'docs/postgres-support-matrix.json'


def load_matrix(path=MATRIX):
    matrix = json.loads(path.read_text())
    cases = matrix['scalar_functions'] + matrix['coercion_cases']
    keys = [(case['name'], tuple(case['input_oids'])) for case in matrix['scalar_functions']]
    if not keys or len(keys) != len(set(keys)):
        raise ValueError('Scalar signatures must be nonempty and unique')
    for case in cases:
        if not case['expression'] or len(case['arguments']) != len(case['input_oids']):
            raise ValueError('Every signature requires an expression and one oracle argument per input')
        for argument in case['arguments']:
            if set(argument) not in ({'column'}, {'literal'}):
                raise ValueError('Oracle arguments must identify a column or literal')
    ids = [case['id'] for case in matrix['rejections']]
    if not ids or len(ids) != len(set(ids)):
        raise ValueError('Rejection identifiers must be nonempty and unique')
    for case in matrix['rejections']:
        if not case['expression'] or not case['error_contains']:
            raise ValueError('Each rejected query requires SQL and a diagnostic')
    rejected_oids = [case['oid'] for case in matrix['source_rejections']]
    if len(rejected_oids) != len(set(rejected_oids)) or set(rejected_oids) != set(matrix['unsupported_source_type_oids']):
        raise ValueError('Source rejection cases must exactly cover declared rejected OIDs')
    admitted = matrix['source_type_oids']
    if len(admitted) != len(set(admitted)) or set(admitted).intersection(rejected_oids):
        raise ValueError('Admitted source OIDs must be unique and disjoint from rejections')
    for feature in matrix['features']:
        for field in ['implementation', 'qualification']:
            for name in feature[field]:
                if not (ROOT / name).is_file():
                    raise ValueError('Missing support-matrix reference: ' + name)
    return matrix


def division_truncated(left, right):
    if not left.is_finite() or not right.is_finite():
        return division(left, right)
    if right == 0:
        raise ZeroDivisionError('division by zero')
    left_num, left_den = left.as_integer_ratio()
    right_num, right_den = right.as_integer_ratio()
    numerator, denominator = left_num * right_den, left_den * right_num
    quotient = abs(numerator) // abs(denominator)
    return Decimal(-quotient if (numerator < 0) != (denominator < 0) else quotient)


ASCII_LOWER = 'abcdefghijklmnopqrstuvwxyz'
ASCII_UPPER = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ'
LOWER_C = str.maketrans(ASCII_UPPER, ASCII_LOWER)
UPPER_C = str.maketrans(ASCII_LOWER, ASCII_UPPER)


def initcap_c(text):
    return re.sub(r'[A-Za-z0-9]+', lambda word: word[0].capitalize(), text)


def included(row):
    category = row['category'] or ''
    return (not category.translate(LOWER_C).startswith('skip')
            and category.translate(UPPER_C) != 'EXCLUDE'
            and initcap_c(category) != 'Hide_Me')


def evaluate(case, row):
    args = [row[argument['column']] if 'column' in argument else argument['literal']
            for argument in case['arguments']]
    if any(value is None for value in args):
        return None
    name = case['name']
    text, *rest = args
    if name == 'cardinality':
        return len(text)
    if name == 'encode':
        return bytes.fromhex(text.removeprefix('\\x')).hex()
    if name == 'decode':
        return '\\x' + bytes.fromhex(text).hex()
    if name in ['length', 'char_length', 'character_length']:
        return len(text)
    if name in ['octet_length', 'bit_length']:
        return len(text.encode('utf8')) * (8 if name == 'bit_length' else 1)
    if name == 'ascii':
        return ord(text[0]) if text else 0
    if name == 'chr':
        return chr(text)
    if name in ['lower', 'upper']:
        return text.translate(LOWER_C if name == 'lower' else UPPER_C)
    if name == 'initcap':
        return initcap_c(text)
    if name == 'reverse':
        return text[::-1]
    if name == 'left':
        return text[:rest[0]]
    if name == 'right':
        return text[-rest[0]:] if rest[0] else ''
    if name in ['ltrim', 'rtrim', 'btrim']:
        method = {'ltrim': str.lstrip, 'rtrim': str.rstrip, 'btrim': str.strip}[name]
        return method(text, rest[0] if rest else ' ')
    if name == 'replace':
        return text.replace(*rest) if rest[0] else text
    if name == 'translate':
        mapping = {}
        for index, character in enumerate(rest[0]):
            if character not in mapping:
                mapping[character] = rest[1][index] if index < len(rest[1]) else ''
        return ''.join(mapping.get(character, character) for character in text)
    if name == 'strpos':
        return text.find(rest[0]) + 1
    if name == 'starts_with':
        return text.startswith(rest[0])
    if name in ['lpad', 'rpad']:
        length = max(rest[0], 0)
        prefix = text[:length]
        fill = rest[1] if len(rest) > 1 else ' '
        missing = length - len(prefix)
        padding = (fill * (missing // len(fill)) + fill[:missing % len(fill)]) if fill else ''
        return padding + prefix if name == 'lpad' else prefix + padding
    if name == 'repeat':
        return text * max(rest[0], 0)
    if name == 'split_part':
        pieces = text.split(rest[0]) if rest[0] else [text]
        position = rest[1] - 1 if rest[1] > 0 else rest[1]
        return pieces[position] if -len(pieces) <= position < len(pieces) else ''
    if name in ['substr', 'substring']:
        return substring(text, *rest)
    if name == 'to_hex':
        width = 64 if case['input_oids'][0] == 20 else 32
        return format(text & ((1 << width) - 1), 'x')
    if name == 'abs':
        return clean(number(text).copy_abs()) if case['input_oids'][0] == 1700 else abs(text)
    if name == 'sign':
        value = number(text)
        return 'NaN' if value.is_nan() else Decimal(int(value > 0) - int(value < 0))
    if name == 'div':
        return clean(division_truncated(number(text), number(rest[0])))
    if name in ['round', 'trunc', 'ceil', 'ceiling', 'floor']:
        return clean(rounding(number(text), rest[0] if rest else 0, name))
    if name in ('extract','date_trunc'):
        kind = {1082:'date',1114:'stamp',1184:'instant',1186:'interval'}[case['input_oids'][1]]
        value = parse_interval(rest[0]) if kind == 'interval' else parse_civil(rest[0])
        return clean(extract(value,kind,text)) if name == 'extract' else encoded(truncate(value,kind,text),'instant' if kind == 'date' else kind)
    raise ValueError('No independent oracle for ' + name)


class SupportFixture(SqlFixture):
    def __init__(self, output, cases):
        super().__init__(output, False)
        self.pg[1:1] = ['-q','-c',"SET DateStyle='ISO,MDY'; SET TimeZone='UTC'; SET IntervalStyle='iso_8601'; SET bytea_output='hex'"]
        self.cases = cases
        self.labels = ['v' + str(index) for index in range(len(self.cases))]
        self.sql(f'''ALTER TABLE {self.name}.auction
            ADD COLUMN small_value smallint, ADD COLUMN large_value bigint,
            ADD COLUMN codepoint integer, ADD COLUMN vartext varchar(64),
            ADD COLUMN event_time timestamptz, ADD COLUMN local_time timestamp, ADD COLUMN amount numeric,
            ADD COLUMN on_date date, ADD COLUMN span interval, ADD COLUMN payload bytea, ADD COLUMN hex_input text, ADD COLUMN document jsonb, ADD COLUMN items text[], ADD COLUMN float_projection double precision;
            UPDATE {self.name}.auction SET
            category=CASE WHEN id IN(1,2) THEN '2ABC_fOO-bar BOB''S É🙂á Zıß' WHEN id=3 THEN ''
                          WHEN id=4 THEN NULL ELSE 'sKip me' END,
            group_id=CASE WHEN id IN(1,2) THEN 8 WHEN id=3 THEN -2 ELSE NULL END,
            small_value=CASE WHEN id=4 THEN NULL ELSE -7 END,
            large_value=CASE WHEN id=4 THEN NULL ELSE -2147483649 END,
            codepoint=CASE WHEN id=4 THEN NULL WHEN id=3 THEN 65 ELSE 128578 END,
            vartext=CASE WHEN id=4 THEN NULL ELSE '界🙂' END,
            event_time='2024-03-10 01:30:00-05',local_time='2024-03-10 01:30:00',amount=3.14,
            on_date=CASE WHEN id=4 THEN NULL ELSE '2024-02-29'::date END,
            items=CASE WHEN id IN (1,2) THEN ARRAY['x',NULL,'NULL'] WHEN id=3 THEN '{{}}'::text[] END,
            payload=CASE WHEN id IN (1,2) THEN pg_catalog.decode('00ff80','hex') WHEN id=3 THEN ''::bytea END,
            hex_input=CASE WHEN id IN (1,2) THEN ' aF 01 ' WHEN id=3 THEN '' END,
            float_projection=CASE WHEN id IN (1,2) THEN '-0.05'::float8 WHEN id=3 THEN '-0'::float8 END,
            span=CASE WHEN id=4 THEN NULL ELSE 'P1Y1M1DT2H3M4.123456S'::interval END''')
        self.query = ('SELECT ' + ','.join(case['expression'] + ' AS ' + label
                      for case, label in zip(self.cases, self.labels))
                      + f""" FROM {self.name}.auction a
                          WHERE NOT starts_with(lower(COALESCE(a.category,'') COLLATE pg_catalog."C"),'skip')
                            AND (upper(a.category COLLATE pg_catalog."POSIX") <> 'EXCLUDE'
                                 OR a.category IS NULL)
                            AND (initcap(a.category COLLATE pg_catalog."C") <> 'Hide_Me'
                                 OR a.category IS NULL)""")

    def verify(self):
        self.verify_sql(expected(self, self.labels))
        assert binary_difference(self) == '0', 'Native send representations differ'
        def columns(table):
            return self.sql(f"SELECT json_agg(json_build_array(attname,atttypid,atttypmod,attcollation) ORDER BY attnum) FROM pg_attribute WHERE attrelid='{self.name}.{table}'::regclass AND attnum>0 AND NOT attisdropped").strip()
        assert columns('groups') == columns('pgderive_native_oracle'), 'Sink column metadata differs'
        rows = json.loads(self.sql(f'SELECT json_agg(a) FROM {self.name}.auction a'), parse_float=Decimal) or []
        memory = collections.Counter(tuple(evaluate(case, row) for case in self.cases)
                    for row in rows if included(row))
        self.verify_memory(dict(memory), parse_float=Decimal)


def verify_types(fixture):
    checks = []
    for case in fixture.cases:
        checks.append((case['expression'], case['result_oid'], case))
        for argument, oid in zip(case['arguments'], case['input_oids'], strict=True):
            if 'column' in argument:
                checks.append((f"a.{argument['column']}", oid, (case, argument)))
    projections = ','.join(f'pg_typeof({expression})::oid' for expression, _, _ in checks)
    observed = json.loads(fixture.sql(
        f'SELECT to_json(ARRAY[{projections}]) FROM {fixture.name}.auction a LIMIT 1'
    ))
    for actual, (_, wanted, witness) in zip(observed, checks, strict=True):
        assert int(actual) == wanted, (witness, actual)


def verify_no_activation(fixture):
    actual = fixture.sql(f"""SELECT
        to_regclass('{fixture.name}.pgderive_worker_registration') IS NULL,
        to_regclass('{fixture.name}.groups') IS NULL,
        NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='{fixture.name}')
    """).strip()
    assert actual == 't|t|t', ('registration, result and slot must all be absent', actual)


def verify_sql_rejections(fixture, output, command, matrix):
    admitted = json.loads(fixture.sql(f"SELECT json_agg(DISTINCT a.atttypid::integer) FROM pg_publication_rel pr JOIN pg_publication p ON p.oid=pr.prpubid JOIN pg_attribute a ON a.attrelid=pr.prrelid AND a.attnum>0 AND NOT a.attisdropped WHERE p.pubname='{fixture.name}'"))
    assert set(admitted) == set(matrix['source_type_oids']), admitted
    for case in matrix['rejections']:
        query = f"SELECT {case['expression']} FROM {fixture.name}.auction a"
        fixture.sql('EXPLAIN ' + query)  # Valid PostgreSQL SQL, unsupported by this engine.
        fixture.rejected(command, case['id'], query)
        diagnostic = (output / case['id'] / 'stderr.log').read_text()
        assert case['error_contains'] in diagnostic, (case['id'], diagnostic)
        verify_no_activation(fixture)


def verify_source_rejections(fixture, output, command, matrix):
    for case in matrix['source_rejections']:
        assert int(fixture.sql(f"SELECT pg_typeof(NULL::{case['sql_type']})::oid")) == case['oid']
        fixture.sql(f"ALTER TABLE {fixture.name}.auction ADD COLUMN unsupported {case['sql_type']}")
        fixture.rejected(command, 'source-' + str(case['oid']), fixture.query)
        diagnostic = (output / ('source-' + str(case['oid'])) / 'stderr.log').read_text()
        assert case['error_contains'] in diagnostic, diagnostic
        verify_no_activation(fixture)
        fixture.sql(f'ALTER TABLE {fixture.name}.auction DROP COLUMN unsupported')


def verify_history(fixture, command):
    changes = [
        f"UPDATE {fixture.name}.auction SET category='Exclude',group_id=-1,codepoint=233 WHERE id=2",
        f"DELETE FROM {fixture.name}.auction WHERE id=1; UPDATE {fixture.name}.auction SET category='é🙂',group_id=0 WHERE id=3",
        f"INSERT INTO {fixture.name}.auction(id,category,group_id) VALUES(100,NULL,NULL),(101,'é🙂',0),(102,'hIDE_mE',0)",
        f"UPDATE {fixture.name}.auction SET category='MiXéß' WHERE id=2; UPDATE {fixture.name}.auction SET category='é🙂',group_id=2 WHERE id=5",
        f"DELETE FROM {fixture.name}.auction WHERE id=100; UPDATE {fixture.name}.auction SET category='',group_id=7 WHERE id IN (101,102)",
    ]
    def initial():
        assert fixture.sql(f'SELECT max(weight) FROM {fixture.bag_relation()}').strip() == '2'
    fixture.run_history(command, History(changes=changes,
        final=f"UPDATE {fixture.name}.auction SET category='é🙂',group_id=9 WHERE id=101",
        normalized=fixture.query, rejected=[]), initial=initial)
    return len(changes) + 1


def verify_recovery(fixture, output, command, scenario):
    label, small_value, native_error, worker_error = scenario
    worker = fixture.start(command, label + '-recovery')
    worker.event('ready')
    # Keep other scalar arguments in range to isolate the intended error.
    fixture.sql(f"INSERT INTO {fixture.name}.auction(id,category,group_id,small_value) VALUES(999,'x',1,{small_value})")
    native = subprocess.run(fixture.pg + [fixture.query], env=fixture.environment,
                            capture_output=True, text=True)
    (output / ('native-' + label + '-error.txt')).write_text(native.stderr)
    assert native.returncode != 0 and native_error in native.stderr
    assert worker_error in blocked_recovery(fixture, worker,
                                            f'DELETE FROM {fixture.name}.auction WHERE id=999')
    fixture.verify()
    assert fixture.acknowledgement_ahead().strip() == '0'


def qualify(output, command):
    matrix = load_matrix()
    report = {'strict_signatures': 0, 'coercion_cases': 0, 'rejected_cases': 0,
              'unsupported_source_types': 0, 'transactions': 0, 'histories': 0}
    selected = select_cases(('signatures', 'coercions', 'sql-rejections', 'source-rejections'))
    for part in selected:
        directory = output / part
        directory.mkdir()
        cases = matrix['coercion_cases' if part == 'coercions' else 'scalar_functions']
        fixture = SupportFixture(directory, cases)
        with fixture.managed():
            if part == 'sql-rejections':
                verify_sql_rejections(fixture, directory, command, matrix)
                report['rejected_cases'] = len(matrix['rejections'])
            elif part == 'source-rejections':
                verify_source_rejections(fixture, directory, command, matrix)
                report['unsupported_source_types'] = len(matrix['source_rejections'])
            else:
                verify_types(fixture)
                report['transactions'] += verify_history(fixture, command)
                report['histories'] += 1
                if part == 'signatures':
                    report['strict_signatures'] = len(cases)
                    verify_recovery(fixture, directory, command, ('overflow', -32768, 'out of range', 'overflow'))
                else:
                    report['coercion_cases'] = len(cases)
                    verify_recovery(fixture, directory, command, ('division-by-zero', 0, 'division by zero', 'division by zero'))
            if part.endswith('-rejections'):
                accepted = fixture.start(command, 'accepted-after-rejections')
                accepted.event('ready')
                fixture.verify()
                accepted.finish(graceful=True)
    report.update(native_oracle='refreshed original SQL, weighted bag, send bytes and column metadata',
                  independent_oracle='Python Unicode, integer widths, Decimal rounding and exact quotients',
                  restart='same slot and durable state', duplicates_nulls_retractions='exact')
    report_directory = output / selected[0] if len(selected) == 1 else output
    (report_directory / 'result.json').write_text(json.dumps(report) + '\n')


if __name__ == '__main__':
    qualify(*harness_arguments())
