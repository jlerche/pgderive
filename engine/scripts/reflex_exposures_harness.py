#!/usr/bin/env python3
"""Qualify the Reflex Engine scoring input report through CDC and cold reopen."""
from collections import Counter
import json
from pathlib import Path

from native_mv_oracle import binary_difference, expected
from sql_compiler_harness import SqlFixture
from worker_harness import History, harness_arguments

QUERY = Path(__file__).resolve().parents[1] / 'queries/application/reflex-exposures.sql'
LABELS = ['event_id', 'event_name', 'confidence', 'company_id', 'company_name',
          'recall_score', 'precision_score', 'exposure_score', 'evidence_refs']


class Exposures(SqlFixture):
    def __init__(self, output):
        super().__init__(output, False, index='reflex_exposures')
        self.events = f'{self.name}.events'
        self.companies = f'{self.name}.companies'
        self.exposures = f'{self.name}.event_company_exposures'
        self.query = QUERY.read_text().replace('reflex.', self.name + '.').strip().removesuffix(';')
        self.sql(f"""CREATE TABLE {self.events} (
                id text COLLATE "C" PRIMARY KEY, name text, confidence double precision, start_date date);
            CREATE TABLE {self.companies} (id text COLLATE "C" PRIMARY KEY, name text);
            CREATE TABLE {self.exposures} (
                id text COLLATE "C" PRIMARY KEY, event_id text COLLATE "C", company_id text COLLATE "C",
                recall_score double precision, precision_score double precision,
                exposure_score double precision, evidence_refs jsonb);
            ALTER TABLE {self.events} REPLICA IDENTITY FULL;
            ALTER TABLE {self.companies} REPLICA IDENTITY FULL;
            ALTER TABLE {self.exposures} REPLICA IDENTITY FULL;
            ALTER PUBLICATION {self.name} SET TABLE {self.events}, {self.companies}, {self.exposures};
            INSERT INTO {self.events} VALUES
                ('e1','early',0.10000000000000002,'2024-01-02'),
                ('e2','after cutoff',1,'2024-02-01');
            INSERT INTO {self.companies} VALUES ('c1','alpha'),('c2','beta');
            INSERT INTO {self.exposures} VALUES
                ('x1','e1','c1','-0','Infinity',5e-324,'["proof"]'),
                ('x2','e1','c1','-0','Infinity',5e-324,'["proof"]'),
                ('x3','e1','c2','0','-Infinity',NULL,'[]'),
                ('x4','e2','c2',0.4,0.6,0.8,'[]')""")

    def read_rows(self, fields, table):
        return json.loads(self.sql(f"SELECT COALESCE(json_agg(json_build_array({fields})), '[]') FROM {table}"))

    def verify_native(self, labels):
        self.verify_sql(expected(self, labels))
        assert binary_difference(self) == '0', 'Reflex report send bytes differ'
        attributes = """SELECT json_agg(json_build_array(attname,atttypid,atttypmod,attcollation)
            ORDER BY attnum) FROM pg_attribute WHERE attrelid='%s'::regclass
            AND attnum>0 AND NOT attisdropped"""
        assert self.sql(attributes % (self.name + '.groups')) == self.sql(
            attributes % (self.name + '.pgderive_native_oracle'))

    def verify(self):
        self.verify_native(LABELS)
        events = {key: (name, confidence) for key, name, confidence, day in
                  self.read_rows('id,name,confidence::text,start_date::text', self.events)
                  if day is not None and day <= '2024-01-31'}
        companies = dict(self.read_rows('id,name', self.companies))
        exposures = self.read_rows(
            'event_id,company_id,recall_score::text,precision_score::text,exposure_score::text,evidence_refs::text',
            self.exposures)
        actual = self.read_rows(
            'event_id,event_name,confidence::text,company_id,company_name,'
            'recall_score::text,precision_score::text,exposure_score::text,evidence_refs::text',
            self.name + '.groups')
        oracle = Counter((event, *events[event], company, companies[company], *values)
                         for event, company, *values in exposures if event in events and company in companies)
        assert Counter(map(tuple, actual)) == oracle
        assert self.acknowledgement_ahead().strip() == '0'


def qualify(output, command):
    fixture = Exposures(output)
    e, c, x = fixture.events, fixture.companies, fixture.exposures
    with fixture.managed():
        fixture.run_history(command, History(
            changes=[
                f"DELETE FROM {x} WHERE id='x1'",
                f"""UPDATE {e} SET start_date='2024-01-30' WHERE id='e2';
                    UPDATE {c} SET name='renamed' WHERE id='c2';
                    UPDATE {x} SET recall_score='0', exposure_score=1.7976931348623157e308 WHERE id='x2'""",
                f"UPDATE {x} SET company_id='c2', precision_score=NULL WHERE id='x2'; "
                f"DELETE FROM {c} WHERE id='c1'",
            ],
            final=f"DELETE FROM {x} WHERE id='x2'; UPDATE {e} SET confidence=NULL WHERE id='e2'",
            normalized=fixture.query.replace('SELECT', 'select'),
            rejected=[],
        ))
        (output / 'result.json').write_text(json.dumps({
            'native_binary_and_metadata': True, 'independent_oracle': True,
            'cold_restart': True, 'transactions': 4,
        }) + '\n')


if __name__ == '__main__':
    qualify(*harness_arguments())
