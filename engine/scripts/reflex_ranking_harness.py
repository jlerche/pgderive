#!/usr/bin/env python3
"""Qualify the Reflex Engine opportunity ranking report and its float8 cutoff."""
from collections import Counter
import json

from reflex_exposures_harness import Exposures, QUERY
from worker_harness import History, harness_arguments

LABELS = ['opportunity_score', 'score_date', 'event_id', 'event_name', 'company_name',
          'company_id', 'event_strength', 'company_exposure', 'fundamental_inflection',
          'valuation_attractiveness', 'market_underreaction', 'evidence_quality',
          'time_decay', 'model_version', 'feature_ref', 'evidence_refs', 'validation_status']


class Ranking(Exposures):
    def __init__(self, output):
        super().__init__(output)
        self.scores = self.name + '.opportunity_scores'
        self.query = QUERY.with_name('reflex-ranking.sql').read_text().replace(
            'reflex.', self.name + '.').strip().removesuffix(';')
        self.sql(f"""ALTER TABLE {self.companies} ALTER COLUMN name TYPE text COLLATE "C";
            ALTER TABLE {self.exposures} ADD COLUMN validation_status text DEFAULT 'pending';
            CREATE TABLE {self.scores}(
                id text COLLATE "C" PRIMARY KEY, opportunity_score double precision,
                score_date date, event_id text COLLATE "C", company_id text COLLATE "C",
                event_strength double precision DEFAULT 0.1,
                company_exposure double precision DEFAULT 0.2,
                fundamental_inflection double precision DEFAULT 0.3,
                valuation_attractiveness double precision DEFAULT 0.4,
                market_underreaction double precision DEFAULT 0.5,
                evidence_quality double precision DEFAULT 0.6,
                time_decay double precision DEFAULT 0.7,
                model_version text DEFAULT 'fixture-v1', feature_ref text);
            ALTER TABLE {self.scores} REPLICA IDENTITY FULL;
            ALTER PUBLICATION {self.name} ADD TABLE {self.scores};
            INSERT INTO {self.scores}(id,opportunity_score,score_date,event_id,company_id,feature_ref)
            VALUES ('s1','Infinity','2024-01-31','e1','c1','positive'),
                   ('s2','-0','2024-01-31','e1','c2','zero'),
                   ('s3','0','2024-01-31','e2','c2','zero'),
                   ('s4','-5e-324','2024-01-31','e2','c2','subnormal'),
                   ('s5','-Infinity','2024-01-31','e2','c2','negative'),
                   ('other',NULL,'2024-02-01','e2','c2','other date')""")

    def verify(self):
        self.verify_native(LABELS)
        events = dict(self.read_rows('id,name', self.events))
        companies = dict(self.read_rows('id,name', self.companies))
        exposures = self.read_rows(
            'event_id,company_id,id,evidence_refs::text,validation_status', self.exposures)
        measure_fields = ','.join(label + '::text' for label in LABELS[6:13])
        scores = self.read_rows(
            f'id,opportunity_score::text,score_date::text,event_id,company_id,'
            f'{measure_fields},model_version,feature_ref', self.scores)
        ranked = []
        for identity, score, day, event, company, *rest in scores:
            if day != '2024-01-31' or rest[-2] != 'fixture-v1' or event not in events or company not in companies:
                continue
            for exposed_event, exposed_company, exposure, evidence, status in exposures:
                if (event, company) == (exposed_event, exposed_company):
                    key = (score is not None, -float(score) if score is not None else 0,
                           companies[company], identity, exposure)
                    payload = (score, day, event, events[event], companies[company], company,
                               *rest, evidence, status)
                    ranked.append((key, payload))
        actual = self.read_rows(
            'opportunity_score::text,score_date::text,event_id,event_name,company_name,company_id,'
            f'{measure_fields},model_version,feature_ref,evidence_refs::text,validation_status',
            self.name + '.groups')
        assert Counter(map(tuple, actual)) == Counter(payload for _, payload in sorted(ranked)[:3])
        assert self.acknowledgement_ahead().strip() == '0'


def qualify(output, command):
    fixture = Ranking(output)
    s, x, c, e = fixture.scores, fixture.exposures, fixture.companies, fixture.events
    with fixture.managed():
        fixture.run_history(command, History(
            changes=[
                f"DELETE FROM {x} WHERE id='x2'",
                f"""UPDATE {s} SET opportunity_score='5e-324' WHERE id='s4';
                    UPDATE {c} SET name='aardvark' WHERE id='c2';
                    UPDATE {e} SET name='renamed' WHERE id='e2';
                    UPDATE {x} SET validation_status='verified' WHERE id='x4'""",
                f"UPDATE {s} SET opportunity_score='-Infinity' WHERE id='s1'; "
                f"UPDATE {s} SET opportunity_score=NULL WHERE id='s2'",
            ],
            final=f"DELETE FROM {s} WHERE id IN ('s2','s4'); UPDATE {s} SET opportunity_score='-0' WHERE id='s3'",
            normalized=fixture.query.replace('SELECT', 'select'),
            rejected=[],
        ))
        (output / 'result.json').write_text(json.dumps({
            'native_binary_and_metadata': True, 'independent_oracle': True,
            'cold_restart': True, 'transactions': 4,
        }) + '\n')


if __name__ == '__main__':
    qualify(*harness_arguments())
