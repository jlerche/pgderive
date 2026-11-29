#!/usr/bin/env python3
"""Qualify the Reflex Engine opportunity ranking report and its float8 cutoff."""
from collections import Counter
import json

from reflex_exposures_harness import Exposures, QUERY
from worker_case_shard import select_cases
from worker_harness import History, run_modes

LABELS = ['opportunity_score', 'score_date', 'event_id', 'event_name', 'company_name',
          'company_id', 'event_strength', 'company_exposure', 'fundamental_inflection',
          'valuation_attractiveness', 'market_underreaction', 'evidence_quality',
          'time_decay', 'model_version', 'feature_ref', 'evidence_refs', 'validation_status']


class Ranking(Exposures):
    def __init__(self, output, mode='ranking'):
        super().__init__(output)
        self.scores = self.name + '.opportunity_scores'
        self.minimum = '0.05' if mode == 'threshold' else None
        self.clamp = mode == 'clamp'
        self.magnitude = mode == 'magnitude'
        self.scaling = mode == 'scaling'
        self.adjusted = mode == 'adjusted'
        self.optional_exposure = mode == 'optional-exposure'
        self.winners = mode in ('winners', 'optional-exposure')
        query = {
            'winners': 'reflex-ranked-company-winners.sql',
            'optional-exposure': 'reflex-company-winners-with-optional-exposure.sql',
        }.get(mode, 'reflex-ranking.sql')
        self.query = QUERY.with_name(query).read_text().replace(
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
        if self.scaling:
            labels = ', '.join(f'r.{label}' for label in LABELS)
            self.query = (f"SELECT {labels}, r.opportunity_score * FLOAT8 '0.08' AS scaled_score "
                          f"FROM ({self.query}) r")
            self.sql(f"""UPDATE {self.scores} SET opportunity_score='-1e-322' WHERE id='s4';
                UPDATE {self.scores} SET opportunity_score='0.5' WHERE id='s3';
                INSERT INTO {self.scores}(id,opportunity_score,score_date,event_id,company_id,feature_ref)
                VALUES ('s6','-5e-324','2024-01-31','e2','c2','below cutoff')""")
        if self.adjusted:
            labels = ', '.join(f'r.{label}' for label in LABELS)
            self.query = (f"SELECT {labels}, r.opportunity_score + r.evidence_quality * FLOAT8 '0.08' "
                          f"AS adjusted_score FROM ({self.query}) r")
            self.sql(f"""UPDATE {self.scores} SET evidence_quality='-0' WHERE id='s2';
                UPDATE {self.scores} SET evidence_quality=NULL WHERE id='s3'""")
        if self.magnitude:
            self.query = self.query.replace(
                'ece.validation_status', 'ece.validation_status, abs(os.opportunity_score) AS magnitude')
            self.query = self.query.replace(
                'ORDER BY', "AND abs(os.opportunity_score) >= FLOAT8 '5e-324'\nORDER BY")
        if self.clamp:
            self.query = self.query.replace(
                'ece.validation_status',
                "ece.validation_status, GREATEST(FLOAT8 '0', LEAST(FLOAT8 '1', os.opportunity_score))"
                " AS bounded_score")
        if self.minimum is not None:
            self.query = self.query.replace(
                'ORDER BY', f"AND os.opportunity_score >= FLOAT8 '{self.minimum}'\nORDER BY")
            self.sql(f"""UPDATE {self.scores}
                SET opportunity_score=CASE id
                    WHEN 's2' THEN '0.049999999999999996'::float8
                    WHEN 's3' THEN '0.05'::float8
                    WHEN 's4' THEN '0.05000000000000001'::float8
                    ELSE opportunity_score END""")

    def verify(self):
        extra = ('adjusted_score' if self.adjusted else 'scaled_score' if self.scaling
                 else 'magnitude' if self.magnitude
                 else 'bounded_score' if self.clamp else None)
        self.verify_native([*LABELS, extra] if extra else LABELS)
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
            if self.minimum is not None and (score is None or float(score) < float(self.minimum)):
                continue
            if self.magnitude and (score is None or abs(float(score)) < 5e-324):
                continue
            matches = [(exposure, evidence, status)
                       for exposed_event, exposed_company, exposure, evidence, status in exposures
                       if (event, company) == (exposed_event, exposed_company)]
            if self.optional_exposure and not matches:
                matches.append(('', None, None))
            for exposure, evidence, status in matches:
                value = float(score) if score is not None else 0.0
                null_order = score is None if self.winners else score is not None
                key = (null_order, -value, companies[company], identity, exposure)
                payload = (score, day, event, events[event], companies[company], company,
                           *rest, evidence, status)
                if self.clamp:
                    bounded = 1.0 if score is None else max(0.0, min(1.0, value))
                    payload = (*payload, bounded)
                if self.magnitude:
                    payload = (*payload, abs(value))
                if self.scaling:
                    payload = (*payload, value * 0.08 if score is not None else None)
                if self.adjusted:
                    evidence_quality = rest[5]
                    adjusted = (value + float(evidence_quality) * 0.08
                                if score is not None and evidence_quality is not None else None)
                    payload = (*payload, adjusted)
                ranked.append((key, payload))
        actual = self.read_rows(
            'opportunity_score::text,score_date::text,event_id,event_name,company_name,company_id,'
            f'{measure_fields},model_version,feature_ref,evidence_refs::text,validation_status'
            + (f',{extra}::text' if self.adjusted or self.scaling or self.magnitude else ',bounded_score' if self.clamp else ''),
            self.name + '.groups')
        if self.adjusted or self.magnitude or self.scaling:
            actual = [(*row[:-1], None if row[-1] is None else float(row[-1])) for row in actual]
        if self.winners:
            by_company = {}
            for _, payload in sorted(ranked):
                by_company.setdefault(payload[5], payload)
            expected = Counter(by_company.values())
        else:
            expected = Counter(payload for _, payload in sorted(ranked)[:3])
        assert Counter(map(tuple, actual)) == expected
        assert self.acknowledgement_ahead().strip() == '0'


def qualify(output, command, mode):
    fixture = Ranking(output, mode)
    s, x, c, e = fixture.scores, fixture.exposures, fixture.companies, fixture.events
    small_score = "1e-322" if fixture.scaling else "5e-324"
    with fixture.managed():
        if fixture.minimum is not None:
            for value, message in (('1e-400', 'float8 literal underflow'),
                                   ('1e400', 'float8 literal must be finite')):
                fixture.rejected(command, value, fixture.query.replace("FLOAT8 '0.05'", f"FLOAT8 '{value}'"))
                error = (output / value / 'stderr.log').read_text()
                assert message in error, error
        fixture.run_history(command, History(
            changes=[
                (f"UPDATE {x} SET validation_status='fallback' WHERE id='x2'; "
                 f"DELETE FROM {x} WHERE id='x1'") if fixture.winners else f"DELETE FROM {x} WHERE id='x2'",
                f"""UPDATE {s} SET opportunity_score='{small_score}' WHERE id='s4';
                    UPDATE {c} SET name='aardvark' WHERE id='c2';
                    UPDATE {e} SET name='renamed' WHERE id='e2';
                    UPDATE {x} SET validation_status='verified' WHERE id='x4'""",
                f"UPDATE {s} SET opportunity_score='-Infinity' WHERE id='s1'; "
                f"UPDATE {s} SET opportunity_score=NULL WHERE id='s2'"
                + (f"; UPDATE {s} SET opportunity_score=CASE id WHEN 's3' THEN 0.45 ELSE 1.25 END "
                   "WHERE id IN ('s3','s4')" if fixture.clamp else '')
                + (f"; DELETE FROM {x} WHERE id='x2'" if fixture.optional_exposure else ''),
            ],
            final=f"DELETE FROM {s} WHERE id IN ('s2','s4'); UPDATE {s} SET opportunity_score='-0' WHERE id='s3'"
            + (f"; DELETE FROM {s} WHERE id='s6'" if fixture.scaling else '')
            + (f"; UPDATE {s} SET evidence_quality='0.8' WHERE id='s3'" if fixture.adjusted else '')
            + (f"; INSERT INTO {x}(id,event_id,company_id,evidence_refs,validation_status) "
               "VALUES ('restored','e1','c1','[]','restored')" if fixture.optional_exposure else ''),
            normalized=fixture.query.replace('SELECT', 'select'),
            rejected=[],
        ))
        (output / 'result.json').write_text(json.dumps({
            'native_binary_and_metadata': True, 'independent_oracle': True,
            'cold_restart': True, 'transactions': 4, 'mode': mode,
        }) + '\n')


if __name__ == '__main__':
    run_modes(select_cases(('ranking', 'threshold', 'clamp', 'winners', 'optional-exposure', 'magnitude', 'scaling', 'adjusted')), qualify)
