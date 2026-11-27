#!/usr/bin/env python3
"""Qualify one winning score per company over an inner join."""
from reflex_exposures_harness import QUERY
from reflex_ranking_harness import Ranking
from worker_harness import History, harness_arguments


class CompanyWinners(Ranking):
    def __init__(self, output):
        super().__init__(output)
        self.query = QUERY.with_name('reflex-company-winners.sql').read_text().replace(
            'reflex.', self.name + '.').strip().removesuffix(';')

    def verify(self):
        self.verify_native(['company_id', 'company_name', 'score_id', 'opportunity_score'])
        companies = dict(self.read_rows('id,name', self.companies))
        scores = self.read_rows('company_id,id,opportunity_score::text,score_date::text,model_version',
                                self.scores)
        candidates = {}
        for company, identity, score, day, model in scores:
            if company in companies and day == '2024-01-31' and model == 'fixture-v1':
                key = (score is None, -float(score) if score is not None else 0, identity)
                candidates.setdefault(company, []).append((key, identity, score))
        expected = {}
        for company, rows in candidates.items():
            _, identity, score = min(rows)
            expected[company] = (companies[company], identity, score)
        actual = self.read_rows('company_id,company_name,score_id,opportunity_score::text',
                                self.name + '.groups')
        assert len(actual) == len(expected)
        assert {company: (name, identity, score) for company, name, identity, score in actual} == expected
        assert self.acknowledgement_ahead().strip() == '0'


def qualify(output, command):
    fixture = CompanyWinners(output)
    scores, companies = fixture.scores, fixture.companies
    with fixture.managed():
        fixture.run_history(command, History(
            changes=[
                f"DELETE FROM {scores} WHERE id='s2'",
                f"UPDATE {scores} SET opportunity_score='5e-324' WHERE id='s4'; "
                f"UPDATE {companies} SET name='renamed' WHERE id='c2'",
                f"DELETE FROM {companies} WHERE id='c1'",
            ],
            final=f"DELETE FROM {scores} WHERE id='s4'; "
                  f"UPDATE {scores} SET opportunity_score=NULL WHERE id='s3'",
            normalized=fixture.query.replace('SELECT', 'select'),
            rejected=[],
        ))
        (output / 'result.json').write_text(
            '{"native_binary_and_metadata":true,"independent_oracle":true,"cold_restart":true}\n')


if __name__ == '__main__':
    qualify(*harness_arguments())
