#!/usr/bin/env python3
"""Qualify the Reflex alert threshold policy over retained PostgreSQL rows."""
from collections import Counter

from reflex_exposures_harness import QUERY
from reflex_ranking_harness import Ranking
from worker_harness import History, harness_arguments

LABELS = ['alert_id', 'opportunity_score', 'threshold', 'status']


class AlertThreshold(Ranking):
    def __init__(self, output):
        super().__init__(output)
        self.alerts = self.name + '.alerts'
        self.query = QUERY.with_name('reflex-alert-threshold.sql').read_text().replace(
            'reflex.', self.name + '.').strip().removesuffix(';')
        self.sql(f"""CREATE TABLE {self.alerts} (
                id text COLLATE "C" PRIMARY KEY, opportunity_score_id text COLLATE "C",
                alert_type text, threshold double precision, status text);
            ALTER TABLE {self.alerts} REPLICA IDENTITY FULL;
            ALTER PUBLICATION {self.name} SET TABLE {self.scores}, {self.alerts};
            INSERT INTO {self.alerts} VALUES
                ('a1','s1','opportunity_score_threshold','Infinity','open'),
                ('a2','s2','opportunity_score_threshold','0','open'),
                ('a3','s3','opportunity_score_threshold','5e-324','open'),
                ('a4','s4','opportunity_score_threshold','-Infinity','open'),
                ('a5','s5','opportunity_score_threshold',NULL,'open'),
                ('silent','s1','other','-Infinity','open')""")

    def verify(self):
        self.verify_native(LABELS)
        scores = dict(self.read_rows('id,opportunity_score::text', self.scores))
        alerts = self.read_rows('id,opportunity_score_id,alert_type,threshold::text,status', self.alerts)
        oracle = Counter()
        for alert, score_id, kind, threshold, status in alerts:
            score = scores.get(score_id)
            if (kind == 'opportunity_score_threshold' and score is not None
                    and threshold is not None and float(score) >= float(threshold)):
                oracle[alert, score, threshold, status] += 1
        actual = self.read_rows('alert_id,opportunity_score::text,threshold::text,status',
                                self.name + '.groups')
        assert Counter(map(tuple, actual)) == oracle
        assert self.acknowledgement_ahead().strip() == '0'


def qualify(output, command):
    fixture = AlertThreshold(output)
    scores, alerts = fixture.scores, fixture.alerts
    with fixture.managed():
        fixture.run_history(command, History(
            changes=[
                f"""UPDATE {scores} SET opportunity_score='5e-324' WHERE id='s2';
                    UPDATE {alerts} SET threshold='5e-324' WHERE id='a2'""",
                f"""UPDATE {alerts} SET threshold='0' WHERE id='a3';
                    UPDATE {scores} SET opportunity_score=NULL WHERE id='s4'""",
                f"""UPDATE {scores} SET opportunity_score='1.0000000000000002' WHERE id='s1';
                    UPDATE {alerts} SET threshold='1.0000000000000004' WHERE id='a1'""",
            ],
            final=f"""DELETE FROM {alerts} WHERE id='a2';
                UPDATE {alerts} SET threshold='-Infinity' WHERE id='a5'""",
            normalized=fixture.query.replace('SELECT', 'select'),
            rejected=[],
        ))
        (output / 'result.json').write_text(
            '{"native_binary_and_metadata":true,"independent_oracle":true,"cold_restart":true}\n')


if __name__ == '__main__':
    qualify(*harness_arguments())
