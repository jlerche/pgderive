#!/usr/bin/env python3
"""Qualify the Reflex alert threshold policy over retained PostgreSQL rows."""
from collections import Counter

from reflex_exposures_harness import QUERY
from reflex_ranking_harness import Ranking
from worker_case_shard import select_cases
from worker_harness import History, run_modes

LABELS = ['alert_id', 'opportunity_score', 'threshold', 'status']
FALLBACK = '0.05'


class AlertThreshold(Ranking):
    def __init__(self, output, mode):
        super().__init__(output)
        self.fallback = mode == 'fallback'
        self.margin = mode == 'margin'
        self.ratio = mode == 'ratio'
        self.alerts = self.name + '.alerts'
        self.query = QUERY.with_name('reflex-alert-threshold.sql').read_text().replace(
            'reflex.', self.name + '.').strip().removesuffix(';')
        if self.fallback:
            effective = f"COALESCE(a.threshold, FLOAT8 '{FALLBACK}')"
            self.query = self.query.replace('a.status', f'a.status, {effective} AS effective_threshold')
            self.query = self.query.replace('>= a.threshold', f'>= {effective}')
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

        if self.margin:
            self.query = self.query.replace(
                'a.status', 'a.status, s.opportunity_score - a.threshold AS score_margin')
        if self.ratio:
            self.query = self.query.replace(
                'a.status', "a.status, s.opportunity_score / NULLIF(a.threshold, FLOAT8 '0') AS score_ratio")
        if self.margin or self.ratio:
            self.sql(f"UPDATE {self.alerts} SET threshold='1' WHERE id='a1'; "
                     f"UPDATE {self.alerts} SET threshold='-1' WHERE id='a5'")

    def verify(self):
        extra = ('effective_threshold' if self.fallback else 'score_margin' if self.margin
                 else 'score_ratio' if self.ratio else None)
        self.verify_native([*LABELS, extra] if extra else LABELS)
        scores = dict(self.read_rows('id,opportunity_score::text', self.scores))
        alerts = self.read_rows('id,opportunity_score_id,alert_type,threshold::text,status', self.alerts)
        oracle = Counter()
        for alert, score_id, kind, threshold, status in alerts:
            score = scores.get(score_id)
            effective = FALLBACK if self.fallback and threshold is None else threshold
            if (kind == 'opportunity_score_threshold' and score is not None
                    and effective is not None and float(score) >= float(effective)):
                payload = (alert, score, threshold, status)
                if self.fallback:
                    payload = (*payload, effective)
                if self.margin:
                    payload = (*payload, float(score) - float(threshold))
                if self.ratio:
                    denominator = float(threshold)
                    payload = (*payload, float(score) / denominator if denominator else None)
                oracle[payload] += 1
        fields = 'alert_id,opportunity_score::text,threshold::text,status'
        if extra:
            fields += f',{extra}::text'
        actual = self.read_rows(fields, self.name + '.groups')
        if self.margin or self.ratio:
            actual = [(*row[:-1], None if row[-1] is None else float(row[-1])) for row in actual]
        assert Counter(map(tuple, actual)) == oracle
        assert self.acknowledgement_ahead().strip() == '0'


def qualify(output, command, mode):
    fixture = AlertThreshold(output, mode)
    scores, alerts = fixture.scores, fixture.alerts
    small_score = '1e-323' if fixture.margin else '5e-324'
    final_threshold = '-0.5' if fixture.margin or fixture.ratio else '-Infinity'
    with fixture.managed():
        fallback_changes = [
            f"UPDATE {scores} SET opportunity_score=FLOAT8 '{FALLBACK}' WHERE id='s5'",
            f"UPDATE {alerts} SET threshold='0.1' WHERE id='a5'",
            f"UPDATE {alerts} SET threshold=NULL WHERE id='a5'",
        ] if fixture.fallback else ['', '', '']
        restored_score = f"; UPDATE {scores} SET opportunity_score='0' WHERE id='s5'" if fixture.margin or fixture.ratio else ''
        fixture.run_history(command, History(
            changes=[
                f"""UPDATE {scores} SET opportunity_score='{small_score}' WHERE id='s2';
                    UPDATE {alerts} SET threshold='5e-324' WHERE id='a2'; {fallback_changes[0]}""",
                f"""UPDATE {alerts} SET threshold='0' WHERE id='a3';
                    UPDATE {scores} SET opportunity_score=NULL WHERE id='s4'; {fallback_changes[1]}""",
                f"""UPDATE {scores} SET opportunity_score='1.0000000000000002' WHERE id='s1';
                    UPDATE {alerts} SET threshold='1.0000000000000004' WHERE id='a1'; {fallback_changes[2]}""",
            ],
            final=f"""DELETE FROM {alerts} WHERE id='a2';
                UPDATE {alerts} SET threshold='{final_threshold}' WHERE id='a5'{restored_score}""",
            normalized=fixture.query.replace('SELECT', 'select'),
            rejected=[],
        ))
        (output / 'result.json').write_text(
            '{"native_binary_and_metadata":true,"independent_oracle":true,"cold_restart":true}\n')


if __name__ == '__main__':
    run_modes(select_cases(('saved', 'fallback', 'margin', 'ratio')), qualify)
