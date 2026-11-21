#!/usr/bin/env python3
"""Qualify q10 calendar labels and q16 formatted retractable daily summaries."""
from collections import Counter, defaultdict
import json
import pathlib

from native_mv_oracle import binary_difference, expected
from nexmark_q15_harness import counts
from sql_compiler_harness import SqlFixture
from temporal_oracle import Civil, HOUR, MINUTE, civil, encoded, parse_civil
from worker_case_shard import select_cases
from worker_harness import History, run_cases

QUERIES = pathlib.Path(__file__).resolve().parents[1] / 'queries/nexmark'
CASES = tuple((f'{query}-{mode}', query, mode) for query, modes in (
    ('q10', ('local', 'instant')), ('q16', ('local', 'instant', 'c', 'icu')),
) for mode in modes)


def labels(stamp):
    if not isinstance(stamp, Civil):
        return None, None
    year, month, day = civil(stamp.day)
    year = year if year > 0 else 1 - year
    hour, minute = divmod(stamp.micros // MINUTE, HOUR // MINUTE)
    return f'{year:04}-{month:02}-{day:02}', f'{hour:02}:{minute:02}'


def latest_key(stamp):
    if isinstance(stamp, Civil):
        return 1, stamp.day, stamp.micros
    return (2, 0, 0) if stamp == 'infinity' else (0, 0, 0)


class CalendarFixture(SqlFixture):
    def __init__(self, output, query, mode):
        super().__init__(output, False)
        self.workload = query
        self.source = self.name + '.bid'
        self.instant = mode in ('instant', 'icu')
        self.kind = 'instant' if self.instant else 'stamp'
        self.pg[1:1] = ['-q', '-c', "SET DateStyle='ISO,MDY'; SET TimeZone='UTC'"]
        temporal = 'timestamptz' if self.instant else 'timestamp'
        channel = {'c': 'varchar(128) COLLATE pg_catalog."C"',
                   'icu': 'text COLLATE pg_catalog."und-x-icu"'}.get(mode, 'text')
        self.sql(f"""ALTER TABLE {self.source} ADD COLUMN date_time {temporal},
                ADD COLUMN bidder bigint, ADD COLUMN extra text, ADD COLUMN channel {channel};
            DELETE FROM {self.source};
            INSERT INTO {self.source}(id,auction,price,date_time,bidder,extra,channel) VALUES
                (1,10,9999,'2024-02-29 23:59:59.999999',20,'quoted '' text','news'),
                (2,10,9999,'2024-02-29 23:59:59.999999',20,'quoted '' text','news'),
                (3,11,10000,'2024-02-29 23:54:00',21,NULL,'news'),
                (4,11,999999,'2024-02-29 23:31:00',21,'','news'),
                (5,12,1000000,'2024-03-01 00:01:00',22,'字','news'),
                (6,12,NULL,'2024-03-01 00:59:00',NULL,'字','News'),
                (7,NULL,2000000,NULL,21,NULL,NULL),
                (8,20,8000,'infinity',NULL,'i','other'),
                (9,22,8000,'-infinity',25,'i','other'),
                (10,14,10000,'0001-02-29 07:03:00 BC',24,'bc','news ');
            """)
        self.query = (QUERIES / (query + '.sql')).read_text().replace(
            'nexmark.bid', self.source).strip().removesuffix(';')
        if not self.instant:
            self.query = self.query.replace(" AT TIME ZONE 'UTC'", '').replace(
                'TIMESTAMPTZ', 'TIMESTAMP').replace('2000-01-01 00:00:00+00', '2000-01-01 00:00:00')
        self.labels = (
            ['auction', 'bidder', 'price', 'date_time', 'extra', 'dt', 'hm'] if query == 'q10'
            else ['channel', 'day_start', 'minute', 'total_bids', 'rank1_bids', 'rank2_bids',
                  'rank3_bids', 'total_bidders', 'rank1_bidders', 'rank2_bidders', 'rank3_bidders',
                  'total_auctions', 'rank1_auctions', 'rank2_auctions', 'rank3_auctions']
        )

    def grouped(self, rows):
        groups = defaultdict(list)
        for row in rows:
            stamp = row['date_time']
            day = Civil(stamp.day) if isinstance(stamp, Civil) else stamp
            groups[row['channel'], day].append(row)
        output = Counter()
        for (channel, day), group in groups.items():
            times = [row['date_time'] for row in group if row['date_time'] is not None]
            latest = max(times, key=latest_key, default=None)
            ranks = [[], [], []]
            for row in group:
                price = row['price']
                if price is not None:
                    ranks[0 if price < 10000 else 1 if price < 1000000 else 2].append(row)
            summaries = [counts(group), *map(counts, ranks)]
            values = [value[field] for field in range(3) for value in summaries]
            output[(channel, encoded(day, self.kind), labels(latest)[1], *values)] += 1
        return output

    def verify(self):
        self.verify_sql(expected(self, self.labels))
        assert binary_difference(self) == '0'
        attributes = """SELECT json_agg(json_build_array(attname,atttypid,atttypmod,attcollation)
            ORDER BY attnum) FROM pg_attribute WHERE attrelid='%s'::regclass
            AND attnum>0 AND NOT attisdropped"""
        assert self.sql(attributes % (self.name + '.groups')) == self.sql(
            attributes % (self.name + '.pgderive_native_oracle'))
        rows = json.loads(self.sql(f"""SELECT json_agg(r) FROM
            (SELECT auction,bidder,price,date_time::text,extra,channel FROM {self.source}) r"""))
        for row in rows:
            row['date_time'] = parse_civil(row['date_time'])
        memory = self.grouped(rows) if self.workload == 'q16' else Counter(
            (row['auction'], row['bidder'], row['price'], encoded(row['date_time'], self.kind),
             row['extra'], *labels(row['date_time'])) for row in rows)
        self.verify_memory(memory)


def qualify(output, command, query, mode):
    fixture = CalendarFixture(output, query, mode)
    source = fixture.source
    changed = ('2024-03-01 00:02:00+00' if fixture.instant else '2024-03-01 00:02:00')
    inserted = ('2024-02-29 19:00:31-05' if fixture.instant else '2024-03-01 00:00:31')
    with fixture.managed():
        fixture.run_history(command, History(
            changes=[
                f"DELETE FROM {source} WHERE id=1; UPDATE {source} SET date_time=NULL WHERE id=8",
                f"UPDATE {source} SET date_time='{changed}',price=1000000 WHERE id=2; "
                f"UPDATE {source} SET date_time='2024-02-29 23:55:33',bidder=NULL WHERE id=4",
                f"""INSERT INTO {source}(id,auction,price,date_time,bidder,channel)
                    VALUES (30,10,10000,'{inserted}',20,'news'),(31,12,9999,NULL,30,'news')""",
            ],
            final=f'DELETE FROM {source} WHERE id IN (2,5,9,30)',
            normalized=fixture.query.replace('SELECT', 'select'),
            rejected=[('changed-format', fixture.query.replace("'HH24:MI'", "'YYYY-MM-DD'"))],
        ))
        (output / 'result.json').write_text(json.dumps({
            'query': query, 'mode': mode, 'native_binary_and_metadata': True,
            'memory_oracle': True, 'cold_restart': True, 'transactions': 4,
        }) + '\n')


if __name__ == '__main__':
    run_cases(select_cases(CASES), qualify)
