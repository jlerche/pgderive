#!/usr/bin/env python3
"""Qualify a complete UTC EXTRACT report through CDC and cold restart."""
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
import json

from native_mv_oracle import binary_difference, expected
from sql_compiler_harness import SqlFixture
from worker_harness import History, harness_arguments

FIELDS = ('year', 'month', 'day', 'minute', 'second', 'epoch',
          'week', 'isoyear', 'isodow', 'dow', 'doy', 'quarter')
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def calendar_fields(raw):
    if raw is None:
        return (None,) * len(FIELDS)
    if raw in ('infinity', '-infinity'):
        value = 'Infinity' if raw == 'infinity' else '-Infinity'
        return tuple(value if field in ('year', 'epoch', 'isoyear') else None
                     for field in FIELDS)
    value = datetime.fromisoformat(raw).astimezone(timezone.utc)
    iso_year, week, iso_day = value.isocalendar()
    delta = value - EPOCH
    fraction = Decimal(value.microsecond).scaleb(-6)
    epoch = Decimal(delta.days * 86400 + delta.seconds) + fraction
    return (value.year, value.month, value.day, value.minute, value.second + fraction,
            epoch, week, iso_year, iso_day, iso_day % 7, value.timetuple().tm_yday,
            (value.month - 1) // 3 + 1)


class CalendarFixture(SqlFixture):
    def __init__(self, output):
        super().__init__(output, False, index='utc_calendar')
        self.source = self.name + '.bid'
        fields = ','.join(f"extract({field} FROM date_time AT TIME ZONE 'UTC') AS {field}"
                          for field in FIELDS)
        self.query = f'SELECT {fields} FROM {self.source}'
        self.sql(f"""ALTER TABLE {self.source} ADD COLUMN date_time timestamptz;
            DELETE FROM {self.source};
            INSERT INTO {self.source}(id,date_time) VALUES
            (1,'2024-03-10 01:59:59.123456-08'),(2,'2024-03-10 09:59:59.123456+00'),
            (3,'2021-01-01 00:00:00+00'),(4,'1969-12-31 23:59:59.999999+00'),
            (5,NULL),(6,'infinity'),(7,'-infinity')""")

    def verify(self):
        self.verify_sql(expected(self, list(FIELDS)))
        assert binary_difference(self) == '0', 'calendar send bytes differ'
        attributes = """SELECT json_agg(json_build_array(attname,atttypid,atttypmod,attcollation)
            ORDER BY attnum) FROM pg_attribute WHERE attrelid='%s'::regclass
            AND attnum>0 AND NOT attisdropped"""
        assert self.sql(attributes % (self.name + '.groups')) == self.sql(
            attributes % (self.name + '.pgderive_native_oracle'))
        rows = json.loads(self.sql(f"""SET TIME ZONE 'UTC';
            SELECT json_agg(date_time) FROM {self.source}""").splitlines()[-1])
        self.verify_memory(Counter(map(calendar_fields, rows)), parse_float=Decimal)


def qualify(output, command):
    fixture = CalendarFixture(output)
    source = fixture.source
    with fixture.managed():
        fixture.run_history(command, History(
            changes=[
                f"DELETE FROM {source} WHERE id=1; UPDATE {source} SET date_time=NULL WHERE id=3",
                f"""UPDATE {source} SET date_time='2024-02-29 23:15:02.001002+05:30' WHERE id=4;
                    INSERT INTO {source}(id,date_time) VALUES(8,'2019-12-30 00:00:00+00')""",
            ],
            final=f"UPDATE {source} SET date_time='2000-01-01 00:00:00+00' WHERE id=5; "
                  f"DELETE FROM {source} WHERE id IN (2,6,7)",
            normalized=fixture.query.replace('SELECT', 'select'),
            rejected=[],
        ))
        (output / 'result.json').write_text(json.dumps({
            'native_binary_and_metadata': True, 'memory_oracle': True,
            'cold_restart': True, 'transactions': 3,
        }) + '\n')


if __name__ == '__main__':
    qualify(*harness_arguments())
