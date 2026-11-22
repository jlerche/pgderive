#!/usr/bin/env python3
"""Qualify the original q21 query across native text and collation layouts."""
from collections import Counter
import json
import pathlib

from native_mv_oracle import binary_difference, expected
from sql_compiler_harness import SqlFixture
from worker_case_shard import select_cases
from worker_harness import History, run_modes


SQL = pathlib.Path(__file__).resolve().parents[1] / 'queries/nexmark/q21.sql'
LABELS = ['auction', 'bidder', 'price', 'channel', 'channel_id']
ASCII_LOWER = str.maketrans('ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz')
NAMED_CHANNELS = {'apple': '0', 'google': '1', 'facebook': '2', 'baidu': '3'}


def channel_id(channel, url):
    if channel is not None:
        known = NAMED_CHANNELS.get(channel.translate(ASCII_LOWER))
        if known is not None:
            return known
    for field in url.split('&') if url is not None else ():
        key, separator, value = field.partition('=')
        if key == 'channel_id' and separator:
            return value
    return None


class Q21Fixture(SqlFixture):
    def __init__(self, output, mode):
        super().__init__(output, False)
        self.source = self.name + '.bid'
        collation = 'pg_catalog."C"' if mode == 'c' else 'pg_catalog."default"'
        if mode == 'icu':
            self.sql(f"CREATE COLLATION {self.name}.unicode(provider=icu,locale='und',deterministic=true)")
            collation = f'{self.name}.unicode'
        text = 'text' if mode == 'default' else 'varchar(256)'
        self.query = SQL.read_text().replace('nexmark.', self.name + '.').strip().removesuffix(';')
        self.sql(f"""ALTER TABLE {self.source} ADD COLUMN bidder bigint,
                ADD COLUMN channel {text} COLLATE {collation},
                ADD COLUMN url {text} COLLATE {collation};
            DELETE FROM {self.source};
            INSERT INTO {self.source}(id,auction,bidder,price,channel,url) VALUES
                (1,10,20,5,'APPLE','channel_id=overridden'),
                (2,10,20,5,'APPLE','unused&channel_id=second-hidden'),
                (3,11,21,6,'gOoGlE',NULL),
                (4,12,22,7,'FACEBOOK','channel_id='),
                (5,13,23,8,'Baidu','no-match'),
                (6,14,24,9,'other','&q=ignored&channel_id=字🙂=value&channel_id=later'),
                (7,15,25,10,NULL,'channel_id=&channel_id=ignored'),
                (8,16,26,11,NULL,NULL),
                (9,17,27,12,'other','?channel_id=wrong&xchannel_id=wrong'),
                (10,18,28,13,'ÄPPLE','channel_id=not-an-ascii-name'),
                (11,19,29,14,'apple ',NULL),
                (12,NULL,NULL,NULL,'other','channel_id=tail '),
                (13,22,30,14,'other','channel_id=first' || chr(10) || 'line&channel_id=last')""")

    def verify(self):
        self.verify_sql(expected(self, LABELS))
        assert binary_difference(self) == '0'
        attributes = """SELECT json_agg(json_build_array(attname,atttypid,atttypmod,attcollation)
            ORDER BY attnum) FROM pg_attribute WHERE attrelid='%s'::regclass
            AND attnum>0 AND NOT attisdropped"""
        assert self.sql(attributes % (self.name + '.groups')) == self.sql(
            attributes % (self.name + '.pgderive_native_oracle'))
        rows = json.loads(self.sql(f"""SELECT json_agg(json_build_array(auction,bidder,price,channel,url))
            FROM {self.source}"""))
        oracle = Counter()
        for auction, bidder, price, channel, url in rows:
            capture = channel_id(channel, url)
            if capture is not None:
                oracle[(auction, bidder, price, channel, capture)] += 1
        self.verify_memory(oracle)


def qualify(output, command, mode):
    fixture = Q21Fixture(output, mode)
    source = fixture.source
    with fixture.managed():
        fixture.run_history(command, History(
            changes=[
                f"""DELETE FROM {source} WHERE id=1;
                    UPDATE {source} SET channel='other',url='x&channel_id=&channel_id=second' WHERE id=3;
                    UPDATE {source} SET url='channel_id=arrived' WHERE id=9""",
                f"""UPDATE {source} SET url=NULL WHERE id=6;
                    UPDATE {source} SET channel='Apple' WHERE id=7;
                    INSERT INTO {source}(id,auction,bidder,price,channel,url)
                    VALUES (30,19,29,14,'other','channel_id=first&channel_id=last')""",
                f"""UPDATE {source} SET url='CHANNEL_ID=no&channel_id=雪' WHERE id=30;
                    UPDATE {source} SET channel='Baidu' WHERE id=11""",
            ],
            final=f'DELETE FROM {source} WHERE id IN (2,7,12,30)',
            normalized=fixture.query.replace('SELECT', 'select'),
            rejected=[],
        ))
        (output / 'result.json').write_text(json.dumps({
            'mode': mode, 'native_binary_and_metadata': True,
            'memory_oracle': 'ASCII channel names and first delimited field',
            'cold_restart': True, 'transactions': 4,
        }) + '\n')


if __name__ == '__main__':
    run_modes(select_cases(('default', 'c', 'icu')), qualify)
