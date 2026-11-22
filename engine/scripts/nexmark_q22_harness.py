#!/usr/bin/env python3
"""Qualify the original q22 URL projection across text, delimiter and join layouts."""
from collections import Counter
import json
import pathlib

from native_mv_oracle import binary_difference, expected
from sql_compiler_harness import SqlFixture
from worker_case_shard import select_cases
from worker_harness import History, run_modes

SQL = pathlib.Path(__file__).resolve().parents[1] / 'queries/nexmark/q22.sql'
LABELS = ['auction', 'bidder', 'price', 'channel', 'dir1', 'dir2', 'dir3']


def literal(value):
    if value is None:
        return 'NULL'
    return "E'" + value.replace(chr(92), chr(92) * 2).replace("'", "''") + "'"


def directories(url, delimiter):
    fields = url.split(delimiter) if url else []
    return tuple(fields[index] if index < len(fields) else None for index in (3, 4, 5))


class Q22Fixture(SqlFixture):
    def __init__(self, output, mode):
        super().__init__(output, False)
        self.left = self.name + '.auction'
        self.source = self.name + '.bid'
        self.mode = mode
        self.delimiter = "'" + chr(92) + '🙂' if mode == 'delimiter' else '/'
        native = 'varchar(256)' if mode == 'varchar' else 'text'
        self.query = SQL.read_text().replace('nexmark.bid', self.source).strip().removesuffix(';')
        if mode == 'delimiter':
            self.query = self.query.replace("'/'", literal(self.delimiter))
        if mode == 'join':
            self.query = self.query.replace(
                f'FROM {self.source} b',
                f'FROM {self.left} a JOIN {self.source} b ON a.id=b.auction '
                'WHERE a.enabled OR b.price IS NULL',
            )

        urls = tuple(literal(self.delimiter.join(fields)) for fields in (
            ('https:', '', 'one.example', 'é', '', '東京', 'hidden-A'),
            ('ftp:', '', 'two.example', 'é', '', '東京', 'hidden-B'),
            ('a', 'b', 'c'),
            ('a', 'b', 'c', ''),
            ('a', 'b', 'c', 'a' + chr(92) + "'b", '🙂', ' '),
            ('x', '', '', '', '', ''),
            ('', '', ''),
            ('local', 'host', '', '字', 'new'),
        ))
        self.sql(f"""ALTER TABLE {self.source} ADD COLUMN bidder bigint, ADD COLUMN channel text,
                ADD COLUMN url {native};
            UPDATE {self.left} SET enabled=CASE id
                WHEN 1 THEN true WHEN 2 THEN false ELSE NULL END;
            DELETE FROM {self.source};
            INSERT INTO {self.source}(id,auction,bidder,price,channel,url) VALUES
                (1,1,20,5,'news',{urls[0]}),
                (2,1,20,5,'news',{urls[1]}),
                (3,1,21,6,NULL,{urls[2]}),
                (4,2,22,NULL,'short',{urls[3]}),
                (5,2,23,8,'escape',{urls[4]}),
                (6,3,24,NULL,'empty',{urls[5]}),
                (7,1,25,10,'blank',''),
                (8,1,26,11,'absent',NULL),
                (9,NULL,NULL,NULL,NULL,{urls[6]}),
                (10,99,27,12,'unmatched',{urls[7]})""")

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
        if self.mode == 'join':
            left = dict(json.loads(self.sql(f'SELECT json_agg(json_build_array(id,enabled)) FROM {self.left}')))
            rows = [row for row in rows if row[0] in left and (left[row[0]] is True or row[2] is None)]
        oracle = Counter(
            (auction, bidder, price, channel, *directories(url, self.delimiter))
            for auction, bidder, price, channel, url in rows
        )
        self.verify_memory(oracle)


def qualify(output, command, mode):
    fixture = Q22Fixture(output, mode)
    source = fixture.source
    left = fixture.left
    delimiter = fixture.delimiter
    changed = literal(delimiter.join(('p', 'q', 'r', '', 'update', '')))
    inserted = literal(delimiter.join(('a', 'b', 'c', '字', '', 'last')))
    with fixture.managed():
        fixture.run_history(command, History(
            changes=[
                f'DELETE FROM {source} WHERE id=1; '
                f'UPDATE {source} SET url={changed} WHERE id=3; '
                f'UPDATE {left} SET enabled=true WHERE id=2',
                f"""UPDATE {source} SET url=NULL,auction=2 WHERE id=6;
                    UPDATE {left} SET enabled=false WHERE id=1;
                    INSERT INTO {source}(id,auction,bidder,price,channel,url)
                    VALUES (30,1,28,NULL,'inserted',{inserted}),(31,3,29,14,'blank','')""",
                f"""UPDATE {source} SET url='',price=NULL WHERE id=5;
                    UPDATE {source} SET price=8 WHERE id=4;
                    UPDATE {left} SET enabled=true WHERE id IN (1,3)""",
            ],
            final=f'DELETE FROM {source} WHERE id IN (2,3,6,30); '
                  f'UPDATE {left} SET enabled=NULL WHERE id=2',
            normalized=fixture.query.replace('SELECT', 'select'),
            rejected=[],
        ))
        (output / 'result.json').write_text(json.dumps({
            'mode': mode, 'native_binary_and_metadata': True,
            'memory_oracle': 'delimited fields and source-key join',
            'cold_restart': True, 'transactions': 4,
        }) + chr(10))


if __name__ == '__main__':
    run_modes(select_cases(('text', 'varchar', 'delimiter', 'join')), qualify)
