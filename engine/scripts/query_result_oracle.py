"""Public result checks shared by lifecycle, rebuild and recovery harnesses."""
from collections import Counter
import json

from native_mv_oracle import expected as native_expected


def assert_native_bag(fixture, result, labels):
    native_expected(fixture, labels)
    oracle = fixture.name+'.pgderive_native_oracle'
    difference = fixture.sql(f'''SELECT count(*) FROM
        ((SELECT * FROM {oracle} EXCEPT ALL SELECT * FROM {result}) UNION ALL
         (SELECT * FROM {result} EXCEPT ALL SELECT * FROM {oracle})) differences''')
    assert difference.strip() == '0', 'typed public result differs from native materialized view'


def _columns(fixture, relation):
    metadata = fixture.sql(f'''SELECT json_agg(json_build_array(attname,atttypid,atttypmod,attcollation) ORDER BY attnum)
        FROM pg_attribute WHERE attrelid='{relation}'::regclass AND attnum>0 AND NOT attisdropped''')
    return json.loads(metadata)


def assert_column_layout(fixture):
    actual = _columns(fixture, fixture.name+'.groups')
    expected = _columns(fixture, fixture.name+'.pgderive_native_oracle')
    assert actual == expected, ('public result loses native output type/modifier/collation', actual, expected)


def assert_grouped_result(fixture, result, labels, *, null_only=False):
    assert_native_bag(fixture, result, labels)
    auctions = json.loads(fixture.sql(f'SELECT json_agg(a) FROM {fixture.name}.auction a'))
    bids = json.loads(fixture.sql(f'SELECT json_agg(b) FROM {fixture.name}.bid b'))
    groups = {}
    for auction in auctions:
        for bid in bids:
            if (auction['category'] is None or auction['id'] != bid['auction']
                    or (null_only and bid['price'] is not None)):
                continue
            counts = groups.setdefault(auction['group_id'], [0, None])
            counts[0] += 1
            if bid['price'] is not None:
                counts[1] = (counts[1] or 0) + bid['price']
    expected = Counter((group, *counts) for group, counts in groups.items())
    rows = json.loads(fixture.sql(f"SELECT coalesce(json_agg(r),'[]'::json) FROM {result} r"))
    actual = Counter(tuple(row[label] for label in labels) for row in rows)
    assert actual == expected, 'public bag differs from independent raw-source oracle'
