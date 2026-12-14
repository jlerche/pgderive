"""Closed-loop comparison in the isolated control-plane fixture."""
import json
import os
import statistics
import time

import psycopg

from control_plane_http import eventually, request


def compare(owner, path, definition):
    with psycopg.connect(host="127.0.0.1", port=os.environ["PGDERIVE_TEST_SOURCE_PORT"],
                         dbname="pgderive_fixture", user="postgres", password="local_source",
                         autocommit=True) as db:
        sql = db.execute
        sql("INSERT INTO orders SELECT i, i%1000, 1 FROM generate_series(2,100000) i")
        sql("CREATE MATERIALIZED VIEW baseline AS " + definition["sql"])
        tables = []

        def wal():
            return sql("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')").fetchone()[0]

        def trial():
            # Each committed update changes the observable total for product 1.
            before = wal()
            samples = []
            views = tables or ["baseline"]
            check = " AND ".join(f"(SELECT total FROM {view} WHERE product_id=1)=%s" for view in views)
            total = sql("SELECT sum(amount) FROM orders WHERE product_id=1").fetchone()[0]
            for _ in range(30):
                sql("UPDATE orders SET amount=amount+1 WHERE id=1")
                start = time.monotonic()
                total += 1
                if not tables:
                    sql("REFRESH MATERIALIZED VIEW baseline")
                while not sql("SELECT " + check, [total]*len(views)).fetchone()[0]:
                    if time.monotonic()-start > 30:
                        raise TimeoutError("publication stalled")
                    time.sleep(.001)
                samples.append(round((time.monotonic()-start)*1000, 2))
            delta = int(wal()-before)
            for view in views:
                assert not sql(f"WITH expected AS ({definition['sql']}) "
                               f"(TABLE expected EXCEPT ALL TABLE {view}) UNION ALL "
                               f"(TABLE {view} EXCEPT ALL TABLE expected)").fetchone()
            print(json.dumps(dict(mode="pgderive" if tables else "refresh", queries=len(views),
                                  median_ms=statistics.median(samples), max_ms=max(samples),
                                  source_wal_bytes=delta, samples_ms=samples)), flush=True)

        trial()
        for count in (1, 5, 10, 25, 50):
            while len(tables) < count:
                created = request(owner, path + "/queries", status=202,
                                  body={**definition, "name": f"Totals {len(tables)}"})
                detail = path + "/queries/" + str(created["id"])
                def running():
                    value = request(owner, detail)
                    assert value["state"] != "failed", value
                    return value["state"] == "running"
                eventually(running, detail)
                tables.append(created["destination_table"])
            trial()
