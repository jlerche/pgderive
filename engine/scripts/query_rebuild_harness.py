#!/usr/bin/env python3
"""Owned fresh-generation rebuild tests; preserve failed fixture and process evidence."""
import json
import urllib.error

from query_lifecycle_harness import grouped, rejected, verify_packed_root
from query_result_oracle import assert_grouped_result
from worker_harness import Worker, harness_arguments
from harness_control import admin
from gc_fixture import logical_get


def verify(fixture, labels):
    if getattr(fixture, 'native_oracle_ready', False) and fixture.native_oracle_sql != fixture.query:
        fixture.sql(f'DROP MATERIALIZED VIEW {fixture.name}.pgderive_native_oracle')
        fixture.native_oracle_ready = False
    assert_grouped_result(fixture, fixture.name+'.groups', labels, null_only=fixture.null_only)


def pin_roots(fixture):
    roots = json.loads(fixture.sql(f"SELECT jsonb_agg(reference) FROM {fixture.name}.pgderive_roots"))
    assert roots
    fixture.sql(f"INSERT INTO {fixture.name}.pgderive_protections(token,query_id,owner_fence,uploading,roots) SELECT 'rebuild-reader','grouped',0,false,jsonb_agg(reference) FROM {fixture.name}.pgderive_roots")
    return roots


def verify_pins(fixture, roots):
    for root in roots:
        verify_packed_root(root, lambda path: logical_get(fixture, path))


def verify_collected(fixture, roots):
    for root in roots:
        try:
            logical_get(fixture,root['path'])
            raise AssertionError('released retired root was not collected')
        except urllib.error.HTTPError as error:
            assert error.code == 404


def reject_missing_sink_output(fixture, binary, config, labels):
    table = f'{fixture.name}.pgderive_worker_registration'
    active = admin(fixture,binary,'status',config)['lifecycle']['active']['query']
    predicate = f"query_id='{active}'"
    sink = fixture.sql(f'SELECT sink FROM {table} WHERE {predicate}').strip()
    snapshot = ';'.join(f"SELECT to_jsonb(t) FROM {fixture.name}.{name} t ORDER BY to_jsonb(t)::text"
                        for name in ('pgderive_lifecycle','pgderive_progress','groups'))
    before = fixture.sql(snapshot)
    fixture.sql(f"UPDATE {table} SET sink=sink-'output' WHERE {predicate}")
    diagnostic = rejected(binary,fixture,'rebuild',config)
    assert 'registered sink output is missing' in diagnostic, diagnostic
    assert fixture.sql(snapshot)==before, 'rejected rebuild changed durable state or output'
    fixture.sql(f"UPDATE {table} SET sink='{sink.replace(chr(39),chr(39)*2)}'::jsonb WHERE {predicate}")
    verify(fixture,labels)


def qualify(output, binary):
    fixture = grouped(output)
    try:
        config = fixture.config()
        labels = [column['name'] for column in admin(fixture,binary,'validate',config)['columns']]
        worker_dir = output/'initial'
        worker_dir.mkdir()
        worker = Worker(binary+['query','create'],config,worker_dir,fixture.environment)
        fixture.workers.append(worker)
        first = worker.event('ready')
        verify(fixture,labels)
        worker.finish(graceful=True)
        oid = fixture.sql(f"SELECT '{fixture.name}.groups'::regclass::oid").strip()
        fixture.sql(f'CREATE VIEW {fixture.name}.consumer AS SELECT * FROM {fixture.name}.groups')
        fixture.sql(f'''BEGIN; UPDATE {fixture.name}.bid SET price=NULL WHERE id=1;
            UPDATE {fixture.name}.auction SET category='changed' WHERE id=1;
            DELETE FROM {fixture.name}.bid WHERE id=2; COMMIT''')
        roots = pin_roots(fixture)
        rebuilt = admin(fixture,binary,'rebuild',config)
        assert rebuilt['state'] == 'activated'
        assert rebuilt['lifecycle']['phase'] == 'Active'
        assert rebuilt['lifecycle']['retired'] == []
        verify_pins(fixture,roots)
        assert fixture.sql(f"SELECT '{fixture.name}.groups'::regclass::oid").strip() == oid
        assert fixture.sql(f"SELECT count(*) FROM pg_replication_slots WHERE slot_name='{first['slot']}'").strip() == '0'
        verify(fixture,labels)
        resumed_dir = output/'resumed'
        resumed_dir.mkdir()
        worker = Worker(binary+['query','restart'],config,resumed_dir,fixture.environment)
        fixture.workers.append(worker)
        ready = worker.event('ready')
        assert ready['slot'] != first['slot']
        fixture.sql(f'''BEGIN; UPDATE {fixture.name}.bid SET price=123 WHERE id=3;
            UPDATE {fixture.name}.auction SET group_id=9 WHERE id=1; COMMIT''')
        worker.event('published',minimum_time=ready['time']+1)
        verify(fixture,labels)
        worker.finish(graceful=True)
        reject_missing_sink_output(fixture,binary,config,labels)
        # Changed relational semantics require a new snapshot and plan, never reuse.
        fixture.null_only = True
        fixture.where += 'AND b.price IS NULL '
        fixture.query = fixture.query.replace('GROUP BY', 'AND b.price IS NULL GROUP BY')
        config = fixture.config()
        rejected(binary,fixture,'restart',config)
        admin(fixture,binary,'rebuild',config)
        verify(fixture,labels)
        # A changed public layout publishes a fresh typed table. Dependencies
        # retain the old OID and can block its retirement, never force CASCADE.
        old_generation = admin(fixture,binary,'status',config)['lifecycle']['active']
        fixture.query = fixture.query.replace('"row count"', '"new count"')
        config = fixture.config()
        rejected(binary,fixture,'rebuild',config)
        pending = admin(fixture,binary,'status',config)
        assert pending['lifecycle']['phase'] == 'Active'
        assert pending['lifecycle']['active']['query'] != old_generation['query']
        assert pending['lifecycle']['retired'][0]['query'] == old_generation['query']
        assert fixture.sql(f"SELECT '{fixture.name}.groups'::regclass::oid").strip() != oid
        assert fixture.sql(f"SELECT count(*) FROM {fixture.name}.consumer").strip().isdigit()
        labels[1] = 'new count'
        verify(fixture,labels)
        # A pending retirement keeps the original replacement signature fenced.
        original = config.read_text()
        config.write_text(original.replace('new count', 'different count'))
        rejected(binary,fixture,'rebuild',config)
        config.write_text(original)
        fixture.sql(f'DROP VIEW {fixture.name}.consumer')
        admin(fixture,binary,'rebuild',config)
        complete = admin(fixture,binary,'status',config)
        assert complete['lifecycle']['active'] == pending['lifecycle']['active']
        assert complete['lifecycle']['retired'] == []
        verify(fixture,labels)
        admin(fixture,binary,'drop',config)
        assert admin(fixture,binary,'status',config)['state'] == 'dropped'
        verify_pins(fixture,roots)
        fixture.sql(f"UPDATE {fixture.name}.pgderive_protections SET active=false WHERE token='rebuild-reader'")
        admin(fixture,binary,'drop',config)
        verify_collected(fixture,roots)
        # Explicit create after removal reserves an entirely new physical generation.
        recreated_dir = output/'recreated'
        recreated_dir.mkdir()
        worker = Worker(binary+['query','create'],config,recreated_dir,fixture.environment)
        fixture.workers.append(worker)
        recreated = worker.event('ready')
        assert recreated['slot'] != ready['slot']
        verify(fixture,labels)
        worker.finish(graceful=True)
        admin(fixture,binary,'drop',config)
        (output/'qualification.json').write_text(json.dumps({'rebuild':True,'missing_sink_output_rejected':True,'native_mv':True,
            'memory_oracle':True,'cold_restart':True,'dependent_view_oid_preserved':True,'typed_schema_replacement':True,'blocked_retirement_retry':True,'reader_pin_release_gc':True})+'\n')
        fixture.sql(f'DROP PUBLICATION {fixture.name}; DROP SCHEMA {fixture.name} CASCADE')
    except BaseException:
        fixture.preserve()
        raise


if __name__ == '__main__':
    output, binary = harness_arguments()
    output.mkdir(parents=True, exist_ok=True)
    qualify(output,binary)
