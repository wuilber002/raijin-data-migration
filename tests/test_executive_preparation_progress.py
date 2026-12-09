"""Real committed counts, not cursor IDs or a scan on report requests."""
import json

import pytest
from sqlalchemy import event, select, text

from app import console_executive_readiness as ready, console_inventory_generations as inventory
from app import console_read_scope as scope
from test_executive_readiness_protocol import checkpoint
from test_executive_round_robin import rotation_db, seed, take
from test_cost_pricing_reads_postgres import pricing_postgres


def telemetry(connection,current,source,head=None,publication=None):
    rows={row['entity_type']:row for row in connection.execute(select(scope.cursors)).mappings()
          if row['owner_id']==source['id']}
    return ready.preparation(dict(current,state='BUILDING',baseline_complete=False),source,head,
        rows.get(ready.KIND),rows.get(ready.PROGRESS),publication=publication)


def reset(connection,current,source):
    connection.execute(scope.cursors.update().values(cursor_id=0,done=False,cursor_key=json.dumps(
        dict(generation=current['generation'],token=inventory.completion(source),key=None))))


def test_counts_committed_current_prefix_not_ids_and_retries_are_idempotent(checkpoint):
    engine,current,source=checkpoint;source=dict(source,discovery_inventory_objects=4)
    page=dict(source=source,eof=False,start=(None,0),rows=[
        dict(id=9000,object_key='a',is_current_revision=True),
        dict(id=4,object_key='b',is_current_revision=True),
        dict(id=5000,object_key='c',is_current_revision=False),
        dict(id=2,object_key='d',is_current_revision=True)])
    with engine.begin() as c:
        reset(c,current,source)
        ready.acknowledge(c,current,page,[('objects',9000),('objects',4),('objects',5000)])
        result=telemetry(c,current,source)
        assert result['checkpoint_id']==5000 and result['processed_objects']==2
        assert result['processed_percentage']==50 and result['total_objects']==4
        assert result['percentage_lower_bound'] is False and result['last_progress_at']
        before=list(c.execute(select(scope.cursors)))
        ready.acknowledge(c,current,page,[('objects',9000),('objects',4),('objects',5000)])
        assert list(c.execute(select(scope.cursors)))==before
    with pytest.raises(RuntimeError),engine.begin() as c:
        ready.acknowledge(c,current,dict(source=source,eof=False,start=('c',5000),
            rows=[dict(id=2,object_key='d')]),[('objects',2)])
        assert telemetry(c,current,source)['processed_objects']==3
        raise RuntimeError('rollback the entire apply turn')
    with engine.connect() as c:
        assert telemetry(c,current,source)['processed_objects']==2


def test_running_legacy_checkpoint_reports_only_a_confirmed_minimum_without_reset(checkpoint):
    engine,current,source=checkpoint;source=dict(source,discovery_inventory_objects=100)
    with engine.begin() as c:
        ready.acknowledge(c,current,dict(source=source,eof=False,start=('last-key',55),
            rows=[dict(id=3,object_key='next-a'),dict(id=1000000,object_key='next-b')]),
            [('objects',3),('objects',1000000)])
        result=telemetry(c,current,source)
        assert result['processed_percentage']==2 and result['percentage_lower_bound'] is True
        assert result['checkpoint_id']==1000000
    # Process/reconnection boundaries do not erase the count or earlier work.
    with engine.begin() as c:
        ready.acknowledge(c,current,dict(source=source,eof=False,start=('next-b',1000000),
            rows=[dict(id=7,object_key='next-c')]),[('objects',7)])
        assert telemetry(c,current,source)['processed_percentage']==3
        ready.acknowledge(c,current,dict(source=source,eof=True,start=('next-c',7),rows=[]),[('sources',17)])
        result=telemetry(c,current,source)
        assert result['processed_percentage']==100 and result['processed_objects']==100
        assert result['percentage_lower_bound'] is False and result['phase']=='WAITING_PUBLICATION'
        before=list(c.execute(select(scope.cursors)))
        ready.acknowledge(c,current,dict(source=source,eof=True,start=('next-c',7),rows=[]),[('sources',17)])
        assert list(c.execute(select(scope.cursors)))==before


def test_unknown_totals_stale_tokens_and_pending_finalization_never_fabricate_progress(checkpoint):
    engine,current,source=checkpoint
    with engine.begin() as c:
        reset(c,current,source)
        ready.acknowledge(c,current,dict(source=source,eof=False,rows=[dict(id=70,object_key='a')]),[('objects',70)])
        result=telemetry(c,current,source)
        assert result['processed_percentage'] is None and result['processed_objects']==1
        result=telemetry(c,current,dict(source,discovery_generation=2,discovery_inventory_objects=10))
        assert result['processed_percentage']==0 and result['last_progress_at'] is None
        # Reading all known objects is not EOF/publication proof.
        result=telemetry(c,current,dict(source,discovery_inventory_objects=1))
        assert result['processed_percentage']==99.99 and not result['enumerated']
        # Rediscovery's inserted checkpoint must not become the total.
        assert ready.cached_total(dict(source,discovery_generation=2,discovery_objects_inserted=100)) is None
        assert ready.cached_total(dict(source,discovery_objects_inserted=100))==100


def test_publication_uses_frozen_summary_metadata_and_never_counts_inventory(checkpoint):
    engine,current,source=checkpoint;source=dict(source,discovery_inventory_objects=20)
    statements=[]
    with engine.begin() as c:
        inventory.metadata.create_all(c)
        c.execute(inventory.generations.insert().values(tenant_id=current['tenant_id'],generation='g',
            source_id=17,token=inventory.completion(source),discovery_generation=1,completed_at='2026-12-08',
            state='BUILDING',cursor_id=900000,summary_json=json.dumps(dict(totals=dict(objects=5)))))
    event.listen(engine,'before_cursor_execute',lambda _a,_b,sql,*args:statements.append(sql))
    with engine.begin() as c:
        c.execute(scope.cursors.update().values(done=True))
        heads={17:dict(building_generation='g',paused=False)}
        counts=ready.publication_counts(c,current,heads)
        result=telemetry(c,current,source,heads[17],counts['g'])
        assert result['processed_percentage']==25 and result['progress_scope']=='PUBLICATION'
        assert result['processed_objects']==5 and result['phase']=='BUILDING_INVENTORY'
        result=telemetry(c,current,source,heads[17],dict(objects=20,token=inventory.completion(source),source_id=17))
        assert result['processed_percentage']==99.99
        result=telemetry(c,current,source,heads[17],dict(objects=5,token='old',source_id=17))
        assert result['processed_percentage'] is None
        result=telemetry(c,current,source,heads[17],dict(objects=5,token=inventory.completion(source),source_id=18))
        assert result['processed_percentage'] is None
    assert all('count(' not in sql.lower() and 'from objects' not in sql.lower()
        and 'from console_inventory_members' not in sql.lower() and 'from console_inventory_live' not in sql.lower()
        for sql in statements)


def test_real_paged_reader_counts_revisions_and_rolls_back_on_both_databases(rotation_db):
    engine,current=rotation_db
    with engine.begin() as c:
        source=seed(c,current,7,count=4,hint=3)
        c.execute(text('UPDATE objects SET is_current_revision=false WHERE id=7000'))
    assert take(engine,current,limit=2)==7
    with engine.connect() as c:
        assert telemetry(c,current,source)['processed_objects']==1
        assert telemetry(c,current,source)['processed_percentage']==33.3333
    with pytest.raises(RuntimeError),engine.begin() as c:
        page=ready.page(c,current,2)
        ready.acknowledge(c,current,page,[(row['entity_type'],row['entity_id']) for row in page['work']])
        assert telemetry(c,current,source)['processed_objects']==3
        raise RuntimeError('turn was not committed')
    with engine.connect() as c:
        assert telemetry(c,current,source)['processed_objects']==1
    assert take(engine,current,limit=2)==7
    with engine.connect() as c:
        assert telemetry(c,current,source)['processed_percentage']==99.99
    assert take(engine,current,limit=2)==7  # Explicit EOF confirmation.
    with engine.connect() as c:
        result=telemetry(c,current,source)
        assert result['processed_percentage']==100 and result['processed_objects']==3
