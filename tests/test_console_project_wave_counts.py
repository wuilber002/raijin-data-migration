"""Private counters compensate changes and never treat old packets as covered."""
import json
import pytest

from sqlalchemy import delete, event, insert, select, update

import test_maintenance_http  # Initialise isolated application settings.
from app import main, console_project_wave_counts as counts, console_read_models as rm, console_read_facts as facts
from test_console_read_models import engine
from test_console_pipeline_statistics import pipeline_postgres, pricing_postgres

pytestmark = pytest.mark.skip(reason='Private wave counter capture is deferred to UI async phase 2')


def packet(source, state):
    return {'s':source, 't':state, 'panel_version':1,
            **counts.encode('waves', {'source_id':source, 'status':state})}


def cells(connection):
    return {(row.scope_type,row.scope_id,row.dimension):json.loads(row.metrics_json)
        for row in connection.execute(select(rm.cells))}


def test_legacy_replay_status_moves_and_invalid_guard_are_compensated(engine):
    with engine.begin() as connection:
        current=rm.state(connection)
        connection.execute(insert(rm.ledger).values(tenant_id=current['tenant_id'],entity_type='waves',
            entity_id=7,payload_json=rm.dumps({'s':1,'t':'DRAFT','panel_version':1})))
        assert counts.contributions({'s':1,'t':'DRAFT'})=={}
        rm._apply(connection,current,'waves',7,packet(1,'DRAFT'))
        assert cells(connection)=={('source',1,counts.PREFIX+'DRAFT'):{'objects':1}}
        rm._apply(connection,current,'waves',7,packet(1,'RESTORING'))
        assert cells(connection)=={('source',1,counts.PREFIX+'RESTORING'):{'objects':1}}
        rm._apply(connection,current,'waves',7,packet(2,'RESTORING'))
        assert cells(connection)=={('source',2,counts.PREFIX+'RESTORING'):{'objects':1}}
        corrupt=packet(2,'DRAFT');corrupt['t']='RESTORING'
        rm._apply(connection,current,'waves',7,corrupt)
        assert cells(connection)=={('source',2,counts.INVALID):{'objects':1}}
        rm._apply(connection,current,'waves',7,packet(2,'DRAFT'))
        assert cells(connection)=={('source',2,counts.PREFIX+'DRAFT'):{'objects':1}}
        rm._apply(connection,current,'waves',7,packet(2,'bad:state'))
        assert cells(connection)=={('source',2,counts.INVALID):{'objects':1}}
        rm._apply(connection,current,'waves',7,None)
        assert cells(connection)=={}


def test_unknown_or_corrupt_version_is_not_a_valid_count():
    assert counts.encode('objects',{})=={}
    assert counts.contributions({'project_wave_count_version':2})=={('global',0,counts.INVALID):{'objects':1}}
    assert counts.contributions(packet(True,'DRAFT'))=={('global',0,counts.INVALID):{'objects':1}}
    corrupt=packet(1,'DRAFT');corrupt['s']=True
    assert counts.contributions(corrupt)=={('global',0,counts.INVALID):{'objects':1}}
    corrupt=packet(1,'DRAFT');corrupt['t']='RESTORING'
    assert counts.contributions(corrupt)=={('source',1,counts.INVALID):{'objects':1}}


def test_explicit_upgrade_replays_legacy_ledger_through_existing_queue(engine):
    with engine.begin() as connection:
        current=rm.state(connection);tenant=current['tenant_id']
        facts.prepare(connection,tenant,fresh=True)
        connection.execute(insert(rm.ledger).values(tenant_id=tenant,entity_type='waves',entity_id=7,
            payload_json=rm.dumps({'s':1,'t':'DRAFT','panel_version':1})))
        # No active capture namespace: preparation must leave checkpoints alone.
        counts.prepare_upgrade(connection)
        wave=facts.checkpoint.c.entity_type=='waves'
        assert connection.scalar(select(facts.checkpoint.c.done).where(wave)) is True
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(capture_enabled=True))
        counts.prepare_upgrade(connection)
        assert connection.scalar(select(facts.checkpoint.c.done).where(wave)) is False
        statements=[]
        def capture(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
        event.listen(connection,'before_cursor_execute',capture)
        try:
            assert facts.replay(connection,tenant,1)==1
        finally:
            event.remove(connection,'before_cursor_execute',capture)
        assert not any('from waves' in sql for sql in statements)
        assert connection.scalar(select(rm.changes.c.entity_id).where(rm.changes.c.entity_type=='waves'))==7
        assert facts.replay(connection,tenant,1)==0  # Await normal apply/ack.
        rm._apply(connection,current,'waves',7,packet(1,'DRAFT'))
        connection.execute(delete(rm.changes).where(rm.changes.c.entity_type=='waves'))
        assert facts.replay(connection,tenant,1)==1
        assert connection.scalar(select(facts.checkpoint.c.done).where(wave)) is True
        assert cells(connection)=={('source',1,counts.PREFIX+'DRAFT'):{'objects':1}}


def test_real_root_replays_legacy_then_compensates_changes_in_postgres(pipeline_postgres):
    from test_console_read_models import settle
    engine,factory,_project,source_a=pipeline_postgres
    with factory.begin() as session:
        source=main.Source(name='counter-other',s3_bucket='other',aws_region='us-east-1',destination_bucket='other')
        session.add(source);session.flush();source_b=source.id
        wave=main.Wave(source_id=source_a,name='counter-wave',status='DRAFT',max_bytes=1,restore_days=3,restore_tier='BULK')
        session.add(wave);session.flush();wave_id=wave.id
    settle(engine)
    with engine.begin() as connection:
        current=rm.state(connection);tenant=current['tenant_id']
        row=connection.execute(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id==tenant,
            rm.ledger.c.entity_type=='waves',rm.ledger.c.entity_id==wave_id)).scalar_one()
        old=json.loads(row)
        for field in tuple(old):
            if field.startswith('project_wave_count_'):del old[field]
        connection.execute(update(rm.ledger).where(rm.ledger.c.tenant_id==tenant,
            rm.ledger.c.entity_type=='waves',rm.ledger.c.entity_id==wave_id).values(payload_json=rm.dumps(old)))
        connection.execute(delete(rm.cells).where(rm.cells.c.tenant_id==tenant,
            rm.cells.c.dimension.like(counts.PREFIX+'%')))
        counts.prepare_upgrade(connection)
    settle(engine)
    def count(scope, identity, dimension):
        with engine.connect() as connection:
            raw=connection.scalar(select(rm.cells.c.metrics_json).where(rm.cells.c.tenant_id==tenant,
                rm.cells.c.scope_type==scope,rm.cells.c.scope_id==identity,rm.cells.c.dimension==dimension))
            return json.loads(raw)['objects'] if raw else 0
    assert count('source',source_a,counts.PREFIX+'DRAFT')==1
    with engine.begin() as connection:
        connection.execute(update(main.Wave).where(main.Wave.id==wave_id).values(source_id=source_b,status='RESTORING'))
    settle(engine)
    assert count('source',source_a,counts.PREFIX+'DRAFT')==0
    assert count('source',source_b,counts.PREFIX+'RESTORING')==1
    with engine.begin() as connection:connection.execute(delete(main.Wave).where(main.Wave.id==wave_id))
    settle(engine)
    assert count('source',source_b,counts.PREFIX+'RESTORING')==0
