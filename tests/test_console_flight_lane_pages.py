"""Paid physical pages retain orphans and resolve only bounded applied PKs."""
from copy import deepcopy
from datetime import timedelta
import json
import time

import pytest
from sqlalchemy import delete, event, select, text, update

from app import console_read_models as rm, console_read_panels as panels, console_report_records as records
from app import console_flight_lane_inputs as lane, console_flight_lane_windows as windows
from test_console_flight_lane_inputs import selector_model, counters, packet, AT
from test_console_flight_lane_windows import queue, obj
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_console_read_models import settle
from app import main


@pytest.fixture
def paged_model(selector_model):
    engine=selector_model
    with engine.begin() as connection:
        records.metadata.create_all(connection)
        segments={}
        # ID order is intentionally different from date order; ties need IDs.
        for identity,offset,queue_id in ((1,2,1),(2,0,1),(3,0,99),(4,1,2),(5,2,3)):
            value=packet(queue=queue_id,stamp=AT+timedelta(seconds=offset))
            fields=dict(worker_slot=None,started_at=value['completion_input']['started_at'],completed_at=None,
                bytes_transferred=10,object_count=100,entry_reason='a'*2048,exit_reason=None,
                nearest_expiry_at=AT+timedelta(days=3))
            value.update(records.encode(lane.KIND,fields))
            segments[lane.KIND,identity]=value
        records.sync(connection,'selector',segments)
        lane.sync(connection,rm.state(connection),segments)
        for (kind,identity),value in segments.items():
            connection.execute(rm.ledger.insert().values(tenant_id='selector',entity_type=kind,entity_id=identity,
                payload_json=rm.dumps(records.ledger_payload(value))))
        counters(connection,2,5,5)
        dependencies={('transfer_queue_items',1):queue(object_id=1),
            ('transfer_queue_items',2):queue(object_id=2),('transfer_queue_items',3):queue(object_id=3),
            ('objects',1):obj(elapsed=3.25),('objects',2):obj(elapsed=0)}
        # Cross-owner links, and absent object3. Owner equality is not a SQL join.
        for (kind,identity),value in dependencies.items():
            item=value['completion_input']
            connection.execute(rm.ledger.insert().values(tenant_id='selector',entity_type=kind,entity_id=identity,
                payload_json=rm.dumps(dict(value,s=item['source_id'],w=item['wave_id'],
                    unrelated_body='must not reach the compositor'))))
    return engine


def page(engine,*,cursor=None,limit=lane.MAX_PAGE,wave=2):
    queries=[]
    with engine.begin() as connection:
        if connection.dialect.name=='postgresql':connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        def guard(_c,_cursor,sql,parameters,*_args):
            sql=' '.join(sql.lower().split());queries.append(sql)
            assert not sql.startswith(('insert ','update ','delete ','create ','alter '))
            assert not any(word in sql for word in ('count(', 'sum(', 'group by'))
            assert not any('from '+name+' ' in sql or 'join '+name+' ' in sql
                for name in ('objects','transfer_queue_items','transfer_lane_segments'))
            if ' offset ' in sql:assert connection.dialect.name=='sqlite' and parameters[-1]==0
            if 'from console_report_records ' in sql:
                assert 'order by' in sql and 'limit' in sql and 'wave_id =' in sql
                if cursor is not None:assert 'order_at,' in sql and ') > (' in sql
            if 'from console_read_contributions ' in sql:assert 'substr(' in sql and 'entity_id' in sql
        event.listen(connection,'before_cursor_execute',guard)
        try:
            with panels.building(connection,'selector') as view:
                value=lane.segment_page(view,wave,cursor=cursor,limit=limit)
        finally:event.remove(connection,'before_cursor_execute',guard)
    return value,queries


@pytest.mark.parametrize('size',[1,2,8])
def test_same_point_pages_use_time_id_preserve_orphans_and_explicit_outer_absence(paged_model,size):
    engine=paged_model;cursor=None;identities=[];units=0
    while True:
        value,queries=page(engine,cursor=cursor,limit=size)
        units+=1
        assert value['total_segments']==5 and len(value['items'])<=size
        assert all(set(v)=={'completion_input_version','completion_input'} for d in ('queues','objects')
            for v in value[d].values() if v is not None)
        assert len([q for q in queries if 'from console_report_records ' in q])==1
        assert len([q for q in queries if 'from console_read_contributions ' in q])<=4
        identities.extend(item['id'] for item in value['items'])
        if 99 in value['queues']:assert value['queues'][99] is None
        if 3 in value['objects']:assert value['objects'][3] is None
        # Persist/reload the cursor between independently admitted units.
        cursor=json.loads(json.dumps(value['cursor']))
        if value['done']:break
        assert units<7
    assert identities==[2,3,4,1,5] and cursor['consumed']==5


@pytest.mark.parametrize('damage',['missing-record','missing-segment','future','date','bytes','packet','oversized','expiry'])
def test_missing_or_incompatible_history_is_not_a_successful_empty_or_partial_page(paged_model,damage):
    engine=paged_model
    with engine.begin() as connection:
        key=(records.records.c.entity_type==lane.KIND,records.records.c.entity_id==1)
        if damage=='missing-record':connection.execute(delete(records.records).where(*key))
        elif damage=='expiry':
            raw=json.loads(connection.scalar(select(records.records.c.payload_json).where(*key)))
            raw['fields']['nearest_expiry_at']='invalid'
            connection.execute(update(records.records).where(*key).values(payload_json=rm.dumps(raw)))
        else:
            key=(rm.ledger.c.entity_type==lane.KIND,rm.ledger.c.entity_id==1)
            if damage=='missing-segment':connection.execute(delete(rm.ledger).where(*key))
            elif damage=='oversized':connection.execute(update(rm.ledger).where(*key).values(payload_json=' '*65537))
            else:
                raw=json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(*key)))
                if damage=='future':raw['board_lane_version']=99
                elif damage=='date':raw['completion_input']['started_at']=(AT+timedelta(seconds=3)).isoformat()
                elif damage=='bytes':raw['completion_input']['bytes_transferred']=11
                elif damage=='packet':raw['completion_input_version']=False
                connection.execute(update(rm.ledger).where(*key).values(payload_json=rm.dumps(raw)))
    with pytest.raises(rm.ProjectionUnavailable):page(engine)


def test_cursor_cannot_cross_namespace_generation_wave_or_skip_empty_prefix(paged_model):
    engine=paged_model
    first,_queries=page(engine,limit=1);cursor=first['cursor'];before=deepcopy(cursor)
    for key,value in (('protocol',True),('tenant','foreign'),('generation','b'*32),('wave_id',3),
            ('consumed',True),('consumed',0),('after',dict(id=True,at=AT.isoformat()))):
        invalid=dict(cursor,**{key:value})
        with pytest.raises(ValueError):page(engine,cursor=invalid)
    with pytest.raises(rm.ProjectionUnavailable):page(engine,cursor=dict(cursor,consumed=4))
    for limit in (True,0,9):
        with pytest.raises(ValueError):page(engine,limit=limit)
    assert cursor==before
    with engine.begin() as connection:
        with panels.building(connection,'selector') as view:
            view.deadline=time.monotonic()-1
            with pytest.raises(rm.ProjectionUnavailable):lane.segment_page(view,2)


def test_page_and_kernel_keep_every_attempt_but_count_each_positive_queue_once(paged_model):
    value,_queries=page(paged_model)
    waves={2:dict(source_id=1,transfer_completed_at=None,first_segment=(AT,2))}
    result=windows.intervals(value['items'],waves=waves,queues=value['queues'],objects=value['objects'],
        positive_ids={1:1,2:4,3:5},now=AT+timedelta(seconds=10))
    assert len(result)==4  # One orphan paid/read, but not part of the INNER JOIN.
    result.sort(key=windows.order_key)
    unit=windows.advance(windows.empty(),result)
    closed=unit['windows']+windows.seal(unit['checkpoint'])['windows']
    assert len(closed)==1 and closed[0]['segment_count']==4
    assert closed[0]['bytes_transferred']==30 and closed[0]['object_count']==3


def test_postgres_page_seek_is_bounded_amid_twenty_thousand_ties_and_foreign_rows(pricing_postgres,record_testsuite_property):
    engine=pricing_postgres
    with engine.begin() as connection:
        records.metadata.create_all(connection)
        connection.execute(text('''INSERT INTO console_report_records
            (tenant_id,entity_type,entity_id,wave_id,order_at,payload_json)
            SELECT 'selector','transfer_lane_segments',n,2,TIMESTAMPTZ '2026-10-01 00:00:00+00','{}'
            FROM generate_series(1,20000) n'''))
        connection.execute(text('''INSERT INTO console_report_records
            (tenant_id,entity_type,entity_id,wave_id,order_at,payload_json)
            SELECT 'selector','transfer_lane_segments',20000+n,3,TIMESTAMPTZ '2026-10-01 00:00:00+00','{}'
            FROM generate_series(1,20000) n'''))
        connection.exec_driver_sql('ANALYZE console_report_records')
        from sqlalchemy import func,tuple_
        t=records.records
        query=select(t.c.entity_id,t.c.wave_id,t.c.order_at,func.substr(t.c.payload_json,1,records.MAX_PACKET+1)).where(
            t.c.tenant_id=='selector',t.c.entity_type==lane.KIND,t.c.wave_id==2,
            tuple_(t.c.order_at,t.c.entity_id)>tuple_(AT.replace(hour=0,minute=0,second=0,microsecond=0),19000))\
            .order_by(t.c.order_at,t.c.entity_id).limit(lane.MAX_PAGE)
        sql=str(query.compile(dialect=connection.dialect,compile_kwargs={'literal_binds':True}))
        plan=connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql).scalar_one()[0]['Plan']
        def nodes(node):
            yield node
            for child in node.get('Plans',[]):yield from nodes(child)
        assert any(n.get('Index Name')=='ix_console_report_records_wave_time' for n in nodes(plan)),json.dumps(plan)
        assert not any(n['Node Type'] in ('Seq Scan','Sort','Incremental Sort') or n.get('Rows Removed by Filter',0) for n in nodes(plan))
        assert sum(plan.get(key,0) for key in ('Shared Hit Blocks','Shared Read Blocks'))<64
        record_testsuite_property('flight_lane_page',json.dumps(plan,sort_keys=True))


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_actual_root_packets_feed_the_page_and_exact_original_phase(request,backend,monkeypatch):
    engine,factory,project,source=request.getfixturevalue(backend)
    with factory() as session:
        wave=main.Wave(source_id=source,name='real-paged-lane',planner_mode='DYNAMIC',status='TRANSFERRING',
            max_bytes=10,restore_days=3,restore_tier='BULK')
        session.add(wave);session.flush()
        item=main.ObjectRecord(source_id=source,wave_id=wave.id,object_key='real-paged',size_bytes=10,
            state='RESTORED',restored_at=AT,transfer_started_at=AT,transfer_elapsed_seconds=3.25)
        session.add(item);session.flush()
        queued=main.TransferQueueItem(source_id=source,wave_id=wave.id,object_id=item.id,size_bytes=10,state='TRANSFERRED')
        session.add(queued);session.flush()
        segments=[main.TransferLaneSegment(source_id=source,wave_id=wave.id,queue_item_id=queued.id,
            started_at=AT+timedelta(seconds=n),completed_at=AT if n==0 else None,
            bytes_transferred=10 if n==0 else 0,nearest_expiry_at=AT+timedelta(days=3)) for n in range(2)]
        session.add_all(segments);session.commit();wave_id=wave.id;queue_id=queued.id
    settle(engine)
    with engine.begin() as connection:
        if connection.dialect.name=='postgresql':connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        with panels.building(connection,rm.state(connection)['tenant_id']) as view:
            value=lane.segment_page(view,wave_id)
            head=lane.head(view,wave_id,queue_id)
    assert value['total_segments']==2 and value['done'] is True
    assert value['items'][0]['id']==head['id']
    cohort={wave_id:dict(source_id=source,transfer_completed_at=None,
        first_segment=(value['items'][0]['started_at'],value['items'][0]['id']))}
    resolved=windows.intervals(value['items'],waves=cohort,queues=value['queues'],objects=value['objects'],
        positive_ids={queue_id:head['id']},now=AT+timedelta(seconds=10))
    resolved.sort(key=windows.order_key)
    unit=windows.advance(windows.empty(),resolved)
    merged=unit['windows']+windows.seal(unit['checkpoint'])['windows']
    assert len(merged)==1 and merged[0]['segment_count']==2 and merged[0]['bytes_transferred']==10
    monkeypatch.setattr(main,'utcnow',lambda:AT+timedelta(seconds=10))
    with factory() as session:
        original=main.flight_board(source_id=None,run_id=None,project_id=project,session=session)
    expected=[p for p in original['transfer_lane']['phases'] if not p['planned']]
    if engine.dialect.name=='sqlite':
        expected=[dict(p,nearest_expiry_at=p['nearest_expiry_at'].replace(tzinfo=AT.tzinfo)) for p in expected]
    assert [windows.phase(window,{wave_id:'real-paged-lane'}) for window in merged]==expected
