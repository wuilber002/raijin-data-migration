"""A private scan must yield to peers even when timestamps are equal."""
from datetime import datetime, timedelta, timezone
from contextlib import nullcontext
from types import SimpleNamespace
import json
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest
from sqlalchemy import create_engine, event, insert, select, text, update

from app import console_project_summary_pages as pages, console_read_facts as facts
from app import console_read_models as models, console_read_panels as panels
from app import console_project_source_membership_epoch as membership, console_project_source_fields_epoch as fields
from app import console_source_raw_epochs as raw
from test_cost_pricing_reads_postgres import pricing_postgres

pytestmark = pytest.mark.skip(reason='Private source scan scheduling is deferred to UI async phase 2')


@pytest.fixture(autouse=True)
def enable_private_scan(monkeypatch):
    monkeypatch.setenv('RAIJIN_EXPERIMENTAL_PROJECT_SOURCE_SCAN','1')


def test_disabled_scan_cannot_be_enqueued(monkeypatch):
    monkeypatch.delenv('RAIJIN_EXPERIMENTAL_PROJECT_SOURCE_SCAN',raising=False)
    with pytest.raises(pages.FenceUnavailable,match='disabled'):
        pages.enqueue_private_source_scan(None,{},1,requested_version=1)


def test_disabled_scan_is_parked_without_execution(monkeypatch):
    monkeypatch.delenv('RAIJIN_EXPERIMENTAL_PROJECT_SOURCE_SCAN',raising=False)
    engine=create_engine('sqlite+pysqlite:///:memory:');facts.metadata.create_all(engine)
    stamp=datetime(2026,12,15,tzinfo=timezone.utc)
    monkeypatch.setattr(models,'now',lambda:stamp)
    monkeypatch.setattr(facts,'ready',lambda *_:True)
    monkeypatch.setattr(models.membership,'ready',lambda *_:True)
    monkeypatch.setattr(models.observability_navigation,'work_pending',lambda *_:False)
    monkeypatch.setattr(pages,'advance_private_source_scan',lambda *_a,**_k:pytest.fail('Disabled scan ran'))
    with engine.begin() as connection:
        connection.execute(insert(facts.panel_jobs).values(tenant_id='local',family=pages.SOURCE_SCAN_FAMILY,
            scope_id=1,queued_at=stamp,due_at=stamp,attempts=3,error_code='previous',requested_version=1))
        assert panels.tick(connection,{'tenant_id':'local'},5,max_units=1)==1
        job=connection.execute(select(facts.panel_jobs)).mappings().one()
        assert facts.timestamp(job['due_at'])==stamp+timedelta(minutes=5)
        assert job['attempts']==3 and job['error_code']=='previous'
    engine.dispose()


def test_disabling_old_scan_does_not_defer_newer_request(pricing_postgres,monkeypatch):
    monkeypatch.delenv('RAIJIN_EXPERIMENTAL_PROJECT_SOURCE_SCAN',raising=False)
    engine=pricing_postgres;facts.metadata.create_all(engine)
    stamp=datetime(2026,12,15,tzinfo=timezone.utc)
    calls=0
    def clock():
        nonlocal calls
        calls+=1
        if calls==2:
            with engine.begin() as other:
                other.execute(update(facts.panel_jobs).where(facts.panel_jobs.c.scope_id==7).values(requested_version=12))
        return stamp
    monkeypatch.setattr(models,'now',clock)
    monkeypatch.setattr(facts,'ready',lambda *_:True)
    monkeypatch.setattr(models.membership,'ready',lambda *_:True)
    monkeypatch.setattr(models.observability_navigation,'work_pending',lambda *_:False)
    with engine.begin() as connection:
        connection.execute(insert(facts.panel_jobs).values(tenant_id='local',family=pages.SOURCE_SCAN_FAMILY,
            scope_id=7,queued_at=stamp,due_at=stamp,attempts=0,requested_version=10))
    with engine.begin() as connection:
        assert panels.tick(connection,{'tenant_id':'local'},5,max_units=1)==1
    with engine.connect() as connection:
        row=connection.execute(select(facts.panel_jobs)).mappings().one()
        assert row['requested_version']==12 and facts.timestamp(row['due_at'])==stamp


def test_disabled_scan_adds_no_reserved_queue_probe(monkeypatch):
    monkeypatch.delenv('RAIJIN_EXPERIMENTAL_PROJECT_SOURCE_SCAN',raising=False)
    engine=create_engine('sqlite+pysqlite:///:memory:');facts.metadata.create_all(engine)
    stamp=datetime(2026,12,15,tzinfo=timezone.utc)
    monkeypatch.setattr(models,'now',lambda:stamp)
    monkeypatch.setattr(facts,'ready',lambda *_:True)
    monkeypatch.setattr(models.membership,'ready',lambda *_:True)
    monkeypatch.setattr(models.observability_navigation,'work_pending',lambda *_:False)
    monkeypatch.setattr(panels,'_idle_repair',lambda *_:0)
    statements=[]
    def capture(_c,_cur,sql,_params,_ctx,_many):
        if 'from console_read_panel_jobs' in ' '.join(sql.lower().split()):statements.append(sql)
    event.listen(engine,'before_cursor_execute',capture)
    try:
        with engine.begin() as connection:
            assert panels.tick(connection,{'tenant_id':'local'},5,max_units=1)==0
    finally:event.remove(engine,'before_cursor_execute',capture)
    assert len(statements)==1  # existing ordinary due-job selection only
    engine.dispose()


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_enqueue_coalesces_versions_without_clearing_backoff(monkeypatch,request,backend):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    facts.metadata.create_all(engine)
    stamp=datetime(2026,12,15,tzinfo=timezone.utc)
    current={'tenant_id':'local','generation':'a'*32,'capture_enabled':True,'state':'SHADOW'}
    monkeypatch.setattr(raw,'_admitted',lambda *_:None)
    monkeypatch.setattr(models,'now',lambda:stamp)
    monkeypatch.setattr(models,'state',lambda *_:current)
    monkeypatch.setattr(membership,'stamp',lambda *_:{})
    monkeypatch.setattr(fields,'stamp',lambda *_:{})
    with engine.begin() as connection:
        pages.enqueue_private_source_scan(connection,current,7,requested_version=10)
        connection.execute(update(facts.panel_jobs).values(attempts=3,error_code='previous',due_at=stamp+timedelta(minutes=5)))
        pages.enqueue_private_source_scan(connection,current,7,requested_version=4)
        assert connection.scalar(select(facts.panel_jobs.c.requested_version))==10
        pages.enqueue_private_source_scan(connection,current,7,requested_version=12)
        row=connection.execute(select(facts.panel_jobs)).mappings().one()
        assert row['requested_version']==12 and row['attempts']==3 and row['error_code']=='previous'
        assert facts.timestamp(row['due_at'])==stamp+timedelta(minutes=5)
    if backend=='sqlite':engine.dispose()


def test_concurrent_enqueue_keeps_highest_version_and_existing_error(pricing_postgres,monkeypatch):
    engine=pricing_postgres;facts.metadata.create_all(engine)
    stamp=datetime(2026,12,15,tzinfo=timezone.utc)
    current={'tenant_id':'local','generation':'a'*32,'capture_enabled':True,'state':'SHADOW'}
    monkeypatch.setattr(raw,'_admitted',lambda *_:None)
    monkeypatch.setattr(models,'now',lambda:stamp)
    monkeypatch.setattr(models,'state',lambda *_:current)
    monkeypatch.setattr(membership,'stamp',lambda *_:{})
    monkeypatch.setattr(fields,'stamp',lambda *_:{})
    with engine.begin() as connection:
        pages.enqueue_private_source_scan(connection,current,7,requested_version=1)
        connection.execute(update(facts.panel_jobs).values(attempts=3,error_code='previous',due_at=stamp+timedelta(minutes=5)))
    barrier=Barrier(4,timeout=10)
    def worker(versions):
        barrier.wait()
        for version in versions:
            with engine.begin() as connection:
                pages.enqueue_private_source_scan(connection,current,7,requested_version=version)
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(worker,([2,15],[20,3],[7,18],[19,4])))
    with engine.connect() as connection:
        row=connection.execute(select(facts.panel_jobs)).mappings().one()
        assert row['requested_version']==20 and row['attempts']==3 and row['error_code']=='previous'
        assert facts.timestamp(row['due_at'])==stamp+timedelta(minutes=5)


def test_completed_page_does_not_delete_newer_concurrent_request(pricing_postgres,monkeypatch):
    engine=pricing_postgres;facts.metadata.create_all(engine)
    stamp=datetime(2026,12,15,tzinfo=timezone.utc)
    monkeypatch.setattr(models,'now',lambda:stamp)
    monkeypatch.setattr(facts,'ready',lambda *_:True)
    monkeypatch.setattr(models.membership,'ready',lambda *_:True)
    monkeypatch.setattr(models.observability_navigation,'work_pending',lambda *_:False)
    with engine.begin() as connection:
        connection.execute(insert(facts.panel_jobs).values(tenant_id='local',family=pages.SOURCE_SCAN_FAMILY,
            scope_id=7,queued_at=stamp,due_at=stamp,attempts=0,requested_version=10))
    def finish_older_page(_connection,_control,identity,*,requested_version,max_units):
        assert requested_version==10 and identity==7
        # Separate committed transaction represents a newer request arriving
        # after the Root selected version 10, before it acknowledges the job.
        with engine.begin() as other:
            other.execute(update(facts.panel_jobs).where(facts.panel_jobs.c.family==pages.SOURCE_SCAN_FAMILY,
                facts.panel_jobs.c.scope_id==identity).values(requested_version=12))
        return 1,True
    monkeypatch.setattr(pages,'advance_private_source_scan',finish_older_page)
    with engine.begin() as connection:
        assert panels.tick(connection,{'tenant_id':'local'},5,max_units=1)==1
    with engine.connect() as connection:
        assert connection.scalar(select(facts.panel_jobs.c.requested_version))==12


@pytest.mark.parametrize('outcome',['incomplete','exception','projection'])
def test_old_page_does_not_modify_newer_request(pricing_postgres,monkeypatch,outcome):
    engine=pricing_postgres;facts.metadata.create_all(engine)
    stamp=datetime(2026,12,15,tzinfo=timezone.utc)
    monkeypatch.setattr(models,'now',lambda:stamp)
    monkeypatch.setattr(facts,'ready',lambda *_:True)
    monkeypatch.setattr(models.membership,'ready',lambda *_:True)
    monkeypatch.setattr(models.observability_navigation,'work_pending',lambda *_:False)
    with engine.begin() as connection:
        connection.execute(insert(facts.panel_jobs).values(tenant_id='local',family=pages.SOURCE_SCAN_FAMILY,
            scope_id=7,queued_at=stamp,due_at=stamp,attempts=2,error_code='previous',requested_version=10))
    def older_page(_connection,_control,identity,*,requested_version,max_units):
        assert requested_version==10
        with engine.begin() as other:
            other.execute(update(facts.panel_jobs).where(facts.panel_jobs.c.family==pages.SOURCE_SCAN_FAMILY,
                facts.panel_jobs.c.scope_id==identity).values(requested_version=12))
        if outcome=='exception':raise RuntimeError('old failure')
        if outcome=='projection':raise models.ProjectionUnavailable('old failure')
        return 1,False
    monkeypatch.setattr(pages,'advance_private_source_scan',older_page)
    with engine.begin() as connection:
        assert panels.tick(connection,{'tenant_id':'local'},5,max_units=1)==1
    with engine.connect() as connection:
        row=connection.execute(select(facts.panel_jobs)).mappings().one()
        assert (row['requested_version'],row['attempts'],row['error_code'])==(12,2,'previous')
        assert row['due_at']==stamp


def test_current_failure_backs_off_then_retries(pricing_postgres,monkeypatch):
    engine=pricing_postgres;facts.metadata.create_all(engine)
    stamp=datetime(2026,12,15,tzinfo=timezone.utc);clock=[stamp]
    monkeypatch.setattr(models,'now',lambda:clock[0])
    monkeypatch.setattr(facts,'ready',lambda *_:True)
    monkeypatch.setattr(models.membership,'ready',lambda *_:True)
    monkeypatch.setattr(models.observability_navigation,'work_pending',lambda *_:False)
    monkeypatch.setattr(panels,'_idle_repair',lambda *_:0)
    calls=[]
    def scan(*_args,**_kwargs):
        calls.append(1)
        if len(calls)==1:raise RuntimeError('transient failure')
        return 1,True
    monkeypatch.setattr(pages,'advance_private_source_scan',scan)
    with engine.begin() as connection:
        connection.execute(insert(facts.panel_jobs).values(tenant_id='local',family=pages.SOURCE_SCAN_FAMILY,
            scope_id=7,queued_at=stamp,due_at=stamp,attempts=0,requested_version=10))
        assert panels.tick(connection,{'tenant_id':'local'},5,max_units=1)==1
        row=connection.execute(select(facts.panel_jobs)).mappings().one()
        assert (row['attempts'],row['error_code'],row['due_at'])==(1,'RuntimeError',stamp+timedelta(seconds=5))
        assert panels.tick(connection,{'tenant_id':'local'},13,max_units=1)==0
        assert len(calls)==1
        clock[0]+=timedelta(seconds=5)
        assert panels.tick(connection,{'tenant_id':'local'},21,max_units=1)==1
        assert connection.execute(select(facts.panel_jobs)).first() is None
        assert len(calls)==2


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_equal_clock_rotates_bounded_private_jobs(monkeypatch,request,backend):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    facts.metadata.create_all(engine)
    stamp=datetime(2026,12,15,tzinfo=timezone.utc)
    clock=[stamp];monkeypatch.setattr(models,'now',lambda:clock[0])
    monkeypatch.setattr(facts,'ready',lambda *_:True)
    monkeypatch.setattr(models.membership,'ready',lambda *_:True)
    monkeypatch.setattr(models.observability_navigation,'work_pending',lambda *_:False)
    calls=[]
    def scan(_connection,_control,identity,*,requested_version,max_units):
        calls.append((identity,requested_version,max_units));return 1,False
    monkeypatch.setattr(pages,'advance_private_source_scan',scan)
    control={'tenant_id':'local'}
    with engine.begin() as connection:
        connection.execute(insert(facts.panel_jobs),[dict(tenant_id='local',family=pages.SOURCE_SCAN_FAMILY,
            scope_id=identity,queued_at=stamp,due_at=stamp,attempts=0,requested_version=1) for identity in (1,2)])
        for version in (1,2,3,4):
            assert panels.tick(connection,control,version,max_units=1)==1
            clock[0]+=timedelta(microseconds=1)
        assert [call[0] for call in calls]==[1,2,1,2]
        assert all(call[2]==1 for call in calls)
        assert len(connection.execute(select(facts.panel_jobs)).all())==2
    if backend=='sqlite':engine.dispose()


def test_private_page_yields_to_another_family_with_same_timestamp(monkeypatch):
    engine=create_engine('sqlite+pysqlite:///:memory:')
    facts.metadata.create_all(engine);models.snapshots.create(engine)
    stamp=datetime(2026,12,15,tzinfo=timezone.utc)
    clock=[stamp];monkeypatch.setattr(models,'now',lambda:clock[0])
    monkeypatch.setattr(facts,'ready',lambda *_:True)
    monkeypatch.setattr(models.membership,'ready',lambda *_:True)
    monkeypatch.setattr(models.membership,'panel_blocked',lambda *_:False)
    monkeypatch.setattr(models.observability_navigation,'work_pending',lambda *_:False)
    monkeypatch.setattr(pages,'advance_private_source_scan',lambda *_a,**_k:(1,False))
    monkeypatch.setattr(panels,'building',lambda *_a,**_k:nullcontext(SimpleNamespace(session=None)))
    built=[]
    monkeypatch.setattr(panels,'build_payload',lambda _session,family,identity:built.append((family,identity)))
    with engine.begin() as connection:
        connection.execute(insert(facts.panel_jobs),[dict(tenant_id='local',family=family,scope_id=1,
            queued_at=stamp,due_at=stamp,attempts=0,requested_version=1)
            for family in (pages.SOURCE_SCAN_FAMILY,'zz-fair-test')])
        assert panels.tick(connection,{'tenant_id':'local'},1,max_units=1)==1
        clock[0]+=timedelta(microseconds=1)
        assert panels.tick(connection,{'tenant_id':'local'},2,max_units=1)==1
        assert built==[('zz-fair-test',1)]
    engine.dispose()


def test_private_page_waits_for_next_clock_tick_before_repeating(monkeypatch):
    engine=create_engine('sqlite+pysqlite:///:memory:');facts.metadata.create_all(engine)
    stamp=datetime(2026,12,15,tzinfo=timezone.utc);clock=[stamp]
    monkeypatch.setattr(models,'now',lambda:clock[0])
    monkeypatch.setattr(facts,'ready',lambda *_:True)
    monkeypatch.setattr(models.membership,'ready',lambda *_:True)
    monkeypatch.setattr(models.observability_navigation,'work_pending',lambda *_:False)
    monkeypatch.setattr(panels,'_idle_repair',lambda *_:0)
    monkeypatch.setattr(pages,'advance_private_source_scan',lambda *_a,**_k:(1,False))
    with engine.begin() as connection:
        connection.execute(insert(facts.panel_jobs).values(tenant_id='local',family=pages.SOURCE_SCAN_FAMILY,
            scope_id=1,queued_at=stamp,due_at=stamp,attempts=0,requested_version=1))
        assert panels.tick(connection,{'tenant_id':'local'},5,max_units=1)==1
        assert panels.tick(connection,{'tenant_id':'local'},13,max_units=1)==0
        clock[0]+=timedelta(microseconds=1)
        assert panels.tick(connection,{'tenant_id':'local'},21,max_units=1)==1
    engine.dispose()


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_private_job_gets_bounded_turn_under_continuous_panel_arrivals(monkeypatch,request,backend):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    facts.metadata.create_all(engine);models.snapshots.create(engine)
    stamp=datetime(2026,12,15,tzinfo=timezone.utc)
    clock=[stamp];monkeypatch.setattr(models,'now',lambda:clock[0])
    monkeypatch.setattr(facts,'ready',lambda *_:True)
    monkeypatch.setattr(models.membership,'ready',lambda *_:True)
    monkeypatch.setattr(models.membership,'panel_blocked',lambda *_:False)
    monkeypatch.setattr(models.observability_navigation,'work_pending',lambda *_:False)
    turns=[]
    def scan(_connection,_control,identity,*,requested_version,max_units):
        turns.append(('private',identity,max_units));return 1,False
    monkeypatch.setattr(pages,'advance_private_source_scan',scan)
    monkeypatch.setattr(panels,'building',lambda *_a,**_k:nullcontext(SimpleNamespace(session=None)))
    monkeypatch.setattr(panels,'build_payload',lambda _session,family,identity:turns.append((family,identity,1)))
    with engine.begin() as connection:
        connection.execute(insert(facts.panel_jobs).values(tenant_id='local',family=pages.SOURCE_SCAN_FAMILY,
            scope_id=1,queued_at=stamp,due_at=stamp,attempts=0,requested_version=1))
        for version in range(1,17):
            connection.execute(insert(facts.panel_jobs).values(tenant_id='local',family='operations',
                scope_id=version,queued_at=stamp,due_at=stamp,attempts=0,requested_version=version))
            assert panels.tick(connection,{'tenant_id':'local'},version,max_units=1)==1
            clock[0]+=timedelta(microseconds=1)
        assert [turn[0] for turn in turns].count('private')==2
        assert [turn[0] for turn in turns].count('operations')==14
        assert all(turn[2]==1 for turn in turns)
    if backend=='sqlite':engine.dispose()


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_reserved_cost_turn_takes_precedence_over_private_scan(monkeypatch,request,backend):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    facts.metadata.create_all(engine);models.snapshots.create(engine)
    stamp=datetime(2026,12,15,tzinfo=timezone.utc)
    monkeypatch.setattr(models,'now',lambda:stamp)
    monkeypatch.setattr(facts,'ready',lambda *_:True)
    monkeypatch.setattr(models.membership,'ready',lambda *_:True)
    monkeypatch.setattr(models.membership,'panel_blocked',lambda *_:False)
    monkeypatch.setattr(pages,'advance_private_source_scan',lambda *_a,**_k:pytest.fail('Private job preempted cost'))
    monkeypatch.setattr(models.cost_publications,'discard',lambda *_a:None)
    monkeypatch.setattr(panels,'building',lambda *_a,**_k:nullcontext(SimpleNamespace(session=None)))
    built=[]
    monkeypatch.setattr(panels,'build_payload',lambda _session,family,identity:built.append((family,identity)))
    with engine.begin() as connection:
        connection.execute(insert(facts.panel_jobs),[dict(tenant_id='local',family=family,scope_id=1,
            queued_at=stamp,due_at=stamp,attempts=0,requested_version=1)
            for family in (pages.SOURCE_SCAN_FAMILY,'wave-cost')])
        monkeypatch.setattr(models.cost_publications,'select_job',lambda conn,*_a:conn.execute(
            select(facts.panel_jobs).where(facts.panel_jobs.c.family=='wave-cost')).mappings().one())
        assert panels.tick(connection,{'tenant_id':'local'},5,preferred_family='wave-cost',max_units=1)==1
        assert built==[('wave-cost',1)]
    if backend=='sqlite':engine.dispose()


def test_private_due_queue_plan_with_timestamp_ties(pricing_postgres):
    """Inspect physical work; LIMIT alone is not an index-work bound."""
    engine=pricing_postgres;facts.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO console_read_panel_jobs "
            "(tenant_id,family,scope_id,queued_at,due_at,attempts,requested_version) "
            "SELECT 'local',:family,n,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z',0,1 "
            "FROM generate_series(1,5000) n"),{'family':pages.SOURCE_SCAN_FAMILY})
        connection.execute(text("INSERT INTO console_read_panel_jobs "
            "(tenant_id,family,scope_id,queued_at,due_at,attempts,requested_version) "
            "SELECT 'local','operations',n,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z',0,1 "
            "FROM generate_series(1,5000) n"))
        connection.execute(text('ANALYZE console_read_panel_jobs'))
        plan=connection.execute(text("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT * FROM console_read_panel_jobs "
            "WHERE tenant_id='local' AND family=:family AND due_at<='2026-12-15T00:00:00Z' "
            "ORDER BY due_at,queued_at,scope_id LIMIT 1"),{'family':pages.SOURCE_SCAN_FAMILY}).scalar_one()
        def nodes(node):
            yield node
            for child in node.get('Plans',[]):yield from nodes(child)
        rows=[{'type':node['Node Type'],'index':node.get('Index Name'),'rows':node.get('Actual Rows'),
               'removed':node.get('Rows Removed by Filter',0)} for node in nodes(plan[0]['Plan'])]
        print('private_queue_plan='+json.dumps(rows,sort_keys=True))
        assert plan[0]['Plan']['Actual Rows']==1
        alternate=connection.execute(text("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT * FROM console_read_panel_jobs "
            "WHERE tenant_id='local' AND family=:family AND due_at<='2026-12-15T00:00:00Z' "
            "ORDER BY due_at,scope_id LIMIT 1"),{'family':pages.SOURCE_SCAN_FAMILY}).scalar_one()
        alternate_rows=[{'type':node['Node Type'],'index':node.get('Index Name'),'rows':node.get('Actual Rows'),
                         'removed':node.get('Rows Removed by Filter',0)} for node in nodes(alternate[0]['Plan'])]
        print('private_queue_index_order='+json.dumps(alternate_rows,sort_keys=True))
        assert alternate[0]['Plan']['Actual Rows']==1
        assert any(node['index']=='ix_console_panel_jobs_family_due' and node['rows']==1 for node in alternate_rows)
        assert not any(node['type'] in {'Sort','Incremental Sort','Seq Scan'} for node in alternate_rows)
