"""Scoped publication/priority without inventories or synthetic benchmarks."""
import json
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine, event, select, text

from app import console_read_models as rm, console_read_scope as scope
from app import console_executive_readiness as ready, console_inventory_generations as inventory
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.fixture(params=['sqlite','postgresql'])
def catalog(request,monkeypatch):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if request.param=='sqlite'
        else request.getfixturevalue('pricing_postgres'))
    current = dict(tenant_id='test', generation='a'*32, version=1)
    with engine.begin() as c:
        rm.snapshots.create(c)
        rm.changes.create(c)
        scope.metadata.create_all(c)
        c.execute(text('CREATE TABLE migration_projects (id INTEGER PRIMARY KEY,name TEXT)'))
        c.execute(text("CREATE TABLE sources (id INTEGER PRIMARY KEY,migration_project_id INTEGER,"
            "status TEXT DEFAULT 'DISCOVERED',discovery_completed_at TEXT DEFAULT '2026-12-08T00:00:00Z')"))
        inventory.heads.create(c)
        c.execute(text("INSERT INTO migration_projects VALUES (7,'one'),(8,'two'),(9,'empty')"))
        c.execute(text('INSERT INTO sources (id,migration_project_id) VALUES (17,7),(18,8),(19,8),(20,8)'))
    monkeypatch.setattr(rm.scopes, 'covers_project', lambda *_a: True)
    monkeypatch.setattr(rm, '_notify_publication', lambda *_a: None)
    yield engine, current
    engine.dispose()


def test_native_source_change_only_composes_its_project_and_reads_its_points(catalog):
    engine,current=catalog
    def contract(project, rows):
        assert all(row['source']['id']==17 for row in rows)
        return dict(sources=[])
    with engine.begin() as c:
        for source in (17,18):
            c.execute(rm.snapshots.insert().values(tenant_id='test',scope_type='source',scope_id=source,
                contract_version=rm.CONTRACT_VERSION,generation=current['generation'],version=1,
                # An unrelated corrupt/huge payload must never be deserialized.
                payload_json=json.dumps({'source':{'id':17}}) if source==17 else 'not-json',computed_at=rm.now()))
        with patch.object(rm,'executive_contract',side_effect=contract) as build:
            rm._publish_projects(c,current,{('source',17)},2)
        assert [call.args[0]['id'] for call in build.call_args_list]==[7]
        assert list(c.scalars(select(rm.snapshots.c.scope_id).where(rm.snapshots.c.scope_type=='executive')))==[7]


def test_force_seeds_missing_points_but_never_recomposes_unrelated_existing_project(catalog):
    engine,current=catalog
    with engine.begin() as c, patch.object(rm,'executive_contract',side_effect=lambda *_a:dict(sources=[])) as build:
        rm._publish_projects(c,current,set(),1,force=True)
        assert {call.args[0]['id'] for call in build.call_args_list}=={7,8,9}
        build.reset_mock()
        rm._publish_projects(c,current,{('source',17)},2,force=True)
        assert [call.args[0]['id'] for call in build.call_args_list]==[7]
        build.reset_mock()
        rm._publish_projects(c,current,set(),3,force=True)
        build.assert_not_called()


def test_membership_move_refreshes_both_explicit_old_owner_and_current_source_owner(catalog):
    engine,current=catalog
    with engine.begin() as c, patch.object(rm,'executive_contract',side_effect=lambda *_a:dict(sources=[])) as build:
        c.execute(text('UPDATE sources SET migration_project_id=8 WHERE id=17'))
        rm._publish_projects(c,current,{('source',17),('project',7)},2)
        assert {call.args[0]['id'] for call in build.call_args_list}=={7,8}


def test_nonexecutive_counter_work_does_not_compose_projects(catalog):
    engine,current=catalog
    statements=[]
    def observe(_conn,_cursor,statement,_parameters,_context,_many):statements.append(statement)
    event.listen(engine,'before_cursor_execute',observe)
    try:
        with engine.begin() as c, patch.object(rm,'executive_contract') as build:
            rm._publish_projects(c,current,{('wave',110),('batch-result',23)},2)
            build.assert_not_called()
            assert not statements
    finally:event.remove(engine,'before_cursor_execute',observe)


def test_mixed_executive_and_unrelated_changes_still_compose_source_project(catalog):
    engine,current=catalog
    with engine.begin() as c, patch.object(rm,'executive_contract',side_effect=lambda *_a:dict(sources=[])) as build:
        rm._publish_projects(c,current,{('wave',110),('source',17)},2)
        assert [call.args[0]['id'] for call in build.call_args_list]==[7]


def test_membership_query_limits_scope_and_skips_unowned_sources(catalog):
    engine,current=catalog
    statements=[]
    def observe(_conn,_cursor,statement,_parameters,_context,_many):statements.append(statement)
    with engine.begin() as c:
        c.execute(text('INSERT INTO sources (id,migration_project_id) VALUES (21,NULL)'))
        event.listen(engine,'before_cursor_execute',observe)
        try:
            with patch.object(rm,'executive_contract',side_effect=lambda *_a:dict(sources=[])) as build:
                rm._publish_projects(c,current,{('source',17),('source',21),('source',999)},2)
                assert [call.args[0]['id'] for call in build.call_args_list]==[7]
                membership=[sql for sql in statements if sql.startswith('SELECT id,migration_project_id FROM sources')]
                assert len(membership)==1 and 'WHERE migration_project_id IN' in membership[0]
            statements.clear()
            with patch.object(rm,'executive_contract') as build:
                rm._publish_projects(c,current,{('source',21),('source',999)},2)
                build.assert_not_called()
        finally:event.remove(engine,'before_cursor_execute',observe)


def test_ready_source_rotation_skips_idle_but_keeps_changes_coalesced_into_bootstrap(catalog,monkeypatch):
    engine,current=catalog
    monkeypatch.setattr(rm.capture_namespace,'input_tenants',lambda _c:['test'])
    with engine.begin() as c:
        for identity in (17,18,19,20):
            c.execute(scope.cursors.insert().values(tenant_id='test',entity_type=ready.KIND,owner_id=identity,
                cursor_key='{}',cursor_id=0,done=True))
        for identity,source,bootstrap in ((1,18,True),(2,19,False),(3,20,False)):
            c.execute(rm.changes.insert().values(tenant_id='test',entity_type='objects',entity_id=identity,
                source_id=source,bootstrap=bootstrap,queued_at=rm.now(),changed_at=rm.now()))
        assert [ready._completed_turn(c,current) for _ in range(4)]==[18,19,20,18]
        assert ready._completed_turn(c,current,excluded=(18,19,20)) is None


def test_completed_rotation_progresses_through_bounded_idle_pages_and_rolls_back(catalog, monkeypatch):
    engine, current = catalog
    monkeypatch.setattr(rm.capture_namespace, 'input_tenants', lambda _c: ['test'])
    monkeypatch.setattr(ready, 'COMPLETED_SOURCE_PROBES', 3)
    with engine.begin() as c:
        c.execute(text('INSERT INTO sources (id,migration_project_id) VALUES (21,8),(22,8),(23,8)'))
        for identity in range(17, 24):
            c.execute(scope.cursors.insert().values(tenant_id='test',entity_type=ready.KIND,
                owner_id=identity,cursor_key='{}',cursor_id=0,done=True))
        # A reparented object must still wake the old source.
        c.execute(rm.changes.insert().values(tenant_id='test',entity_type='objects',entity_id=9,
            source_id=99,previous_source_id=23,bootstrap=True,queued_at=rm.now(),changed_at=rm.now()))
    with engine.connect() as c:
        transaction = c.begin()
        assert ready._completed_turn(c,current) is None
        assert c.scalar(select(scope.cursors.c.cursor_id).where(*ready._key(current,0,ready.ROTATION))) == 19
        transaction.rollback()
    # Each opportunity commits independently, as in Root worker turns.
    # Wrap through idle pages and eventually select 23 on both passes.
    for expected in (None, None, 23, None, None, 23):
        with engine.begin() as c:
            assert ready._completed_turn(c,current) == expected


def test_completed_rotation_checks_both_capture_namespaces_and_source_metadata(catalog, monkeypatch):
    engine, current = catalog
    monkeypatch.setattr(rm.capture_namespace, 'input_tenants', lambda _c: ['canonical', 'test'])
    with engine.begin() as c:
        for identity in (17, 18, 19, 20):
            c.execute(scope.cursors.insert().values(tenant_id='test',entity_type=ready.KIND,
                owner_id=identity,cursor_key='{}',cursor_id=0,done=True))
        c.execute(rm.changes.insert(), [
            dict(tenant_id='canonical',entity_type='sources',entity_id=18,source_id=None,
                 bootstrap=True,queued_at=rm.now(),changed_at=rm.now()),
            dict(tenant_id='test',entity_type='objects',entity_id=200,source_id=20,
                 bootstrap=False,queued_at=rm.now(),changed_at=rm.now()),
            dict(tenant_id='unrelated',entity_type='objects',entity_id=100,source_id=17,
                 bootstrap=False,queued_at=rm.now(),changed_at=rm.now()),
        ])
        assert [ready._completed_turn(c,current) for _ in range(3)] == [18, 20, 18]


def test_progress_does_not_break_legacy_coverage_or_advance_on_empty_unapplied_page(catalog):
    engine,current=catalog
    source=dict(id=17,status='DISCOVERED',discovery_generation=1,discovery_requested_at=None,
        discovery_completed_at='2026-12-08T00:00:00Z')
    with engine.begin() as c:
        c.execute(scope.cursors.insert().values(tenant_id='test',entity_type=ready.KIND,owner_id=17,
            cursor_key=json.dumps(dict(generation=current['generation'],token=inventory.completion(source),key='secret-key')),
            cursor_id=5,done=False))
        page=dict(source=source,rows=[dict(id=6,object_key='next-secret')],eof=False)
        ready.acknowledge(c,current,page,[])
        row=c.execute(select(scope.cursors).where(scope.cursors.c.entity_type==ready.KIND)).mappings().one()
        assert 'progress_at' not in json.loads(row['cursor_key'])
        ready.acknowledge(c,current,page,[('objects',6)])
        row=c.execute(select(scope.cursors).where(scope.cursors.c.entity_type==ready.KIND)).mappings().one()
        progress=c.execute(select(scope.cursors).where(scope.cursors.c.entity_type==ready.PROGRESS)).mappings().one()
        assert ready._matches(current,row,source)
        assert set(json.loads(row['cursor_key']))=={'generation','token','key'}
        state=ready.preparation(dict(current,state='BUILDING',baseline_complete=False),source,None,row,progress)
        assert state['phase']=='ENUMERATING' and state['checkpoint_id']==6 and state['last_progress_at']
        assert 'secret' not in json.dumps(state)


def test_progress_and_input_checkpoint_roll_back_with_failed_unit(catalog):
    engine,current=catalog
    source=dict(id=17,status='DISCOVERED',discovery_generation=1,discovery_requested_at=None,
        discovery_completed_at='2026-12-08T00:00:00Z')
    with engine.begin() as c:
        c.execute(scope.cursors.insert().values(tenant_id='test',entity_type=ready.KIND,owner_id=17,
            cursor_key=json.dumps(dict(generation=current['generation'],token=inventory.completion(source),key='old')),
            cursor_id=5,done=False))
    with pytest.raises(RuntimeError),engine.begin() as c:
        ready.acknowledge(c,current,dict(source=source,rows=[dict(id=6,object_key='next')],eof=True),[('objects',6)])
        raise RuntimeError('Failed unit')
    with engine.connect() as c:
        rows=list(c.execute(select(scope.cursors)).mappings())
        assert len(rows)==1 and rows[0]['cursor_id']==5 and not rows[0]['done']


@pytest.mark.parametrize('data',[
    {},{'generation':'old','token':'token','progress_at':'2026-12-08T00:00:00+00:00'},
    {'generation':'a'*32,'token':'other-discovery','progress_at':'2026-12-08T00:00:00+00:00'},
    {'generation':'a'*32,'token':'token','progress_at':'2026-12-08T00:00:00'},
])
def test_unknown_old_or_unzoned_progress_is_not_invented(data):
    assert ready._progress_clock(dict(generation='a'*32),dict(cursor_key=json.dumps(data)),'token') is None
