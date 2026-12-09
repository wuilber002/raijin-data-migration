"""Persistent equal turns, bounded work and unchanged coverage checkpoints."""
import json

import pytest
from sqlalchemy import create_engine,select,text

from app import console_executive_readiness as ready,console_inventory_generations as inv
from app import console_read_models as rm,console_read_scope as scope
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.fixture(params=['sqlite','postgresql'])
def rotation_db(request,monkeypatch):
    db=(create_engine('sqlite+pysqlite:///:memory:') if request.param=='sqlite'
        else request.getfixturevalue('pricing_postgres'))
    current=dict(tenant_id='rr',generation='a'*32,version=1,state='BUILDING',capture_enabled=True,baseline_complete=False)
    with db.begin() as c:
        scope.metadata.create_all(c);inv.metadata.create_all(c);rm.changes.create(c)
        c.execute(text('CREATE TABLE sources (id INTEGER PRIMARY KEY,name TEXT,migration_project_id INTEGER,'
            'status TEXT,discovery_generation BIGINT,discovery_requested_at TEXT,discovery_completed_at TEXT,'
            'discovery_objects_inserted BIGINT)'))
        c.execute(text('CREATE TABLE objects (id BIGINT PRIMARY KEY,source_id BIGINT,object_key TEXT,is_current_revision BOOLEAN DEFAULT TRUE)'))
        c.execute(text('CREATE INDEX rr_source_objects ON objects(source_id,object_key,id)'))
    monkeypatch.setattr(ready,'enabled',lambda *_a:True)
    monkeypatch.setattr(rm.capture_namespace,'input_tenants',lambda _current:['rr'])
    monkeypatch.setattr(rm.transfer_evidence,'ready',lambda *_a:True)
    yield db,current
    db.dispose()


def seed(c,current,identity,*,count=4,hint=0,done=None,status='DISCOVERED',paused=False):
    source=dict(id=identity,name='source-'+str(identity),migration_project_id=1,status=status,
        discovery_generation=1,discovery_requested_at=None,discovery_completed_at='2026-12-08T00:00:00+00:00',
        discovery_objects_inserted=hint)
    c.execute(text('INSERT INTO sources VALUES(:id,:name,:migration_project_id,:status,:discovery_generation,'
        ':discovery_requested_at,:discovery_completed_at,:discovery_objects_inserted)'),source)
    inv.observe_source(c,current['tenant_id'],source)
    if paused:
        c.execute(inv.heads.update().where(inv.heads.c.source_id==identity).values(paused=True))
    if done is not None:
        c.execute(scope.cursors.insert().values(tenant_id='rr',entity_type=ready.KIND,owner_id=identity,
            cursor_id=0,done=done,cursor_key=json.dumps(dict(generation=current['generation'],
                token=inv.completion(source),key=None))))
    for i in range(count):
        c.execute(text('INSERT INTO objects (id,source_id,object_key) VALUES(:id,:s,:key)'),dict(id=identity*1000+i, s=identity,key=f'{i:04}'))
    return source


def take(db,current,limit=1):
    with db.begin() as c:
        page=ready.page(c,current,limit)
        assert len(page['work'])+page['overhead']<=limit
        ready.acknowledge(c,current,page,[(r['entity_type'],r['entity_id']) for r in page['work']])
        return page['source']['id'] if page['source'] else None


def test_equal_turns_ignore_sizes_and_completed_sources_leave_the_ring(rotation_db):
    db,current=rotation_db
    with db.begin() as c:
        seed(c,current,1,count=8,hint=20_000_000)
        seed(c,current,2,count=1,hint=0)
        seed(c,current,3,count=3,hint=14_466)
    seen=[take(db,current) for _ in range(12)]
    assert seen[:6]==[1,2,3,1,2,3]
    assert seen[6:10]==[1,3,1,3]
    assert seen[10:]==[1,1]
    assert current['version']==1,'Fairness must not depend on global version ticks'


def test_existing_rotation_and_partial_checkpoints_resume_across_transactions(rotation_db):
    db,current=rotation_db
    with db.begin() as c:
        for identity in (4,21,34):seed(c,current,identity,done=False)
        ready._rotation(c,current,ready.SCAN_ROTATION,21)
        key=json.dumps(dict(generation=current['generation'],token=inv.completion(
            dict(status='DISCOVERED',discovery_generation=1,discovery_requested_at=None,
                discovery_completed_at='2026-12-08T00:00:00+00:00')),key='0000'))
        c.execute(scope.cursors.update().where(scope.cursors.c.entity_type==ready.KIND,
            scope.cursors.c.owner_id==4).values(cursor_key=key,cursor_id=4000))
    assert take(db,current)==34
    assert take(db,current)==4
    assert take(db,current)==21
    with db.connect() as c:
        row=c.execute(select(scope.cursors).where(scope.cursors.c.entity_type==ready.KIND,
            scope.cursors.c.owner_id==4)).mappings().one()
        assert row['cursor_id']==4001 and json.loads(row['cursor_key'])['key']=='0001'


def test_failures_pauses_and_completed_sources_do_not_take_initial_slots(rotation_db):
    db,current=rotation_db
    with db.begin() as c:
        seed(c,current,1,status='DISCOVERY_FAILED')
        seed(c,current,2,paused=True)
        seed(c,current,3,done=True)
        seed(c,current,4,count=10)
    assert [take(db,current) for _ in range(3)]==[4,4,4]
    with db.begin() as c:
        assert c.scalar(select(scope.cursors.c.owner_id).where(scope.cursors.c.entity_type==ready.TURN,
            scope.cursors.c.owner_id.in_((1,2,3)))) is None
        c.execute(inv.heads.update().where(inv.heads.c.source_id==2).values(paused=False))
    assert take(db,current)==2,'Resuming the source rejoins the ring, without restarting others'


def test_zero_budget_does_not_rotate_or_fabricate_admission(rotation_db):
    db,current=rotation_db
    with db.begin() as c:
        seed(c,current,1)
        assert not ready.page(c,current,0)['work']
        assert c.execute(select(scope.cursors)).first() is None
        assert ready.advance_inventory(c,current,0)==dict(processed=0,touched=set())
        assert c.execute(select(scope.cursors)).first() is None


def test_rollback_restores_rotation_turn_clock_and_input_cursor(rotation_db):
    db,current=rotation_db
    with db.begin() as c:seed(c,current,1)
    with pytest.raises(RuntimeError),db.begin() as c:
        page=ready.page(c,current,1)
        ready.acknowledge(c,current,page,[('objects',1000)])
        raise RuntimeError('unit failed')
    with db.connect() as c:
        assert c.execute(select(scope.cursors)).first() is None
    assert take(db,current)==1


def test_admission_clock_does_not_fabricate_progress_and_rejects_old_generation(rotation_db,monkeypatch):
    db,current=rotation_db
    with db.begin() as c:source=seed(c,current,1,count=10)
    monkeypatch.setattr(ready,'_clock',lambda:'2026-12-08T12:00:00+00:00')
    assert take(db,current)==1
    monkeypatch.setattr(ready,'_clock',lambda:'2026-12-08T12:01:00+00:00')
    with db.begin() as c:
        ready.page(c,current,1)  # Admitted, but no applied prefix was acknowledged.
    with db.connect() as c:
        rows={r['entity_type']:r for r in c.execute(select(scope.cursors).where(
            scope.cursors.c.owner_id==1)).mappings()}
        progress=ready.preparation(current,source,None,rows[ready.KIND],rows[ready.PROGRESS],rows[ready.TURN])
        assert progress['last_turn_at']=='2026-12-08T12:01:00+00:00'
        assert progress['last_progress_at']=='2026-12-08T12:00:00+00:00'
        assert progress['checkpoint_id']==1000
        stale=ready.preparation(dict(current,generation='b'*32),source,None,rows[ready.KIND],
            rows[ready.PROGRESS],rows[ready.TURN])
        assert stale['last_turn_at'] is None and stale['last_progress_at'] is None


def test_new_and_removed_sources_rejoin_on_wrap_without_restarting_existing_work(rotation_db):
    db,current=rotation_db
    with db.begin() as c:
        for identity in (4,21,34):seed(c,current,identity,count=10)
    assert take(db,current)==4
    with db.begin() as c:
        c.execute(text('DELETE FROM sources WHERE id=21'))
        seed(c,current,2,count=10)
    assert [take(db,current) for _ in range(3)]==[34,2,4]
    with db.connect() as c:
        assert c.scalar(select(scope.cursors.c.cursor_id).where(scope.cursors.c.entity_type==ready.KIND,
            scope.cursors.c.owner_id==4))==4001


def test_continuous_deltas_cannot_starve_scans_and_scans_cannot_starve_deltas(rotation_db):
    db,current=rotation_db
    with db.begin() as c:
        seed(c,current,1,count=20)
        seed(c,current,2,done=True)
        c.execute(rm.changes.insert().values(tenant_id='rr',entity_type='objects',entity_id=2000,source_id=2,
            bootstrap=False,queued_at=rm.now(),changed_at=rm.now()))
    visits=[]
    for _ in range(8):
        with db.begin() as c:
            page=ready.page(c,current,1)
            visits.append(page['source']['id'] if page['source'] else page['selected'][0]['source_id'])
            ready.acknowledge(c,current,page,[(r['entity_type'],r['entity_id']) for r in page['work']])
    assert visits==[2,1]*4


def test_completed_initial_work_donates_all_slots_to_pending_deltas(rotation_db):
    db,current=rotation_db
    with db.begin() as c:
        seed(c,current,1,done=True)
        c.execute(rm.changes.insert().values(tenant_id='rr',entity_type='objects',entity_id=1000,source_id=1,
            bootstrap=False,queued_at=rm.now(),changed_at=rm.now()))
    for _ in range(5):
        with db.begin() as c:
            page=ready.page(c,current,1)
            assert page['source'] is None and len(page['selected'])==1
            assert page['selected'][0]['source_id']==1


def test_publication_has_its_own_equal_persistent_ring(rotation_db,monkeypatch):
    db,current=rotation_db
    with db.begin() as c:
        for identity in (1,2,3):seed(c,current,identity,done=True)
    seen=[]
    def publish(c,_tenant,limit,*,source_id,covered_bootstrap):
        assert limit==2 and covered_bootstrap
        seen.append(source_id)
        if source_id==2:
            c.execute(inv.heads.update().where(inv.heads.c.source_id==2).values(
                active_token=inv.heads.c.requested_token))
        return dict(processed=1,touched={source_id})
    monkeypatch.setattr(inv,'advance',publish)
    for _ in range(7):
        with db.begin() as c:
            assert ready.advance_inventory(c,current,2)['processed']==1
    assert seen==[1,2,3,1,3,1,3]


@pytest.mark.parametrize('rotation_db',['postgresql'],indirect=True)
def test_more_than_eight_locked_sources_do_not_pin_the_scan_ring(rotation_db):
    db,current=rotation_db
    with db.begin() as c:
        for identity in range(1,11):seed(c,current,identity,count=10)
    with db.connect() as writer:
        transaction=writer.begin()
        writer.execute(text('SELECT id FROM sources WHERE id<=9 FOR UPDATE'))
        try:
            assert take(db,current) is None
            assert take(db,current)==10
            with db.connect() as c:
                assert c.scalar(select(scope.cursors.c.owner_id).where(scope.cursors.c.entity_type==ready.TURN,
                    scope.cursors.c.owner_id<10)) is None
        finally:transaction.rollback()
    assert take(db,current)==1


@pytest.mark.parametrize('rotation_db',['postgresql'],indirect=True)
def test_more_than_eight_locked_sources_do_not_pin_publication(rotation_db,monkeypatch):
    db,current=rotation_db
    with db.begin() as c:
        for identity in range(1,11):seed(c,current,identity,done=True)
    monkeypatch.setattr(inv,'advance',lambda _c,_tenant,_limit,**kw:dict(processed=1,touched={kw['source_id']}))
    with db.connect() as writer:
        transaction=writer.begin()
        writer.execute(text('SELECT id FROM sources WHERE id<=9 FOR UPDATE'))
        try:
            with db.begin() as c:
                assert ready.advance_inventory(c,current,1)==dict(processed=0,touched=set())
            with db.begin() as c:
                assert ready.advance_inventory(c,current,1)==dict(processed=1,touched={10})
                assert c.scalar(select(scope.cursors.c.owner_id).where(scope.cursors.c.entity_type==ready.TURN,
                    scope.cursors.c.owner_id<10)) is None
        finally:transaction.rollback()
