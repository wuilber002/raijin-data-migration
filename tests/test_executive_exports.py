"""Durable small-artifact lifecycle on SQLite/PostgreSQL, no cloud calls."""
from copy import deepcopy
from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import event, func, select, text

import test_maintenance_http
from test_restored_transfer_priority import session
from test_executive_summary_csv import point
from app import main, maintenance, executive_exports as exports, console_read_models as producer
from app import executive_export_policy as policy


@pytest.fixture
def service(session, monkeypatch):
    engine = session.bind
    with engine.begin() as c:
        exports.install(c)
        policy.install(c)
        policy.configure(c, minimum_age_minutes=120, automatic_summaries=False, actor=0)
        maintenance.locked_control(c)
    monkeypatch.setattr(producer, 'route_enabled', lambda *_a, **_kw: True)
    monkeypatch.setattr(producer, 'published_payload', lambda *_a, **_kw: point())
    return engine


def queue(engine, key=None, owner=7, project=7):
    with exports.transaction(engine) as c:
        return exports.enqueue(c, project, owner, key or uuid4().hex)


def state(engine, row):
    with exports.transaction(engine, readonly=True) as c:
        return exports.describe(c, exports.get(c, row['id'], row['owner_id']))


def age_out(monkeypatch):
    at = exports.now()+timedelta(hours=3)
    monkeypatch.setattr(exports, 'now', lambda: at)


def test_queue_generation_download_and_reference_without_inventory_or_cloud(service):
    statements=[]
    def guard(_c,_cursor,sql,*_args):
        sql=' '.join(sql.lower().split());statements.append(sql)
        assert not any('from '+name+' ' in sql or 'join '+name+' ' in sql for name in (
            'objects','transfer_queue_items','sources','waves','aws_connections','console_read_cells','console_read_contributions'))
    event.listen(service,'before_cursor_execute',guard)
    try:
        row=queue(service)
        assert state(service,row)['state']=='QUEUED' and state(service,row)['download_url'] is None
        assert exports.advance(service)
        ready=state(service,row)
        assert ready['state']=='READY' and ready['rows']==1 and ready['data_version']=='42'
        assert ready['data_generation']=='a'*32 and ready['data_as_of']=='2026-12-07T03:40:11Z'
        with exports.transaction(service,readonly=True) as c:
            filename,body=exports.download(c,row['id'],7)
            assert filename.endswith('-report.csv') and body==exports.csv.render(point()).body
            assert c.scalar(select(exports.control.c.artifact_bytes))==len(body)
            assert c.scalar(select(func.count()).select_from(maintenance.operations))==0
        assert not exports.advance(service)
    finally:event.remove(service,'before_cursor_execute',guard)


def test_idempotent_request_conflict_and_owner_bound_download(service):
    key=uuid4().hex
    first=queue(service,key)
    assert queue(service,key)['id']==first['id']
    with exports.transaction(service) as c,pytest.raises(exports.Unavailable,match='CONFLICT'):
        exports.enqueue(c,8,7,key)
    assert queue(service,key,owner=8)['id']!=first['id']
    exports.advance(service)
    with exports.transaction(service,readonly=True) as c,pytest.raises(exports.Unavailable,match='NOT_FOUND'):
        exports.download(c,first['id'],8)


@pytest.mark.parametrize('problem',['unpromoted','missing','stale','unknown','rediscovery'])
def test_waiting_on_missing_or_stale_data_never_creates_an_empty_csv(service,monkeypatch,problem):
    original=queue(service);assert exports.advance(service)
    frozen=state(service,original)
    age_out(monkeypatch)
    if problem=='unpromoted':monkeypatch.setattr(producer,'route_enabled',lambda *_a,**_kw:False)
    elif problem=='missing':
        def absent(*_a,**_kw):raise producer.ProjectionUnavailable('Preparando informações persistidas')
        monkeypatch.setattr(producer,'published_payload',absent)
    else:
        data=point()
        if problem=='stale':data['read_model'].update(availability='STALE',reason_codes=['SUSPENDED'])
        elif problem=='unknown':data['inventory_available']=False
        else:data['sources'][0]['partial_inventory']['is_rediscovery']=True
        monkeypatch.setattr(producer,'published_payload',lambda *_a,**_kw:data)
    waiting=queue(service);assert exports.advance(service)
    current=state(service,waiting)
    assert current['state']=='WAITING' and current['download_url'] is None and current['error_code']
    assert state(service,original)==frozen
    with exports.transaction(service,readonly=True) as c:
        assert c.scalar(select(func.count()).select_from(exports.artifacts))==1
        assert exports.download(c,original['id'],7)[1]


def test_unavailable_then_available_retries_the_same_durable_job(service,monkeypatch):
    row=queue(service)
    monkeypatch.setattr(producer,'route_enabled',lambda *_a,**_kw:False)
    assert exports.advance(service)
    assert not exports.advance(service),'Backoff must prevent a tight retry loop'
    monkeypatch.setattr(producer,'route_enabled',lambda *_a,**_kw:True)
    with exports.transaction(service) as c:
        c.execute(exports.jobs.update().where(exports.jobs.c.id==row['id']).values(available_at=exports.now()))
    assert exports.advance(service)
    assert state(service,row)['state']=='READY'
    with exports.transaction(service,readonly=True) as c:
        assert c.scalar(select(func.count()).select_from(exports.jobs))==1


def test_maintenance_holds_work_and_cancel_has_no_generation_side_effect(service):
    row=queue(service)
    maintenance.enter(service,actor='test',reason='local update')
    assert not exports.advance(service)
    assert state(service,row)['state']=='QUEUED'
    with exports.transaction(service) as c:
        assert exports.cancel(c,row['id'],7)['state']=='CANCELLED'
    with exports.transaction(service,readonly=True) as c:
        assert c.scalar(select(func.count()).select_from(exports.artifacts))==0


def test_generation_failure_rolls_back_and_a_restart_can_finish(service,monkeypatch):
    row=queue(service);render=exports.csv.render
    def crash(*_a,**_kw):raise RuntimeError('simulated process failure before commit')
    monkeypatch.setattr(exports.csv,'render',crash)
    with pytest.raises(RuntimeError,match='simulated'):exports.advance(service)
    assert state(service,row)['state']=='QUEUED'
    with exports.transaction(service,readonly=True) as c:
        assert c.scalar(select(exports.control.c.artifact_bytes))==0
        assert c.scalar(select(func.count()).select_from(maintenance.operations))==0
    monkeypatch.setattr(exports.csv,'render',render)
    assert exports.advance(service) and state(service,row)['state']=='READY'


def test_retention_releases_quota_and_expired_body_is_not_downloadable(service,monkeypatch):
    old=queue(service);exports.advance(service)
    with exports.transaction(service) as c:
        c.execute(exports.artifacts.update().values(expires_at=exports.now()-timedelta(seconds=1)))
    assert state(service,old)['state']=='READY','The last valid CSV must survive ordinary history expiry'
    age_out(monkeypatch)
    new=queue(service);assert exports.advance(service)
    with exports.transaction(service,readonly=True) as c:
        assert c.scalar(select(func.count()).select_from(exports.artifacts))==1
        assert c.scalar(select(exports.control.c.artifact_bytes))==state(service,new)['size_bytes']


def test_budget_exhaustion_preserves_previous_artifact_and_limits_catalog(service,monkeypatch):
    old=queue(service);exports.advance(service)
    monkeypatch.setattr(exports,'MAX_TOTAL_BYTES',state(service,old)['size_bytes']-1)
    age_out(monkeypatch)
    new=queue(service);exports.advance(service)
    assert state(service,new)['state']=='WAITING' and state(service,old)['state']=='READY'
    monkeypatch.setattr(exports,'MAX_ACTIVE',1)
    with pytest.raises(exports.Unavailable,match='QUEUE_FULL'):queue(service)


def test_corrupt_body_is_rejected_not_returned(service):
    row=queue(service);exports.advance(service)
    with exports.transaction(service) as c:
        c.execute(exports.artifacts.update().values(sha256='0'*64))
    with exports.transaction(service,readonly=True) as c,pytest.raises(exports.Unavailable,match='ARTIFACT_INVALID'):
        exports.download(c,row['id'],7)


def test_complete_schema_is_idempotent_and_partial_or_weak_limits_are_rejected(service):
    with service.begin() as c:
        assert exports.preflight(c,mandatory=True)
        exports.install(c)
    with service.begin() as c:c.execute(text('DROP INDEX ix_executive_export_due'))
    with service.connect() as c,pytest.raises(ValueError,match='index'):
        exports.preflight(c,mandatory=True)
