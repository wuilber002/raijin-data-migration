"""Source-local turns amortize shared catalogs without a second writer."""
import json

import pytest
from sqlalchemy import event, select, update

from app import main, console_read_models as rm, console_executive_readiness as ready, executive_exports
from app import console_read_scope as scope, executive_summary_automation as automation
from test_executive_summary_view import summary_service
from test_maintenance_http import http_runtime
from test_executive_round_robin import rotation_db, seed, take
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.fixture
def quantum_db(summary_service):
    db,client=summary_service
    with main.SessionLocal.begin() as session:
        session.execute(update(main.ObjectRecord).values(id=main.ObjectRecord.id+100000))
        project=main.MigrationProject(id=1,name='Large quantum project')
        source=main.Source(id=1,name='Quantum source',migration_project=project,s3_bucket='test-large',
            aws_region='sa-east-1',destination_bucket='dest',status='DISCOVERED',
            discovery_completed_at=main.utcnow(),discovery_objects_inserted=1000)
        session.add(source);session.flush()
        session.execute(main.ObjectRecord.__table__.insert(),[dict(id=i,source_id=1,
            object_key=f'large-{i:07}',size_bytes=10,storage_class='STANDARD',state='DISCOVERED')
            for i in range(1,1001)])
    with db.begin() as c:executive_exports.install(c)
    return db,client


def test_dedicated_source_gets_whole_quantum_without_global_probes(quantum_db,monkeypatch):
    db,_client=quantum_db
    automation.prepare(db)
    monkeypatch.setattr(ready,'preparation_turn',lambda *_a:1)
    def forbidden(*_a,**_kw):
        pytest.fail('Unrelated global catalog visited during source-local input quantum')
    monkeypatch.setattr(rm,'_enumerate',forbidden)
    monkeypatch.setattr(rm.batch_driver,'work_pending',forbidden)
    monkeypatch.setattr(rm.cost_units,'pending',forbidden)
    monkeypatch.setattr(rm.source_series_driver,'work_pending',forbidden)
    result=rm.consume(db,batch_size=40)
    assert result['processed']==40 and result['inventory_processed']==0
    assert result['preparation_lane']=='SOURCE_INPUT' and result['pending_checks_deferred']
    assert 'cost_quantity_pending' not in result  # Deferred is never a false idle claim.
    assert result['maintenance_admission_seconds']>=0 and result['maintenance_finish_seconds']>=0
    assert result['processing_seconds']>=result['input_seconds']
    with db.connect() as c:
        current=rm.state(c)
        cursor=c.execute(select(scope.cursors).where(*ready._key(current,1))).mappings().one()
        assert cursor['cursor_id']==40 and not cursor['done']
        assert not current['baseline_complete']
    # Equal source rotation still admits the small project on the next turn.
    result=rm.consume(db,batch_size=40)
    assert result['processed']==2
    with db.connect() as c:
        current=rm.state(c)
        assert ready.covered(c,current,ready._source(c,17))


def test_shared_turns_keep_global_enumeration_and_phase_survives_rollback(quantum_db,monkeypatch):
    db,_client=quantum_db
    automation.prepare(db)
    original=rm._enumerate
    shared=[]
    def tracked(*args):
        shared.append(True)
        return original(*args)
    monkeypatch.setattr(rm,'_enumerate',tracked)
    first=rm.consume(db,batch_size=40)
    assert first['preparation_lane']=='SHARED' and len(shared)==1
    with db.connect() as c:
        current=rm.state(c)
        before=list(c.execute(select(scope.cursors)))
        version=current['version']
    flush=rm._flush
    def broken_flush(*args):
        flush(*args)
        raise RuntimeError('rollback after input apply')
    monkeypatch.setattr(rm,'_flush',broken_flush)
    with pytest.raises(RuntimeError):rm.consume(db,batch_size=40)
    with db.connect() as c:
        assert list(c.execute(select(scope.cursors)))==before
        assert rm.state(c)['version']==version
    monkeypatch.setattr(rm,'_flush',flush)
    retried=rm.consume(db,batch_size=40)
    assert retried['preparation_lane']=='SOURCE_INPUT' and len(shared)==1
    third=rm.consume(db,batch_size=40)
    assert third['preparation_lane']=='SHARED' and len(shared)==2


def test_empty_preparation_turn_donates_capacity_to_shared_backlog(quantum_db,monkeypatch):
    db,_client=quantum_db
    automation.prepare(db)
    monkeypatch.setattr(ready,'preparation_turn',lambda *_a:1)
    monkeypatch.setattr(ready,'page',lambda *_a:dict(work=[],selected=[],source=None,rows=[],eof=False,overhead=0))
    original=rm._enumerate
    enumerated=[]
    quotas=[]
    fetch=rm.source_raw_replay.fetch
    def tracked(*args):
        enumerated.append(True)
        return original(*args)
    monkeypatch.setattr(rm,'_enumerate',tracked)
    def tracked_fetch(connection,current,limit):
        quotas.append(limit)
        return fetch(connection,current,limit)
    monkeypatch.setattr(rm.source_raw_replay,'fetch',tracked_fetch)
    result=rm.consume(db,batch_size=40)
    assert enumerated and quotas[0]>0
    assert result['preparation_lane']=='SHARED'


@pytest.mark.parametrize('phase',[1,2])
def test_baseline_closing_source_turn_keeps_complete_pending_contract(summary_service,monkeypatch,phase):
    db,_client=summary_service
    automation.prepare(db)
    for _ in range(80):
        rm.consume(db,batch_size=200)
        with db.connect() as c:
            current=rm.state(c)
            if current['baseline_complete']:
                assert ready.covered(c,current,ready._source(c,17))
                break
    else:pytest.fail('Small baseline never completed')
    # A late metadata delta during an expansion-closing unit must not return
    # SHADOW with omitted pending flags that older tick clients treat as EOF.
    with db.begin() as c:
        c.execute(rm.control.update().where(rm.control.c.id==1).values(state='BUILDING',baseline_complete=False))
    with main.SessionLocal.begin() as session:
        session.get(main.Source,17).name='renamed source'
    monkeypatch.setattr(ready,'preparation_turn',lambda *_a:phase)
    monkeypatch.setattr(ready,'_completed_turn',lambda *_a:17)
    result=rm.consume(db,batch_size=200)
    assert result['state']=='SHADOW'
    assert result['preparation_lane']==('SOURCE_INPUT' if phase==1 else 'SHARED')
    assert 'inventory_pending' in result and not result.get('pending_checks_deferred')


def test_dedicated_quantum_reduces_sql_per_committed_object(quantum_db,monkeypatch):
    import time
    db,_client=quantum_db
    automation.prepare(db)
    # Same large source and entity/deadline caps; count all SQL, including
    # maintenance admission, publication and COMMIT-independent bookkeeping.
    monkeypatch.setattr(ready,'_unfinished',lambda *_a:1)
    evidence={}
    for lane,phase in (('shared',0),('dedicated',1)):
        monkeypatch.setattr(ready,'preparation_turn',lambda *_a:phase)
        statements=[]
        def collect(_c,_cursor,statement,*_a):statements.append(statement)
        event.listen(db,'before_cursor_execute',collect)
        try:
            started=time.perf_counter()
            result=rm.consume(db,batch_size=200)
            evidence[lane]=dict(seconds=time.perf_counter()-started,sql=len(statements),objects=result['processed'])
        finally:event.remove(db,'before_cursor_execute',collect)
    a,b=evidence['shared'],evidence['dedicated']
    assert b['objects']==200 and b['sql']/b['objects']<a['sql']/a['objects']
    print('Full Root quantum comparison: '+json.dumps(evidence,sort_keys=True))


def test_skipped_lock_is_measured_without_progress_and_rejoins_rotation(rotation_db,monkeypatch):
    db,current=rotation_db
    with db.begin() as c:
        seed(c,current,1,count=10)
        seed(c,current,2,count=10)
    original=ready._source
    def locked(connection,identity,**kwargs):
        return None if identity==1 and kwargs.get('lock') else original(connection,identity,**kwargs)
    monkeypatch.setattr(ready,'_source',locked)
    assert take(db,current)==2
    with db.connect() as c:
        rows={r['entity_type']:r for r in c.execute(select(scope.cursors).where(scope.cursors.c.owner_id==1)).mappings()}
        assert ready.PROGRESS not in rows and ready.TURN not in rows and ready.KIND not in rows
        evidence=ready.admission_diagnostics(current,rows[ready.ADMISSION])
        assert evidence['skips']=={'SOURCE_LOCKED_OR_REMOVED':1} and evidence['last_skipped_at']
        assert ready.admission_diagnostics(dict(current,generation='new'),rows[ready.ADMISSION]) is None
    monkeypatch.setattr(ready,'_source',original)
    assert take(db,current)==1


def test_skip_evidence_rolls_back_with_the_rotation(rotation_db):
    db,current=rotation_db
    with db.begin() as c:seed(c,current,1)
    with pytest.raises(RuntimeError),db.begin() as c:
        ready._skipped(c,current,1,'SOURCE_PAUSED')
        raise RuntimeError('rollback admission')
    with db.connect() as c:
        assert c.execute(select(scope.cursors)).first() is None
