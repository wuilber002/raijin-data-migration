"""Original arithmetic/derived guards, not the live native operational fence.

The ORIGINAL capture and independent kernel are real. Only the operational
closure probe is replaced in this unit fixture; real Root/PG covers that gate.
"""
from contextlib import contextmanager
from datetime import timedelta
import hashlib
import time

import pytest
from sqlalchemy import event,select,text,update

from app import console_read_models as rm,console_source_series_reference as comparison
from app import console_source_series_validation as validation
from test_console_source_completion_reference import db as original_model,original_db,pricing_postgres,finish
from test_console_source_reference_series import seed
from test_console_source_series import native,segment,AT


@contextmanager
def root(engine):
    with engine.begin() as connection:
        assert rm._lock(connection)
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        yield connection,rm.state(connection)


@pytest.fixture
def db(original_model,monkeypatch,request):
    engine,tables=original_model
    with engine.connect() as connection:
        current=rm.state(connection)
        parent=comparison.native.publication._metadata(connection,current,1)
        assert comparison.native.publication._valid_metadata(parent,current),(current['tenant_id'],current['generation'],
            list(connection.execute(select(rm.snapshots.c.tenant_id,rm.snapshots.c.scope_type,rm.snapshots.c.scope_id))))
    segments={1:dict(segment(),source_id=1,wave_id=None)}
    measurements={identity:dict(source_id=1,observed_at=AT+timedelta(seconds=identity),
        aggregate_mbps=500.+identity,active_workers=2) for identity in range(1,getattr(request,'param',1)+1)}
    seed(engine,tables,segments,measurements)
    assert finish(engine,limit=100)['state']=='INPUTS_CAPTURED'
    with root(engine) as (connection,current):
        comparison.driver.metadata.create_all(connection)
        validation.tracking_metadata.create_all(connection)
        connection.execute(validation.tracking.insert().values(id=1,protocol=1,generation='9'*32))
        assert comparison.install(connection)
        record=comparison.native._decode(comparison.native._row(connection,current,1),current)
        ref=record['reference']
        ref['raw_fence']=dict(parent_xmin='123',closure=dict(protocol=1,raw_protocol=2,source_id=1,
            root_generation=current['generation'],execution_id='6'*32,tracking='7'*32,capture_owner=current['tenant_id'],
            stamp=dict(protocol=2,tracking='7'*32,source_id=1,source_cookie='8'*32,settings_cookie='9'*32)))
        comparison.native._save(connection,current,record,reference_json=comparison.native._json(ref))
        connection.execute(comparison.driver.jobs.insert().values(tenant_id=current['tenant_id'],source_id=1,
            protocol=1,root_generation=current['generation'],enabled=True,state='CURRENT',desired_revision=1,captured_revision=1,
            generation=None,last_generation='5'*32,resolution=360,cleanup_cursor_json='[]',last_served=0,failures=0))
        for resolution in range(24,361):
            raw=rm.dumps(native(monkeypatch,segments,measurements,resolution))
            values=dict(tenant_id=current['tenant_id'],source_id=1,resolution=resolution,protocol=1,
                root_generation=current['generation'],generation='5'*32,input_revision=1,sampled_at=AT,computed_at=AT,
                payload_json=raw,checksum=hashlib.sha256(raw.encode('ascii')).hexdigest())
            connection.execute(comparison.driver.parents.insert().values(**comparison.publication.bind(connection,current,values)))
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=current['version']+1))
    monkeypatch.setattr(comparison.native,'_point',lambda *_a,**_k:None)
    return engine,tables


def state(engine):
    with engine.connect() as connection:return comparison.status(connection,rm.state(connection),1)


def drive(engine,*,limit=100,until=lambda row:row['state']!='WORKING'):
    for _ in range(1000):
        with root(engine) as (connection,current):
            used=comparison.advance(connection,current,limit=limit)
            assert 0<=used<=limit
            connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=current['version']+1))
        result=state(engine)
        if until(result):return result
    pytest.fail('Original matrix comparison did not finish: '+str(result))


def test_all_337_resolutions_match_only_the_original_journal_without_producer_work_or_flags(db,monkeypatch):
    engine,_tables=db
    requested=comparison.configure(engine,1)
    assert requested['state']=='WORKING' and not requested['matches']
    statements=[]
    def record(_c,_cu,sql,*_a):statements.append(sql.lower())
    def forbidden(*_a,**_k):raise AssertionError('Producer is not an independent oracle')
    monkeypatch.setattr(comparison.driver.series,'result',forbidden)
    event.listen(engine,'before_cursor_execute',record)
    try:result=drive(engine)
    finally:event.remove(engine,'before_cursor_execute',record)
    assert result['state']=='MATCH' and result['compared']==337 and result['matches']
    assert not result['promoted'] and not result['readers_enabled']
    assert not any(' from '+table+' ' in sql for sql in statements for table in (
        'objects','waves','transfer_lane_segments','transfer_lane_measurements','console_source_series_input_rows',
        'console_source_series_bins','console_source_series_intervals'))
    with root(engine) as (connection,current):
        assert connection.execute(select(rm.routes)).first() is None
        # Native 180 evidence fits every resolution. No 336 duplicate kernels.
        names=set(connection.scalars(select(comparison.native.rows.c.entity_type)))
        assert not any(name.startswith('original-series/24/') for name in names)


def test_a_signed_wrong_body_is_mismatch_not_native_equality(db):
    engine,_tables=db
    with root(engine) as (connection,current):
        body,row=comparison.publication.read_parent(connection,current,1,24)
        body['limit_mbps']=99
        raw=rm.dumps(body)
        values=dict(row,payload_json=raw,checksum=hashlib.sha256(raw.encode('ascii')).hexdigest())
        values=comparison.publication.bind(connection,current,values)
        connection.execute(update(comparison.driver.parents).where(comparison.driver.parents.c.resolution==24).values(**values))
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=current['version']+1))
    comparison.configure(engine,1)
    assert drive(engine)['state']=='MISMATCH'


def test_parent_signature_change_invalidates_match_synchronously_without_body_change(db):
    engine,_tables=db
    comparison.configure(engine,1);assert drive(engine)['matches']
    with root(engine) as (connection,current):
        table=comparison.driver.parents
        row=connection.execute(select(table).where(table.c.resolution==24)).mappings().one()
        connection.execute(update(table).where(table.c.resolution==24).values(published_version=row['published_version']+1))
        assert comparison._row(connection,current,1)['state']=='STALE'
    assert not state(engine)['matches']


def test_last_served_and_unrelated_root_versions_do_not_invalidate_current_proof(db):
    engine,_tables=db
    comparison.configure(engine,1);drive(engine)
    with root(engine) as (connection,current):
        connection.execute(update(comparison.driver.jobs).values(last_served=999,cleanup_cursor_json='[123]'))
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=current['version']+100))
    assert state(engine)['matches']


def test_status_is_readonly_without_writer_token_and_missing_guard_closes_old_match(db):
    engine,_tables=db
    comparison.configure(engine,1);drive(engine)
    queries=[]
    def record(_c,_cu,sql,*_a):queries.append(sql.lstrip().lower())
    event.listen(engine,'before_cursor_execute',record)
    try:
        with engine.connect() as connection:
            transaction=connection.begin()
            if engine.dialect.name=='postgresql':connection.exec_driver_sql('SET TRANSACTION READ ONLY')
            connection.info.pop('console_projection_budget',None)
            assert comparison.status(connection,rm.state(connection),1)['matches']
            assert comparison.require(connection,rm.state(connection),1)['compared']==337
            transaction.rollback()
    finally:event.remove(engine,'before_cursor_execute',record)
    assert not any(sql.startswith(('insert ','update ','delete ')) for sql in queries)
    with root(engine) as (connection,current):
        before=comparison._guards(connection)
        _family,table,name,operation,_state=next(comparison._states(connection))
        connection.execute(text(f'DROP TRIGGER {name} ON {table.name}' if engine.dialect.name=='postgresql' else f'DROP TRIGGER {name}_{operation}'))
        assert comparison.status(connection,current,1)['state']=='STALE'
        with pytest.raises(rm.ProjectionUnavailable):comparison.require(connection,current,1)
        assert comparison.install(connection)
        assert comparison._guards(connection)!=before
        assert comparison.status(connection,current,1)['state']=='STALE'
        with pytest.raises(rm.ProjectionUnavailable):comparison.require(connection,current,1)


def test_match_and_final_checkpoint_roll_back_when_deadline_expires(db,monkeypatch):
    engine,_tables=db
    comparison.configure(engine,1)
    drive(engine,limit=1,until=lambda row:row['compared']==336)
    save=comparison._save
    def expired(connection,current,job,**values):
        save(connection,current,job,**values)
        if values.get('state')=='MATCH':connection.info['console_projection_budget']=(connection.get_transaction(),0)
    monkeypatch.setattr(comparison,'_save',expired)
    with root(engine) as (connection,current):
        comparison.advance(connection,current,limit=100)
        row=comparison._row(connection,current,1)
        assert row['state']=='WORKING' and row['compared']==336
    monkeypatch.setattr(comparison,'_save',save)
    assert drive(engine)['matches']


def test_unfenced_original_capture_never_claims_match(db):
    engine,_tables=db
    with root(engine) as (connection,current):
        row=comparison.native._decode(comparison.native._row(connection,current,1),current)
        ref=dict(row['reference']);ref.pop('raw_fence')
        comparison.native._save(connection,current,row,reference_json=comparison.native._json(ref))
    with pytest.raises(comparison.Changed,match='NATIVE_REFERENCE_REQUIRED'):comparison.configure(engine,1)


def test_future_protocol_is_not_scheduled_or_rewritten(db):
    engine,_tables=db
    comparison.configure(engine,1)
    with root(engine) as (connection,current):
        connection.execute(update(comparison.jobs).values(protocol=999,binding_json='FUTURE'))
        before=dict(comparison._row(connection,current,1))
        assert comparison.advance(connection,current,limit=100)==0
        assert dict(comparison._row(connection,current,1))==before
        assert comparison.status(connection,current,1)['state']=='INCOMPATIBLE'


@pytest.mark.parametrize('db',[30],indirect=True)
def test_only_mathematically_equal_resolutions_reuse_180_and_other_bins_are_rebuilt_independently(db):
    engine,_tables=db
    comparison.configure(engine,1)
    assert drive(engine)['matches']
    with root(engine) as (connection,current):
        job=comparison._decode(comparison._row(connection,current,1),current)
        for resolution in (24,29):
            body=comparison.kernel._get(comparison.Journal,connection,current,job,resolution,'control',1)
            assert body['sealed'] and body['bin_count']==resolution and body['measurement_samples']==30
        names=set(connection.scalars(select(comparison.native.rows.c.entity_type)))
        assert not any(name.startswith(('original-series/30/','original-series/360/')) for name in names)
