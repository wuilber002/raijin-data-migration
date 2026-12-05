"""Whole metadata/native arithmetic and durable bounded series comparison."""
from copy import deepcopy
from datetime import timedelta
import json
import hashlib
import time

import pytest
from sqlalchemy import event, select, update

from app import console_read_models as rm
from app import console_source_completion_reference as reference
from app import console_source_reference_report as report
from app import console_source_completion_publication as publication
from test_console_source_completion_reference import db, original_db, pricing_postgres, AT, finish, row, tick


@pytest.mark.parametrize('status,count,verified,transferred,accepted,waves,reason',[
    ('DISCOVERING',2,2,2,2,1,'Aguardando'),('DISCOVERED',0,0,0,0,1,'Aguardando'),
    ('DISCOVERED',2,0,1,2,1,'Aguardando'),('DISCOVERED',2,0,2,1,1,'Aguardando'),
    ('DISCOVERED',2,0,0,0,1,'Aguardando'),('DISCOVERED',2,2,0,0,0,'A source não possui'),
    ('DISCOVERED',2,0,2,2,0,'A source não possui')])
def test_unavailable_native_gate_never_requires_geometry_or_uses_destination_validation(
        monkeypatch,status,count,verified,transferred,accepted,waves,reason):
    monkeypatch.setattr(reference,'captured_metadata',lambda *_:dict(
        source=dict(status=status,destination_validation_status='VALID'),settings={}))
    def forbidden(*_):raise AssertionError('Unavailable metadata must not read growing evidence')
    monkeypatch.setattr(reference,'captured_windows',forbidden)
    monkeypatch.setattr(reference,'captured_idle',forbidden)
    monkeypatch.setattr(reference,'captured_batches',forbidden)
    summary=dict(current_objects=count,verified_objects=verified,transferred_objects=transferred,
        accepted_objects=accepted,waves=waves)
    value=report.statistics(None,None,dict(summary=summary))
    assert set(value)=={'available','reason'} and not value['available'] and value['reason'].startswith(reason)


@pytest.mark.parametrize('recorded,frozen',[(0,None),(0,0),(1500.9,None),(1500.9,123.9)])
def test_uncapped_planning_is_finite_and_zero_frozen_estimate_is_not_recomputed(monkeypatch,recorded,frozen):
    source=dict(status='DISCOVERED',completion_estimate_json=json.dumps(dict(link_mbps=recorded)),
        completion_estimated_transfer_seconds=frozen,completion_estimate_created_at=None,
        destination_validation_status=None,destination_validation_at=None,destination_missing_count=None,
        destination_size_mismatch_count=None,destination_metadata_mismatch_count=None,destination_extra_count=None)
    monkeypatch.setattr(reference,'captured_metadata',lambda *_:dict(source=source,
        settings=dict(max_throughput_mbps=9999,continuous_transfer_min_marginal_gain_mbps=None)))
    monkeypatch.setattr(reference,'captured_windows',lambda *_:dict(
        restore_expected=dict(active_seconds=20),restore_actual=dict(active_seconds=10,idle_seconds=5,windows=1),
        transfer_actual=dict(active_seconds=10,idle_seconds=20,windows=2)))
    monkeypatch.setattr(reference,'captured_idle',lambda *_:dict(zip(reference.reference_idle.CATEGORIES,range(7))))
    monkeypatch.setattr(reference,'captured_batches',lambda *_:dict(samples=0,peak_workers=0,average_workers=0,
        observed_link_mbps=dict(minimum=None,average=None,maximum=None,samples=0)))
    summary=dict.fromkeys(reference.COUNTERS,0)
    summary.update(current_objects=2,verified_objects=2,current_bytes=2**60+3,waves=1)
    result=report.statistics(None,None,dict(summary=summary))
    planned=float(2**60+3)*8/((int(recorded) if recorded>0 else 1100.)*1_000_000)
    assert result['transfer']['overhead']['link_model_seconds']==int(planned)
    assert result['transfer']['estimated_seconds']==int(planned if frozen is None else frozen)
    assert result['configured_link_mbps']==int(recorded) and result['configured_link_mbps']!=9999
    assert result['idle']['potentially_avoidable_seconds']==14
    assert result['idle']['potentially_avoidable_percent']==70.
    assert result['closure']['destination_validation']=='NOT_RUN'
    assert result['closure']['destination_differences']==dict(missing=0,size_mismatches=0,metadata_mismatches=0,extras=0)


def completed(engine, tables, *, link=0, frozen=None):
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==6).values(state='VERIFIED'))
        connection.execute(tables['sources'].update().where(tables['sources'].c.id==1).values(
            completion_estimate_created_at=AT,completion_estimated_transfer_seconds=frozen,
            destination_validation_status='DIFFERENCES',destination_validation_at=AT+timedelta(seconds=3),
            destination_missing_count=3,destination_size_mismatch_count=2,destination_metadata_mismatch_count=1,
            destination_extra_count=4,completion_estimate_json=json.dumps(dict(link_mbps=link,
                planning_mbps=800,extra=dict(retained='😀'*5000)))))
        connection.execute(tables['transfer_lane_measurements'].insert(),[dict(id=index+1,source_id=1,
            observed_at=AT+timedelta(seconds=index*10),aggregate_mbps=300.+index,active_workers=index+1)
            for index in range(4)])


def candidate(engine, *, mutation=None, full_curve=False, text_mutation=None,revision='2'*32):
    """Fixture-only candidate; native parity is proved by the real Root test.

    This deliberately reuses expected values to isolate the comparator's
    paging/mismatch mechanics, NOT as evidence for arithmetic independence.
    """
    job=row(engine)
    with engine.begin() as connection:
        current=rm.state(connection)
        # The real producer document already contains ISO timestamps. Its
        # publication codec's default=str is not the native datetime encoder.
        body=json.loads(reference._json(report.statistics(connection,current,job)))
        if full_curve:
            # Fixed fixture only: materialize original strings to seed an
            # immutable candidate, NOT in the worker/comparator implementation.
            canonical=report.canonical
            canonical.metadata.create_all(connection)
            points=[];after=-1
            while True:
                curve=reference.captured_curve_page(connection,current,job,after=after)
                for point in curve['items']:
                    batch=reference._stored(connection,current,job,'transfer_dispatch_batches',[point['batch_id']])[point['batch_id']]
                    values={}
                    for field in canonical.FIELDS:
                        chunks=[];offset=0;is_null=False
                        while True:
                            part=reference.captured_text(connection,current,job,point['batch_id'],field,offset)
                            if part['body'] is None:is_null=True
                            else:chunks.append(part['body'])
                            if part['next_offset'] is None:break
                            offset=part['next_offset']
                        values[field]=None if is_null else ''.join(chunks)
                    if text_mutation:text_mutation(values)
                    raw=json.dumps(values,ensure_ascii=True,sort_keys=True,separators=(',',':'))
                    from uuid import uuid4
                    artifact=uuid4().hex;chain=canonical.INITIAL_CHAIN
                    for ordinal,start in enumerate(range(0,len(raw),canonical.PART_CHARS)):
                        fragment=raw[start:start+canonical.PART_CHARS]
                        digest=hashlib.sha256(fragment.encode('ascii')).hexdigest()
                        chain=canonical.chain(chain,ordinal,fragment,digest)
                        connection.execute(canonical.fragments.insert().values(artifact_id=artifact,part_id=ordinal,body=fragment,checksum=digest))
                    ref=dict(v=1,artifact_id=artifact,batch_id=point['batch_id'],source_id=1,wave_id=batch['wave_id'],
                        tracking='1'*32,revision=revision,chars=len(raw),parts=(len(raw)+8191)//8192,
                        checksum=chain,signature=hashlib.sha256(raw.encode('ascii')).hexdigest())
                    connection.execute(canonical.documents.insert().values(protocol=1,created_at=AT,
                        **{key:value for key,value in ref.items() if key!='v'}))
                    points.append(dict({key:value.isoformat() if key=='at' else value for key,value in point.items()
                        if key not in {'ordinal','batch_id'}},text_reference=ref))
                after=curve['next_after']
                if after is None:break
            body['autoscaling']['curve']=points
        history,after=None,-1
        while True:
            page=reference.captured_series_page(connection,current,job,after=after)
            if history is None: history=dict(page['metadata'],points=[])
            history['points'].extend(page['points'])
            after=page['next_after']
            if after is None:break
        if mutation:mutation(body,history)
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        publication.publish(connection,current,dict(source_id=1,generation='b'*32,source_version=3,
            sampled_at=AT,computed_at=AT,checksum='e'*64,statistics=body),frozen_series=history)
        connection.execute(update(rm.control).values(version=current['version']+1))


@pytest.mark.parametrize('link,frozen',[(0,None),(1500,None),(1500.9,1.9)])
def test_exact_metadata_keeps_frozen_policy_large_basis_and_native_truncation(db,link,frozen):
    engine,tables=db
    completed(engine,tables,link=link,frozen=frozen)
    reference.configure(engine,1)
    assert finish(engine)['state']=='INPUTS_CAPTURED'
    job=row(engine)
    with engine.connect() as connection: body=report.statistics(connection,rm.state(connection),job)
    assert body['available'] and body['configured_link_mbps']==int(link)
    assert body['estimate_basis']['extra']['retained']=='😀'*5000
    estimate=int(float(2**60+3)*8/(800*1_000_000)) if frozen is None else 1
    assert body['transfer']['estimated_seconds']==estimate
    assert body['closure']['destination_differences']==dict(missing=3,size_mismatches=2,metadata_mismatches=1,extras=4)
    assert body['closure']['deep_audited_objects']==2 and body['closure']['delivery_accepted_objects']==1
    assert body['closure']['destination_validation']=='DIFFERENCES'
    assert body['telemetry']==dict(items_with_retry=1,lease_recovery_events=1,lane_segments=2,empty_lane_segments=1,repeated_payload_bytes=0)
    assert body['autoscaling']['curve']==[] and body['autoscaling']['minimum_marginal_gain_mbps']==7.5
    assert (body['transfer']['utilization_percent'] is None)==(link==0)


@pytest.mark.parametrize('mutation,metadata_equal,series_equal',[
    ('none',True,True),('extra_metadata',False,True),('closure',False,True),
    ('series_tail',True,False),('series_extra',True,False),('series_missing',True,False)])
def test_signed_parent_is_compared_not_trusted_and_series_checks_full_tail(db,mutation,metadata_equal,series_equal):
    engine,tables=db
    completed(engine,tables)
    reference.configure(engine,1);finish(engine)
    def change(body,history):
        if mutation=='extra_metadata':body['invented']=0
        if mutation=='closure':body['closure']['destination_differences']['extras']+=1
        if mutation=='series_tail':history['points'][-1]['average_mbps']+=.01
        if mutation=='series_extra':history['points'].append(deepcopy(history['points'][-1]))
        if mutation=='series_missing':history['points'].pop()
    candidate(engine,mutation=change)
    reference.configure(engine,1)
    assert finish(engine,limit=1)['state']=='INPUTS_CAPTURED'
    with engine.connect() as connection:
        outcome=reference.captured_report_comparison(connection,rm.state(connection),row(engine))
        assert not connection.execute(select(rm.routes)).first()
    assert outcome['metadata_equal'] is metadata_equal and outcome['series_equal'] is series_equal,outcome
    assert outcome['compared_series_points']==4
    assert outcome['curve_comparison_complete'] and not outcome['full_text_comparison_complete']
    assert not outcome['curve_equal'] and not outcome['full_text_equal']  # fixture deliberately omits the curve
    assert not outcome['matches'] and not outcome['original_fence_complete']


@pytest.mark.parametrize('mutation', ['none','numeric','text_tail','null_vs_empty','extra_point'])
def test_full_original_curve_and_all_canonical_text_tails_are_compared(db,mutation):
    engine,tables=db
    completed(engine,tables)
    reference.configure(engine,1);finish(engine)
    def text(values):
        if mutation=='text_tail':values['host_capacity_reason']+=' changed only at the very end 😀'
        if mutation=='null_vs_empty':values['autoscale_reason']=''
    def change(body,_history):
        if mutation=='numeric':body['autoscaling']['curve'][-1]['host_capacity_factor']+=.01
        if mutation=='extra_point':body['autoscaling']['curve'].append(deepcopy(body['autoscaling']['curve'][-1]))
    candidate(engine,full_curve=True,mutation=change,text_mutation=text)
    reference.configure(engine,1)
    # The long original Unicode fixture intentionally takes many tiny units.
    for _ in range(1200):
        status=tick(engine,limit=2)
        if status['state']!='WORKING':break
    else:pytest.fail('Full text comparison did not terminate')
    assert status['state']=='INPUTS_CAPTURED',status
    with engine.connect() as connection:
        result=reference.captured_report_comparison(connection,rm.state(connection),row(engine))
    assert result['metadata_equal'] and result['series_equal'],result
    assert result['curve_equal'] is (mutation not in {'numeric','extra_point'})
    assert result['full_text_equal'] is (mutation not in {'text_tail','null_vs_empty','extra_point'})
    assert result['compared_curve_points']==1 and result['curve_comparison_complete']
    assert result['full_text_comparison_complete'] is (mutation not in {'text_tail','null_vs_empty','extra_point'})
    assert result['compared_full_texts']==(0 if mutation in {'text_tail','null_vs_empty'} else 1)
    assert not result['matches'] and not result['original_fence_complete']


def test_full_text_cursor_chain_and_original_progress_roll_back_then_resume(db,monkeypatch):
    engine,tables=db
    completed(engine,tables)
    reference.configure(engine,1);finish(engine);candidate(engine,full_curve=True);reference.configure(engine,1)
    for _ in range(800):
        status=tick(engine,limit=2)
        if status['phase']=='REPORT_TEXT':
            with engine.connect() as connection:
                before=report._read(reference,connection,rm.state(connection),row(engine))
            if before['text']['mode']=='CONTENT':break
        assert status['state']=='WORKING',status
    else:pytest.fail('Original text cursor did not reach content')
    saved=reference._save
    def fault(connection,current,job,**values):
        if values.get('phase')=='REPORT_TEXT':raise ValueError('injected after text/chain write')
        return saved(connection,current,job,**values)
    with monkeypatch.context() as patch:
        patch.setattr(reference,'_save',fault)
        assert tick(engine,limit=1)['phase']=='REPORT_TEXT'
    with engine.begin() as connection:
        assert report._read(reference,connection,rm.state(connection),row(engine))==before
        connection.execute(reference.jobs.update().values(retry_at=None))
    if engine.dialect.name=='postgresql':engine.dispose()
    for _ in range(800):
        status=tick(engine,limit=2)
        if status['state']!='WORKING':break
    assert status['state']=='INPUTS_CAPTURED',status
    with engine.connect() as connection:
        result=reference.captured_report_comparison(connection,rm.state(connection),row(engine))
    assert result['curve_equal'] and result['full_text_equal'] and result['full_text_comparison_complete']


def test_missing_canonical_fragment_never_becomes_empty_text_or_success(db,monkeypatch):
    engine,tables=db
    completed(engine,tables)
    reference.configure(engine,1);finish(engine);candidate(engine,full_curve=True);reference.configure(engine,1)
    finish(engine,until=lambda item:item['phase']=='REPORT_TEXT')
    def unavailable(*_):raise rm.ProjectionUnavailable('missing canonical part')
    monkeypatch.setattr(report.canonical,'part',unavailable)
    for _ in range(3):
        status=tick(engine,limit=1)
        with engine.begin() as connection:connection.execute(reference.jobs.update().values(retry_at=None))
    assert status['state']=='BLOCKED' and status['phase']=='REPORT_TEXT'
    with engine.connect() as connection:
        body=report._read(reference,connection,rm.state(connection),row(engine))
        assert body['text_cursor']==0 and body['text']['chars']==0 and body['text_count']==0
        assert not connection.execute(select(rm.routes)).first()
        with pytest.raises(ValueError,match='incomplete'):
            reference.captured_report_comparison(connection,rm.state(connection),row(engine))


def test_comparison_savepoint_restart_and_journal_only_expected_values(db,monkeypatch):
    engine,tables=db
    completed(engine,tables)
    reference.configure(engine,1);finish(engine);candidate(engine);reference.configure(engine,1)
    finish(engine,until=lambda item:item['phase']=='REPORT_METADATA')
    saved=reference._save
    def fail(connection,current,job,**values):
        if values.get('phase')=='REPORT_SERIES':raise ValueError('injected after comparison write')
        return saved(connection,current,job,**values)
    with monkeypatch.context() as patch:
        patch.setattr(reference,'_save',fail)
        assert tick(engine)['phase']=='REPORT_METADATA'
    with engine.begin() as connection:
        current=rm.state(connection);job=row(engine)
        state=report._read(reference,connection,current,job)
        assert state['phase']=='REPORT_METADATA' and state['series_points']==0
        connection.execute(update(reference.jobs).values(retry_at=None))
    if engine.dialect.name=='postgresql':engine.dispose()
    queries=[]
    def capture(_c,_cu,sql,*_a):queries.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:assert finish(engine,limit=1)['state']=='INPUTS_CAPTURED'
    finally:event.remove(engine,'before_cursor_execute',capture)
    # Candidate authorization may check the source PK; arithmetic never reads
    # current inventory, queue or any original operational history again.
    assert not any(' from '+kind+' ' in sql for kind in reference.KINDS for sql in queries)
    with engine.connect() as connection:
        outcome=reference.captured_report_comparison(connection,rm.state(connection),row(engine))
    assert outcome['metadata_equal'] and outcome['series_equal']


def test_future_nested_comparison_is_preserved_on_retirement(db):
    engine,_=db
    reference.configure(engine,1);finish(engine);job=row(engine)
    with engine.begin() as connection:
        current=rm.state(connection)
        body=report._read(reference,connection,current,job);body['protocol']=99
        connection.execute(reference.rows.update().where(reference.rows.c.entity_type==report.CONTROL).values(
            payload_json=reference._json(body),checksum=reference._checksum(current,job,report.CONTROL,1,-1,body)))
    reference.configure(engine,1)
    for _ in range(30):
        result=tick(engine,limit=100)
        if result['state']=='BLOCKED':break
        with engine.begin() as connection:connection.execute(update(reference.jobs).values(retry_at=None))
    assert result['state']=='BLOCKED'
    with engine.connect() as connection:
        assert connection.scalar(select(reference.rows.c.entity_id).where(
            reference.rows.c.request_id==job['request_id'],reference.rows.c.entity_type==report.CONTROL))==1


def test_candidate_byte_admission_precedes_body_read(db,monkeypatch):
    engine,_=db
    reference.configure(engine,1)
    finish(engine,until=lambda item:item['phase']=='REPORT_METADATA')
    with engine.begin() as connection:connection.execute(reference.jobs.update().values(max_bytes=1))
    def forbidden(*_args,**_kwargs):raise AssertionError('Candidate body was not byte-admitted')
    monkeypatch.setattr(publication,'payload',forbidden)
    result=tick(engine)
    assert result['state']=='BLOCKED' and result['error_code']=='ORIGINAL_REFERENCE_BYTE_ADMISSION'
    with engine.connect() as connection:
        with pytest.raises(ValueError,match='incomplete'):
            reference.captured_report_comparison(connection,rm.state(connection),row(engine))


def test_exact_parent_hash_is_checked_even_when_metadata_and_signature_are_accepted(db,monkeypatch):
    engine,_=db
    reference.configure(engine,1)
    finish(engine,until=lambda item:item['phase']=='REPORT_METADATA')
    original=publication.payload
    def different(*args,**kwargs):
        value=original(*args,**kwargs)
        return dict(value,reason=value['reason']+' changed')
    # Isolate the final immutable-body binding after normal authorization.
    # Signature semantics themselves are covered by publication tests.
    monkeypatch.setattr(publication,'payload',different)
    result=tick(engine)
    assert result['state']=='STALE' and result['error_code']=='REFERENCE_POINT_CHANGED'
    with engine.connect() as connection:assert not connection.execute(select(rm.routes)).first()


@pytest.mark.parametrize('mutation',[{'protocol':True},{'protocol':2},{'series_points':True},
    {'resolution':23},{'resolution':361},{'phase':'FUTURE'},{'sealed':True},{'series_after':180},
    {'series_after':0},{'metadata_equal':False},{'series_equal':False}])
def test_control_rejects_future_and_incoherent_progress(mutation):
    state=report._initial()
    assert report.validate_artifact(report.CONTROL,state)==state
    with pytest.raises(ValueError):report.validate_artifact(report.CONTROL,dict(state,**mutation))
