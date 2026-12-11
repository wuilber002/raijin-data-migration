"""Sei bounded preparation, durable resume and exact paid request identity."""
import copy
import csv
import io
import json
from contextlib import nullcontext
from types import SimpleNamespace

import pytest
from sqlalchemy import event, func, insert, select, update

from app import main as m, real_worker as w
from app import restore_submission as prep, restore_submission_state as store
from test_restored_transfer_priority import session


class Crash(BaseException):
    pass


@pytest.fixture
def inventory(session, monkeypatch):
    with session.get_bind().begin() as connection:
        store.install(connection)
    settings = m.RuntimeSettings(id=1)
    source = m.Source(name='bounded', s3_bucket='bucket', aws_region='us-east-1', destination_bucket='destination')
    wave = m.Wave(source=source, name='restore', max_bytes=10**12, restore_days=3,
                  restore_tier='BULK', status='RESTORE_SCHEDULED')
    task = m.Task(wave=wave, kind='SUBMIT_BATCH_RESTORE', state='RUNNING', worker_id=w.WORKER_ID)
    session.add_all([settings, wave, task]); session.commit()
    uploads, requests, jobs, received = [], [], {}, []
    def put(**arguments):
        body = arguments['Body']
        assert hasattr(body, 'read') and not isinstance(body, (str, bytes))
        uploads.append(dict(key=arguments['Key'], body=body.read(), rolled=body._rolled))
        return {'ETag':'"etag"'}
    def create(**arguments):
        requests.append(copy.deepcopy(arguments))
        token = arguments['ClientRequestToken']
        if token in jobs:
            assert jobs[token][0] == arguments
        else:
            jobs[token] = (copy.deepcopy(arguments), 'job-' + str(len(jobs)+1))
        return {'JobId':jobs[token][1]}
    monkeypatch.setattr(w, 'aws_clients', lambda *_a: (SimpleNamespace(put_object=put), SimpleNamespace(create_job=create), '123456789012'))
    monkeypatch.setattr(w, 'aws_operation_config', lambda *_a: dict(control_bucket='control', control_prefix='raijin', batch_role_arn='role',
        access_key_id='PRIVATE-KEY', secret_access_key='PRIVATE-SECRET'))
    monkeypatch.setattr(w, 'validate_restore_preflight', lambda *_a: None)
    monkeypatch.setattr(w, 'capture_source_completion_estimate', lambda *_a: None)
    monkeypatch.setattr(w, 'task_lease_heartbeat', lambda *_a: nullcontext())
    monkeypatch.setattr(w, 'enqueue_available_transfer_objects', lambda *_a: received.append('enqueue'))
    monkeypatch.setattr(w, 'ensure_transfer_task', lambda *_a: received.append('transfer'))
    def add(count, storage='DEEP_ARCHIVE', start=0):
        session.execute(insert(m.ObjectRecord), [dict(source_id=source.id, wave_id=wave.id,
            object_key=f'files/{i:06d} space%é', version_id='v' if i%2 else None,
            storage_class=storage, state='WAVE_ASSIGNED', size_bytes=1) for i in range(start,start+count)])
        session.commit()
    return SimpleNamespace(session=session, source=source, wave=wave, task=task, settings=settings,
        add=add, uploads=uploads, requests=requests, jobs=jobs, received=received)


def receipt(inv):
    row = inv.session.execute(select(store.preparations)).mappings().one()
    return json.loads(row['progress_json'])


def run(inv):
    w.submit_restore(inv.session, inv.task, inv.settings)


def test_large_mixed_wave_uses_bounded_pages_streamed_manifest_and_two_families(inventory, monkeypatch):
    inv=inventory
    inv.add(1101); inv.add(2, 'INTELLIGENT_TIERING', 2000); inv.add(3, 'STANDARD', 3000)
    monkeypatch.setattr(prep, 'SPOOL_BYTES', 64)
    packets=[]
    original=prep._objects
    def page(*args):
        result=original(*args); packets.append(len(result)); return result
    monkeypatch.setattr(prep, '_objects', page)
    def classify(_s3,_source,objects):
        assert len(objects)<=prep.PAGE
        return ({obj.id:'ARCHIVE_ACCESS' for obj in objects},
                dict(requests=len(objects),archive_access=len(objects),deep_archive_access=0,direct_access=0))
    monkeypatch.setattr(w, 'classify_intelligent_tiering_access', classify)
    loaded=[]
    event.listen(inv.session, 'loaded_as_persistent', lambda _s, obj: loaded.append(type(obj).__name__))
    run(inv)
    assert max(packets)<=prep.PAGE and len(packets)>=4
    assert 'ObjectRecord' not in loaded and 'RestoreObjectResult' not in loaded
    assert len(inv.jobs)==2 and len(inv.uploads)==2 and all(item['rolled'] for item in inv.uploads)
    manifests=[list(csv.reader(io.StringIO(item['body'].decode()))) for item in inv.uploads]
    assert sorted(map(len,manifests))==[2,1101]
    assert '%20' in manifests[0][0][1] and '%25' in manifests[0][0][1]
    assert all(len(row)==3 for manifest in manifests for row in manifest)
    assert inv.requests[0]['Operation']['S3InitiateRestoreObject']['ExpirationInDays']==3
    assert 'ExpirationInDays' not in inv.requests[1]['Operation']['S3InitiateRestoreObject']
    assert inv.task.state=='SUCCEEDED' and receipt(inv)['phase']=='COMPLETE'
    assert inv.session.scalar(select(func.count(m.RestoreObjectResult.id)))==1103
    assert inv.session.scalar(select(func.count(m.ObjectRecord.id)).where(m.ObjectRecord.state=='RESTORE_REQUESTED'))==1103
    assert inv.session.scalar(select(func.count(m.Task.id)).where(m.Task.kind=='POLL_RESTORE'))==1
    assert 'PRIVATE' not in inv.session.scalar(select(store.preparations.c.context_json))


@pytest.mark.parametrize('boundary',['page','manifest','accepted','applied'])
def test_restart_resumes_same_membership_manifest_and_job(inventory, monkeypatch, boundary):
    inv=inventory; inv.add(1003)
    saved=prep._save
    hit=[]
    def crash_after_commit(session, task, context, progress, worker):
        saved(session,task,context,progress,worker)
        family=progress['families'].get('GLACIER',{})
        selected=(boundary=='page' and progress['phase']=='PREPARE' and progress['objects_seen']==500
            or boundary=='manifest' and family.get('phase')=='MANIFEST_READY'
            or boundary=='accepted' and family.get('phase')=='AWS_ACCEPTED' and family.get('applied_cursor')==0
            or boundary=='applied' and family.get('applied_cursor',0)>0)
        if selected and not hit:
            hit.append(True); raise Crash()
    monkeypatch.setattr(prep,'_save',crash_after_commit)
    with pytest.raises(Crash): run(inv)
    assert hit and not inv.session.in_transaction()
    run(inv)
    assert len(inv.uploads)==1 and len(inv.requests)==1 and len(inv.jobs)==1
    assert inv.session.scalar(select(func.count(m.RestoreAttempt.id)))==1
    assert inv.session.scalar(select(func.count(m.RestoreObjectResult.id)))==1003
    assert inv.task.state=='SUCCEEDED'


def test_timeout_after_aws_acceptance_reuses_exact_frozen_request(inventory, monkeypatch):
    inv=inventory;inv.add(3)
    original=w.aws_clients(inv.settings,inv.source.aws_region,inv.source)
    create=original[1].create_job
    def ambiguous(**kwargs):
        result=create(**kwargs)
        if len(inv.requests)==1: raise TimeoutError('secret not persisted')
        return result
    monkeypatch.setattr(w,'aws_clients',lambda *_a:(original[0],SimpleNamespace(create_job=ambiguous),original[2]))
    with pytest.raises(w.RestoreSubmissionError) as failure: run(inv)
    assert w.classify_task_error(failure.value)[0]=='retry'
    assert receipt(inv)['families']['GLACIER']['phase']=='MANIFEST_READY'
    run(inv)
    assert len(inv.jobs)==1 and len(inv.requests)==2 and inv.requests[0]==inv.requests[1]
    assert len(inv.uploads)==1 and inv.task.state=='SUCCEEDED'


@pytest.mark.parametrize('hold',['pause','archive','owner','shutdown'])
def test_durable_policy_is_revalidated_at_each_checkpoint(inventory, monkeypatch, hold):
    inv=inventory;inv.add(503)
    saved=prep._save
    def hold_after_first(session,task,context,progress,worker):
        saved(session,task,context,progress,worker)
        if hold=='pause': inv.wave.status='PAUSED'
        elif hold=='archive': inv.source.archived_at=w.utcnow()
        elif hold=='owner': inv.task.worker_id='different-owner'
        else: monkeypatch.setattr(w,'worker_shutdown_requested',lambda:True)
        session.commit()
    monkeypatch.setattr(prep,'_save',hold_after_first)
    with pytest.raises(w.GracefulWorkerShutdown if hold=='shutdown' else prep.SubmissionHeld):run(inv)
    assert not inv.requests and receipt(inv)['objects_seen']==500


def test_direct_objects_need_no_aws_and_enqueue_once(inventory, monkeypatch):
    inv=inventory;inv.add(1003,'STANDARD')
    monkeypatch.setattr(w,'aws_clients',lambda *_a:pytest.fail('direct objects must not call AWS'))
    monkeypatch.setattr(w,'aws_operation_config',lambda *_a:pytest.fail('direct objects must not resolve credentials'))
    run(inv)
    assert inv.task.state=='SUCCEEDED' and inv.wave.status=='RESTORED'
    assert inv.received==['enqueue','transfer'] and not inv.jobs
    assert inv.session.scalar(select(func.count(m.ObjectRecord.id)).where(m.ObjectRecord.state=='RESTORED'))==1003


def test_legacy_accepted_job_is_not_resubmitted(inventory):
    inv=inventory;inv.add(1);inv.wave.batch_job_id='existing';inv.session.commit()
    with pytest.raises(w.RestoreSubmissionError,match='reconciliation'):run(inv)
    assert not inv.requests


def test_completion_report_is_streamed_and_preserves_raw_outcomes(inventory, monkeypatch):
    from botocore.response import StreamingBody
    from urllib.parse import quote
    from app import restore_completion_import as importer
    inv=inventory;inv.add(1003);run(inv)
    attempt=inv.session.scalar(select(m.RestoreAttempt))
    objects=inv.session.execute(select(m.ObjectRecord.object_key,m.ObjectRecord.version_id).order_by(m.ObjectRecord.id)).all()
    output=io.StringIO();writer=csv.writer(output)
    for key,version in objects:
        writer.writerow(['bucket',quote(key,safe='/'),version or '', 'succeeded','200','',''])
    # Preserve duplicate correction order and quoted multiline messages.
    key,version=objects[0]
    writer.writerow(['bucket',quote(key,safe='/'),version or '', 'failed','409','RestoreAlreadyInProgress','évidence\nquoted'])
    data=output.getvalue().encode()
    sizes=[]
    class Body(StreamingBody):
        def read(self, amt=None):
            sizes.append(amt)
            assert amt is not None and amt>=0, 'no full CSV read'
            return super().read(amt)
    def get(**args):
        raw=json.dumps({'Results':[{'Key':'report.csv'}]}).encode() if args['Key']=='manifest.json' else data
        return {'Body':Body(io.BytesIO(raw),len(raw)), 'ETag':'"report-etag"'}
    s3=SimpleNamespace(get_object=get,get_paginator=lambda *_a:SimpleNamespace(paginate=lambda **_kw:[{'Contents':[{'Key':'manifest.json'}]}]))
    counts=[];original=importer._packet
    def packet(*args):
        counts.append(len(args[3]));return original(*args)
    monkeypatch.setattr(importer,'_packet',packet)
    ok,metrics=w.import_completion_report(inv.session,s3,{'control_bucket':'control','control_prefix':'raijin'},attempt)
    inv.session.commit()
    assert ok and metrics==dict(list_requests=1,get_requests=2) and max(counts)<=500
    assert attempt.report_manifest_key=='manifest.json'
    diagnosis=m.restore_result_diagnostics(inv.session,attempt.id)
    assert diagnosis['raw_succeeded']==1002 and diagnosis['accepted_equivalent']==1
    assert not diagnosis['action_required'] and diagnosis['reasons'][0]['message']=='évidence\nquoted'
    before=inv.session.scalar(select(func.count(m.RestoreObjectResult.id)))
    w.import_completion_report(inv.session,s3,{'control_bucket':'control','control_prefix':'raijin'},attempt)
    inv.session.commit()
    assert inv.session.scalar(select(func.count(m.RestoreObjectResult.id)))==before==1003


def test_availability_walk_checkpoints_bounded_pages_and_survives_restart(inventory, monkeypatch):
    inv=inventory;inv.add(1003);run(inv)
    inv.task=inv.session.scalar(select(m.Task).where(m.Task.kind=='POLL_RESTORE'))
    inv.task.state='RUNNING';inv.task.worker_id=w.WORKER_ID
    attempt=inv.session.scalar(select(m.RestoreAttempt))
    attempt.completed_at=w.utcnow();attempt.report_manifest_key='manifest.json'
    inv.session.commit()
    monkeypatch.setattr(w,'aws_clients',lambda *_a:(object(),object(),'123456789012'))
    monkeypatch.setattr(w.time,'sleep',lambda _delay:None)
    calls=[];crashed=[]
    def head(_s3,_source,objects,progress_callback):
        assert len(objects)<=500
        calls.append([obj.id for obj in objects])
        ready={obj.id:None for obj in objects}
        metrics=dict(requests=len(objects),throttle_retries=0,elapsed_seconds=1.0)
        progress_callback(metrics,ready)
        if not crashed:
            crashed.append(True);raise Crash()
        return ready,metrics
    monkeypatch.setattr(w,'restored_pending_archives_from_head',head)
    with pytest.raises(Crash):w.poll_restore(inv.session,inv.task,inv.settings)
    inv.session.rollback()
    assert inv.session.scalar(select(func.count(m.ObjectRecord.id)).where(m.ObjectRecord.state=='RESTORED'))==500
    w.poll_restore(inv.session,inv.task,inv.settings)
    assert inv.task.state=='SUCCEEDED' and inv.wave.status=='RESTORED'
    assert len({identity for page in calls for identity in page})==1003
    assert sum(map(len,calls))==1003  # Already checkpointed readiness is not polled again.
    assert inv.wave.availability_head_requests==1003
    assert inv.wave.last_availability_poll_objects==503
    assert len(inv.jobs)==1


def test_pause_during_create_job_keeps_pause_and_records_accepted_job(inventory, monkeypatch):
    from sqlalchemy.orm import Session
    inv=inventory;inv.add(3)
    original=w.aws_clients(inv.settings,inv.source.aws_region,inv.source)
    def create(**kwargs):
        result=original[1].create_job(**kwargs)
        with Session(inv.session.get_bind()) as operator:
            operator.execute(update(m.Wave).where(m.Wave.id==inv.wave.id).values(status='PAUSED'))
            operator.execute(update(m.Task).where(m.Task.id==inv.task.id).values(state='PAUSED'))
            operator.commit()
        return result
    monkeypatch.setattr(w,'aws_clients',lambda *_a:(original[0],SimpleNamespace(create_job=create),original[2]))
    with pytest.raises(prep.SubmissionHeld):run(inv)
    inv.session.expire_all()
    assert inv.wave.status=='PAUSED' and inv.task.state=='PAUSED'
    assert inv.wave.batch_job_id=='job-1'
    assert receipt(inv)['families']['GLACIER']['phase']=='AWS_ACCEPTED'
    assert len(inv.jobs)==1


def test_corrupt_frozen_request_cannot_make_a_new_paid_call(inventory, monkeypatch):
    inv=inventory;inv.add(3)
    original=w.aws_clients(inv.settings,inv.source.aws_region,inv.source)
    def ambiguous(**kwargs):
        original[1].create_job(**kwargs)
        raise TimeoutError()
    monkeypatch.setattr(w,'aws_clients',lambda *_a:(original[0],SimpleNamespace(create_job=ambiguous),original[2]))
    with pytest.raises(w.RestoreSubmissionError):run(inv)
    context=json.loads(inv.session.scalar(select(store.preparations.c.context_json)))
    context['requests']['GLACIER']['Manifest']['Location']['ETag']='changed'
    inv.session.execute(update(store.preparations).values(context_json=json.dumps(context)))
    inv.session.commit()
    with pytest.raises(w.RestoreSubmissionError,match='differs from receipt'):run(inv)
    assert len(inv.requests)==len(inv.jobs)==1


def test_missing_outcomes_are_not_treated_as_zero_or_full_acceptance(inventory, monkeypatch):
    from sqlalchemy import delete
    inv=inventory;inv.add(3);run(inv)
    attempt=inv.session.scalar(select(m.RestoreAttempt))
    identity=inv.session.scalar(select(m.RestoreObjectResult.id).limit(1))
    inv.session.execute(delete(m.RestoreObjectResult).where(m.RestoreObjectResult.id==identity))
    inv.session.execute(update(m.RestoreObjectResult).values(task_status='SUCCEEDED'))
    inv.task=inv.session.scalar(select(m.Task).where(m.Task.kind=='POLL_RESTORE'))
    inv.task.state='RUNNING';inv.task.worker_id=w.WORKER_ID;inv.session.commit()
    monkeypatch.setattr(w,'aws_clients',lambda *_a:(object(),SimpleNamespace(describe_job=lambda **_kw:{'Job':{'Status':'Complete'}}),'123456789012'))
    monkeypatch.setattr(w,'import_completion_report',lambda *_a,**_kw:(True,dict(list_requests=1,get_requests=1)))
    monkeypatch.setattr(w,'restored_pending_archives_from_head',lambda *_a,**_kw:pytest.fail('unproven membership cannot be accepted'))
    w.poll_restore(inv.session,inv.task,inv.settings)
    assert inv.task.state=='READY' and '2/3' in inv.task.error
    assert not attempt.completed_at and len(inv.jobs)==1


def test_dedicated_sei_entrypoint_retries_ambiguous_job_with_same_request(inventory, monkeypatch):
    from contextlib import contextmanager
    from app import restore_execution as execution
    inv=inventory;inv.add(3)
    @contextmanager
    def factory():yield inv.session
    monkeypatch.setattr(execution,'SessionLocal',factory)
    monkeypatch.setattr(execution,'runtime_settings',lambda _s:inv.settings)
    monkeypatch.setattr(execution,'claim_task',lambda *_a:inv.task)
    original=w.aws_clients(inv.settings,inv.source.aws_region,inv.source)
    def create(**kwargs):
        result=original[1].create_job(**kwargs)
        if len(inv.requests)==1:raise TimeoutError()
        return result
    monkeypatch.setattr(w,'aws_clients',lambda *_a:(original[0],SimpleNamespace(create_job=create),original[2]))
    execution.run_once.__wrapped__()
    assert inv.task.state=='READY' and inv.task.failure_count==1 and len(inv.jobs)==1
    inv.task.state='RUNNING';inv.task.worker_id=w.WORKER_ID;inv.session.commit()
    execution.run_once.__wrapped__()
    assert inv.task.state=='SUCCEEDED' and len(inv.uploads)==1 and len(inv.requests)==2
    assert inv.requests[0]==inv.requests[1] and len(inv.jobs)==1


def test_held_terminal_task_is_retired_without_reclaim_loop(inventory):
    inv=inventory;inv.wave.status='COMPLETED';inv.session.commit()
    prep.release_held(inv.session,inv.task,w)
    inv.session.refresh(inv.task)
    assert inv.task.state=='CANCELLED' and not inv.jobs


def test_manifest_at_wave_118_scale_has_bounded_python_allocation(record_property):
    import tracemalloc
    count=267880
    class Rows:
        closed=False
        def __iter__(self):
            for identity in range(count):
                yield f'files/{identity:09d}-'+('x'*180), 'version' if identity%2 else None
        def close(self):self.closed=True
    rows=Rows()
    session=SimpleNamespace(execute=lambda _query:rows)
    attempt=SimpleNamespace(id=1,expected_objects=count)
    tracemalloc.start()
    try:
        with prep._manifest(session,attempt,'bucket',True) as body:
            assert body._rolled
            lines=0
            while chunk:=body.read(65536):lines+=chunk.count(b'\n')
        _current,peak=tracemalloc.get_traced_memory()
    finally:tracemalloc.stop()
    assert rows.closed and lines==count and peak<8*1024*1024
    record_property('sei_manifest_scale',json.dumps(dict(objects=count,peak_python_bytes=peak,
        spool_memory_limit_bytes=prep.SPOOL_BYTES,scope='manifest path only; synthetic lazy rows, not full worker/SDK RSS')))
