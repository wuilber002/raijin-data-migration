"""Sei bounded preparation, durable resume and exact paid request identity."""
import copy
import csv
import io
import json
from contextlib import contextmanager, nullcontext
from datetime import timedelta
from types import SimpleNamespace

import pytest
from sqlalchemy import event, func, insert, select, update
from sqlalchemy.orm import Session

from app import main as m, real_worker as w
from app import restore_submission as prep, restore_submission_state as store
from test_restored_transfer_priority import session


class Crash(BaseException):
    pass


@pytest.fixture
def inventory(session, monkeypatch):
    with session.get_bind().begin() as connection:
        store.install(connection)
        w.maintenance.locked_control(connection)
    settings = m.RuntimeSettings(id=1)
    connection = m.AwsConnection(label='test-restore', secret_ocid='test-secret',
        aws_account_id='123456789012', default_region='us-east-1', control_bucket='control')
    profile = m.AwsConnectionRegion(aws_connection=connection, aws_region='us-east-1',
        control_bucket='control', active=True, s3_addressing_style='auto')
    source = m.Source(name='bounded', s3_bucket='bucket', aws_region='us-east-1',
        aws_bucket_region='us-east-1', aws_connection=connection, aws_connection_region=profile,
        destination_bucket='destination')
    m.freeze_source_endpoint_configuration(source, connection)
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
    monkeypatch.setattr(w, 'aws_clients', lambda *_a, **_kw: (SimpleNamespace(put_object=put), SimpleNamespace(create_job=create), '123456789012'))
    monkeypatch.setattr(w, 'aws_operation_config', lambda *_a, **_kw: dict(control_bucket='control', control_prefix='raijin', batch_role_arn='role',
        access_key_id='PRIVATE-KEY', secret_access_key='PRIVATE-SECRET'))
    monkeypatch.setattr(w, 'validate_restore_preflight', lambda *_a, **_kw: None)
    monkeypatch.setattr(w, 'capture_source_completion_estimate', lambda *_a, **_kw: None)
    monkeypatch.setattr(w, 'task_lease_heartbeat', lambda *_a, **_kw: nullcontext())
    monkeypatch.setattr(w, 'enqueue_available_transfer_objects', lambda *_a, **_kw: received.append('enqueue'))
    monkeypatch.setattr(w, 'ensure_transfer_task', lambda *_a, **_kw: received.append('transfer'))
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


def _express_wave(inv, monkeypatch, responses):
    from app import express_import as p
    db = inv.session
    inv.add(len(responses))
    records = list(db.scalars(select(m.ObjectRecord).order_by(m.ObjectRecord.id)))
    from test_express_priority import snapshot
    inv.source.migration_project = m.MigrationProject(name='p0')
    pipeline = m.DynamicPipelineRun(source_id=inv.source.id, planner_version=p.PLANNER,
        scheduled_restores=True, status='IN_PROGRESS', restore_days=inv.wave.restore_days,
        restore_tier=inv.wave.restore_tier)
    db.add(m.RuntimeLaneControlState(id=1, approved_workers=1, effective_worker_cap=1))
    monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: snapshot(m.utcnow()))
    monkeypatch.setattr(m, 'global_restore_expiry_preflight', lambda *a, **kw: {'safe':True})
    db.add(pipeline)
    db.flush()
    config = m.wave_configurations.record(db, inv.source, 'import-pipeline', {}, run=pipeline)
    inv.wave.pipeline_run_id = pipeline.id
    inv.wave.creation_configuration_id = config.id
    inv.wave.planner_mode = 'P0_IMPORT'
    db.execute(p.active.insert().values(slot=1, wave_id=inv.wave.id, run_id=pipeline.id))
    db.execute(p.approvals.insert().values(run_id=pipeline.id, source_id=inv.source.id,
        configuration_id=config.id, revision=config.revision, scope='a'*64, actor_id=1, created_at=w.utcnow()))
    for i, obj in enumerate(records):
        obj.etag = 'tag'
        obj.planned_transfer_seconds = 1
        db.add(m.ImportPipelineItem(pipeline_run_id=pipeline.id, object_id=obj.id, sequence=i+1, wave_id=inv.wave.id))
        db.execute(p.members.insert().values(run_id=pipeline.id, object_id=obj.id, identity=p.identity(inv.source,obj)))
    db.commit()
    answers = {obj.object_key:dict(ETag='tag', ContentLength=1, VersionId=obj.version_id,
                                  StorageClass=obj.storage_class, **reply)
               for obj,reply in zip(records,responses)}
    s3, batch, account = w.aws_clients()
    s3.head_object = lambda **kw:answers[kw['Key']]
    monkeypatch.setattr(w, 'aws_clients', lambda *_args: (s3,batch,account))
    return records


@pytest.mark.parametrize('hold', ['project', 'source', 'global', 'route'])
def test_p0_stops_before_restore_on_late_hold(inventory, monkeypatch, hold):
    from app.express_import_restore import guard
    from app.restore_submission import ExpressScopeHeld
    inv = inventory
    _express_wave(inv, monkeypatch, [{}, {}])
    guard(inv.session, inv.wave.id)
    if hold == 'route':
        inv.session.add(m.Source(name='peer', s3_bucket='other', aws_region='us-east-1',
                                 destination_bucket=inv.source.destination_bucket))
    else:
        owner = {'project':inv.source.migration_project, 'source':inv.source, 'global':inv.settings}[hold]
        owner.continuous_transfer_drain_requested = True
    inv.session.commit()
    with pytest.raises(ExpressScopeHeld):
        guard(inv.session, inv.wave.id)
    assert not inv.requests


def test_two_archives_from_confirmed_import_to_single_batch(inventory, monkeypatch):
    from app import express_import_sequence as sequence
    from test_express_import import request_for
    from test_express_priority import snapshot
    from test_wave_configurations import imported

    inv = inventory
    db, source = inv.session, inv.source
    inv.wave.status = 'COMPLETED'
    inv.task.state = 'COMPLETED'
    source.migration_project = m.MigrationProject(name='shared')
    db.add(m.RuntimeLaneControlState(id=1, approved_workers=1, effective_worker_cap=1))
    objects = [m.ObjectRecord(source_id=source.id, object_key=f'folder/file{i}', size_bytes=6,
               storage_class='DEEP_ARCHIVE', state='DISCOVERED', etag='tag') for i in range(3)]
    db.add_all(objects)
    db.commit()
    monkeypatch.setattr(m, 'release_dynamic_restore_horizon', lambda *_: 0)
    monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: snapshot(m.utcnow()))
    monkeypatch.setattr(m, 'global_restore_expiry_preflight', lambda *a, **kw: dict(safe=True, candidate_bytes=12))
    normal, _ = imported(db, source, objects[2:])
    payload = request_for(source, objects[:2])
    payload.approved_import_scope = m.preview_prioritized_wave_import(source.id, payload, session=db)['express']['scope']
    request = SimpleNamespace(state=SimpleNamespace(console_principal=dict(id=1, role=m.ConsoleRole.ADMIN)))
    result = m.create_import_continuous_pipeline(source.id, payload, db, request)
    pipeline = db.get(m.DynamicPipelineRun, result['pipeline_run_id'])
    wave = sequence.advance(db, pipeline, inv.settings)
    db.commit()
    assert wave and wave.restore_days == 3 and wave.restore_tier == 'STANDARD'
    w.release_dynamic_restore_horizon(db, inv.settings)
    task = db.query(m.Task).filter_by(wave_id=wave.id).one()
    assert task.kind == 'SUBMIT_BATCH_RESTORE'
    task.worker_id, task.state = w.WORKER_ID, 'RUNNING'
    db.commit()
    s3, batch, account = w.aws_clients()
    s3.head_object = lambda **kw:dict(ETag='tag', ContentLength=6, StorageClass='DEEP_ARCHIVE')
    monkeypatch.setattr(w, 'aws_clients', lambda *_args: (s3, batch, account))
    w.submit_restore(db, task, inv.settings)
    db.expire_all()
    assert len(inv.requests) == 1
    assert set(db.scalars(select(m.RestoreObjectResult.object_id))) == {o.id for o in objects[:2]}
    assert objects[2].wave_id != wave.id and normal.status not in ('HISTORICAL', 'COMPLETED')


def test_p0_restore_crosses_s3_page_without_splitting_paid_request(inventory, monkeypatch):
    from app.express_import_plan import S3_PAGE
    records = _express_wave(inventory, monkeypatch, [{}] * (S3_PAGE + 1))
    run(inventory)
    assert len(inventory.requests) == len(inventory.uploads) == 1
    inventory.session.expire_all()
    assert all(row.state == 'RESTORE_REQUESTED' for row in records)


def test_p0_restart_during_final_head_rechecks_manifest(inventory, monkeypatch):
    from app.express_import_plan import S3_PAGE
    inv = inventory
    records = _express_wave(inv, monkeypatch, [{}] * (S3_PAGE + 1))
    s3 = w.aws_clients()[0]
    head = s3.head_object
    checked = []
    def interrupted(**kwargs):
        if inv.uploads:
            checked.append(kwargs['Key'])
            if len(checked) == S3_PAGE + 1:
                raise Crash()
        return head(**kwargs)
    monkeypatch.setattr(s3, 'head_object', interrupted)
    with pytest.raises(Crash):
        run(inv)
    inv.session.rollback()
    inv.session.expire_all()
    assert not inv.requests and len(inv.uploads) == 1
    assert receipt(inv)['families']['GLACIER']['issue_started'] is False
    run(inv)
    assert checked == [obj.object_key for obj in records] * 2
    assert len(inv.uploads) == len(inv.requests) == len(inv.jobs) == 1
    assert inv.task.state == 'SUCCEEDED'


def test_p0_stops_when_another_worker_advances_between_head_pages(inventory, monkeypatch):
    from app.express_import_plan import S3_PAGE
    inv = inventory
    _express_wave(inv, monkeypatch, [{}] * (S3_PAGE + 1))
    load = prep._load
    def concurrent_resume(db, task, worker):
        if inv.uploads:
            row = receipt(inv)
            family = row['families']['GLACIER']
            if family['phase'] == 'MANIFEST_READY' and not family['issue_started']:
                if getattr(concurrent_resume, 'seen', False):
                    family['issue_started'] = True
                    db.execute(update(store.preparations).where(store.preparations.c.task_id == task.id)
                               .values(progress_json=json.dumps(row)))
                    db.commit()
                concurrent_resume.seen = True
        return load(db, task, worker)
    monkeypatch.setattr(prep, '_load', concurrent_resume)
    with pytest.raises(prep.SubmissionHeld, match='checkpoint changed'):
        run(inv)
    assert not inv.requests
    assert receipt(inv)['families']['GLACIER']['issue_started']


def test_p0_mixed_existing_copy_and_new_restore(inventory, monkeypatch):
    inv=inventory
    current, archived = _express_wave(inv, monkeypatch, [
        dict(Restore='ongoing-request="false", expiry-date="Sun, 01 Jan 2040 00:00:00 GMT"'), {}])
    run(inv)
    inv.session.expire_all()
    assert current.state=='RESTORED' and current.restore_expires_at.year==2040
    assert archived.state=='RESTORE_REQUESTED'
    assert len(inv.requests)==1
    assert list(inv.session.scalars(select(m.RestoreObjectResult.object_id)))==[archived.id]


@pytest.mark.parametrize('change', ['capacity', 'version', 'restoring', 'unsafe'])
def test_p0_manifest_rechecked_before_first_paid_request(inventory, monkeypatch, change):
    inv = inventory
    obj, = _express_wave(inv, monkeypatch, [{}])
    s3 = w.aws_clients()[0]
    upload = s3.put_object
    original = m.express_priority.published

    def after_manifest(**kwargs):
        result = upload(**kwargs)
        if change == 'version':
            inv.session.execute(update(m.ObjectRecord).where(m.ObjectRecord.id == obj.id).values(etag='new'))
        elif change == 'restoring':
            head = s3.head_object
            s3.head_object = lambda **kw: dict(head(**kw), Restore='ongoing-request="true"')
        elif change == 'unsafe':
            monkeypatch.setattr(m, 'global_restore_expiry_preflight', lambda *a, **kw: {'safe':False})
        else:
            monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: None)
        return result

    s3.put_object = after_manifest
    with pytest.raises({'version':prep.ExpressScopeHeld, 'restoring':prep.ImportEvidenceHeld}.get(
            change, prep.ExpressCapacityHeld)):
        run(inv)
    assert not inv.requests and len(inv.uploads) == 1
    if change == 'capacity':
        inv.session.rollback()
        monkeypatch.setattr(m.express_priority, 'published', original)
        run(inv)
        assert len(inv.requests) == len(inv.uploads) == 1


def test_p0_rechecks_forecast_against_earlier_expiry_before_issue(inventory, monkeypatch):
    _express_wave(inventory, monkeypatch, [{}])
    inventory.wave.predicted_transfer_seconds = 601
    inventory.session.commit()
    with pytest.raises(prep.ExpressCapacityHeld, match='INSUFFICIENT_SLACK'):
        run(inventory)
    assert not inventory.requests and len(inventory.uploads) == 1


def test_p0_fresh_session_reconciles_lost_create_response_with_same_token(inventory, monkeypatch):
    inv = inventory
    _express_wave(inv, monkeypatch, [{}, {}])
    session = inv.session
    task_id = inv.task.id
    batch = w.aws_clients()[1]
    create = batch.create_job

    def lose_response(**kwargs):
        create(**kwargs)
        raise Crash()

    monkeypatch.setattr(batch, 'create_job', lose_response)
    with pytest.raises(Crash):
        run(inv)
    session.rollback()
    assert receipt(inv)['families']['GLACIER']['issue_started']
    session.rollback()
    monkeypatch.setattr(batch, 'create_job', create)
    with Session(session.get_bind()) as restarted:
        task = restarted.get(m.Task, task_id)
        w.submit_restore(restarted, task, restarted.get(m.RuntimeSettings, 1))
        assert task.state == 'SUCCEEDED'
        assert task.wave.batch_job_id == 'job-1'
        assert list(restarted.scalars(select(m.ObjectRecord.state))) == ['RESTORE_REQUESTED'] * 2
    assert len(inv.uploads) == len(inv.jobs) == 1
    assert len(inv.requests) == 2 and inv.requests[0] == inv.requests[1]


def test_p0_in_progress_no_duplicate(inventory, monkeypatch):
    inv=inventory
    _express_wave(inv, monkeypatch, [dict(Restore='ongoing-request="true"')])
    with pytest.raises(prep.ImportEvidenceHeld, match='P0_IN_PROGRESS'):
        run(inv)
    assert not inv.requests and not inv.uploads


def test_unaligned_route_blocks_new_restore_calls_before_any_aws_io(inventory, monkeypatch):
    inv=inventory;inv.add(2)
    inv.source.aws_bucket_region=None;inv.session.commit()
    monkeypatch.setattr(w,'aws_clients',lambda *_a,**_kw:pytest.fail('AWS não deve ser consultada'))
    monkeypatch.setattr(w,'aws_operation_config',lambda *_a,**_kw:pytest.fail('Credenciais não devem ser carregadas'))
    with pytest.raises(prep.SubmissionHeld):run(inv)
    inv.session.rollback()
    assert not inv.requests and not inv.uploads
    assert inv.session.scalar(select(func.count(m.RestoreAttempt.id))) == 0
    assert inv.session.scalar(select(func.count(m.ObjectRecord.id)).where(
        m.ObjectRecord.state=='WAVE_ASSIGNED')) == 2


def test_tiering_classification_rechecks_before_each_batch(monkeypatch):
    calls, checks = [], []
    source = SimpleNamespace(s3_bucket='bucket', aws_connection=SimpleNamespace(
        restore_poll_requests_per_second=1, restore_poll_concurrency=1))
    objects = [SimpleNamespace(id=i, object_key=str(i), version_id=None,
        storage_class='INTELLIGENT_TIERING') for i in range(3)]
    s3 = SimpleNamespace(head_object=lambda **kw: calls.append(kw['Key']) or {})
    def check():
        checks.append(1)
        if len(checks) == 2:
            raise prep.RegionRouteHeld('route changed')
    monkeypatch.setattr(w.time, 'sleep', lambda _seconds: None)
    with pytest.raises(prep.RegionRouteHeld):
        w.classify_intelligent_tiering_access(s3, source, objects, before_batch=check)
    assert len(checks) == 2 and calls == ['0']


def test_tiering_region_hold_is_not_wrapped_as_aws_failure(inventory, monkeypatch):
    inv = inventory
    inv.add(2, 'INTELLIGENT_TIERING')
    def classify(_s3, _source, _objects, *, before_batch):
        before_batch()
        raise prep.RegionRouteHeld('route changed')
    monkeypatch.setattr(w, 'classify_intelligent_tiering_access', classify)
    with pytest.raises(prep.RegionRouteHeld):
        run(inv)
    inv.session.rollback()
    assert not inv.requests and not inv.uploads


def test_tiering_restore_stops_after_route_changes_between_head_batches(inventory, monkeypatch):
    inv = inventory
    inv.add(3, 'INTELLIGENT_TIERING')
    inv.source.aws_connection.restore_poll_requests_per_second = 1
    inv.source.aws_connection.restore_poll_concurrency = 1
    inv.session.commit()
    heads, checks = [], []
    s3 = SimpleNamespace(head_object=lambda **kw: heads.append(kw['Key']) or {})
    monkeypatch.setattr(w, 'aws_clients', lambda *_a, **_kw: (s3, None, '123456789012'))
    monkeypatch.setattr(w.time, 'sleep', lambda _seconds: None)
    original = prep._check_region_before_cloud
    def check(session, source_id):
        checks.append(1)
        # One outer check, then one immediately before each HeadObject batch.
        if len(checks) == 3:
            if session.bind.dialect.name == 'postgresql':
                with Session(session.bind) as other:
                    other.get(m.AwsConnectionRegion, inv.source.aws_connection_region_id).active = False
                    other.commit()
            else:
                inv.source.aws_connection_region.active = False
                session.flush()
        return original(session, source_id)
    monkeypatch.setattr(prep, '_check_region_before_cloud', check)
    with pytest.raises(prep.RegionRouteHeld):
        run(inv)
    inv.session.rollback()
    assert len(heads) == 1 and len(checks) == 3
    assert not inv.requests and not inv.uploads
    assert inv.session.scalar(select(func.count(m.RestoreAttempt.id))) == 0
    assert inv.session.scalar(select(func.count(m.ObjectRecord.id)).where(
        m.ObjectRecord.state == 'WAVE_ASSIGNED')) == 3
    profile = inv.session.get(m.AwsConnectionRegion, inv.source.aws_connection_region_id)
    inv.session.refresh(profile)
    profile.active = True
    inv.session.commit()
    monkeypatch.setattr(prep, '_check_region_before_cloud', original)
    run(inv)
    assert len(heads) == 4  # the uncommitted first page is intentionally re-read
    assert inv.session.scalar(select(func.count(m.ObjectRecord.id)).where(
        m.ObjectRecord.state == 'RESTORED')) == 3
    assert not inv.requests and not inv.uploads


def test_region_change_during_manifest_build_prevents_upload(inventory, monkeypatch):
    inv = inventory
    inv.add(3)
    original = prep._manifest
    @contextmanager
    def manifest(*args, **kwargs):
        with original(*args, **kwargs) as body:
            if inv.session.bind.dialect.name == 'postgresql':
                with Session(inv.session.bind) as other:
                    other.get(m.AwsConnectionRegion, inv.source.aws_connection_region_id).active = False
                    other.commit()
            else:
                inv.source.aws_connection_region.active = False
                inv.session.flush()
            yield body
    monkeypatch.setattr(prep, '_manifest', manifest)
    with pytest.raises(prep.RegionRouteHeld):
        run(inv)
    inv.session.rollback()
    assert not inv.uploads and not inv.requests
    assert inv.session.scalar(select(func.count(m.RestoreAttempt.id))) == 1
    attempt = inv.session.scalar(select(m.RestoreAttempt))
    assert attempt.job_id is None and attempt.manifest_etag is None
    profile = inv.session.get(m.AwsConnectionRegion, inv.source.aws_connection_region_id)
    inv.session.refresh(profile)
    profile.active = True
    inv.session.commit()
    monkeypatch.setattr(prep, '_manifest', original)
    run(inv)
    assert len(inv.uploads) == len(inv.requests) == len(inv.jobs) == 1
    assert inv.session.scalar(select(func.count(m.RestoreAttempt.id))) == 1


def test_region_hold_parks_only_owned_task_without_repeated_events(inventory):
    inv=inventory;inv.add(2)
    inv.task.attempts=1;inv.source.aws_bucket_region=None;inv.session.commit()
    with pytest.raises(prep.RegionRouteHeld):run(inv)
    prep.release_region_held(inv.session,inv.task,w)
    inv.session.refresh(inv.task)
    assert inv.task.state=='READY' and inv.task.worker_id is None and inv.task.lease_expires_at is None
    assert inv.task.attempts==0 and inv.task.error.startswith('Restore aguardando')
    assert inv.session.scalar(select(func.count(m.Event.id)).where(m.Event.kind=='RESTORE_SUBMISSION_REGION_HELD'))==1
    inv.task.state='RUNNING';inv.task.worker_id=w.WORKER_ID;inv.task.attempts=1;inv.session.commit()
    prep.release_region_held(inv.session,inv.task,w)
    assert inv.session.scalar(select(func.count(m.Event.id)).where(m.Event.kind=='RESTORE_SUBMISSION_REGION_HELD'))==1
    inv.task.state='RUNNING';inv.task.worker_id='other-worker';inv.session.commit()
    prep.release_region_held(inv.session,inv.task,w)
    inv.session.refresh(inv.task)
    assert inv.task.state=='RUNNING' and inv.task.worker_id=='other-worker'
    inv.task.worker_id=w.WORKER_ID;inv.wave.status='PAUSED';inv.session.commit()
    prep.release_region_held(inv.session,inv.task,w)
    inv.session.refresh(inv.task);inv.session.refresh(inv.wave)
    assert inv.task.state=='RUNNING' and inv.wave.status=='PAUSED'


def test_region_changes_during_create_job_do_not_discard_accepted_receipt(inventory, monkeypatch):
    inv=inventory;inv.add(2)
    s3,control,account=w.aws_clients(None,None,None)
    create=control.create_job
    def accept_then_change(**kwargs):
        response=create(**kwargs)
        inv.source.aws_bucket_region=None
        return response
    monkeypatch.setattr(control,'create_job',accept_then_change)
    monkeypatch.setattr(w,'aws_clients',lambda *_a,**_kw:(s3,control,account))
    run(inv)
    inv.session.expire_all()
    attempt=inv.session.scalar(select(m.RestoreAttempt))
    assert attempt.job_id == 'job-1' and inv.wave.batch_job_id == 'job-1'
    assert inv.session.scalar(select(func.count(m.Task.id)).where(m.Task.kind=='POLL_RESTORE')) == 1
    assert inv.session.get(m.Source,inv.source.id).aws_bucket_region is None


def test_concurrent_region_change_during_accepted_job_keeps_receipt(inventory, monkeypatch):
    inv=inventory
    if inv.session.get_bind().dialect.name != 'postgresql':
        pytest.skip('Requires independent PostgreSQL transactions')
    inv.add(2)
    s3,control,account=w.aws_clients(None,None,None)
    create=control.create_job
    def accept_while_route_changes(**kwargs):
        response=create(**kwargs)
        with Session(inv.session.get_bind()) as other:
            other.execute(update(m.Source).where(m.Source.id==inv.source.id).values(aws_bucket_region=None))
            other.commit()
        return response
    monkeypatch.setattr(control,'create_job',accept_while_route_changes)
    monkeypatch.setattr(w,'aws_clients',lambda *_a,**_kw:(s3,control,account))
    run(inv)
    inv.session.expire_all()
    assert inv.session.scalar(select(m.RestoreAttempt.job_id)) == 'job-1'
    assert inv.session.get(m.Wave,inv.wave.id).batch_job_id == 'job-1'
    assert inv.session.scalar(select(func.count(m.Task.id)).where(m.Task.kind=='POLL_RESTORE')) == 1
    assert inv.session.get(m.Source,inv.source.id).aws_bucket_region is None


def test_concurrent_region_change_preserves_first_job_and_holds_next_family(inventory, monkeypatch):
    inv=inventory
    if inv.session.get_bind().dialect.name != 'postgresql':
        pytest.skip('Requires independent PostgreSQL transactions')
    inv.add(1);inv.add(1,'INTELLIGENT_TIERING',10)
    monkeypatch.setattr(w,'classify_intelligent_tiering_access',lambda _s3,_source,objects,**_kw: (
        {obj.id:'ARCHIVE_ACCESS' for obj in objects},
        dict(requests=len(objects),archive_access=len(objects),deep_archive_access=0,direct_access=0)))
    s3,control,account=w.aws_clients(None,None,None)
    create=control.create_job
    def accept_while_route_changes(**kwargs):
        response=create(**kwargs)
        with Session(inv.session.get_bind()) as other:
            other.execute(update(m.Source).where(m.Source.id==inv.source.id).values(aws_bucket_region=None))
            other.commit()
        return response
    monkeypatch.setattr(control,'create_job',accept_while_route_changes)
    monkeypatch.setattr(w,'aws_clients',lambda *_a,**_kw:(s3,control,account))
    with pytest.raises(prep.RegionRouteHeld):run(inv)
    prep.release_region_held(inv.session,inv.task,w)
    inv.session.expire_all()
    jobs=list(inv.session.scalars(select(m.RestoreAttempt.job_id).where(m.RestoreAttempt.job_id.is_not(None))))
    assert jobs == ['job-1'] and len(inv.requests) == 1
    assert inv.session.get(m.Wave,inv.wave.id).batch_job_id == 'job-1'
    assert inv.session.get(m.Task,inv.task.id).state == 'READY'


def test_large_mixed_wave_uses_bounded_pages_streamed_manifest_and_two_families(inventory, monkeypatch):
    inv=inventory
    inv.add(1101); inv.add(2, 'INTELLIGENT_TIERING', 2000); inv.add(3, 'STANDARD', 3000)
    monkeypatch.setattr(prep, 'SPOOL_BYTES', 64)
    packets=[]
    original=prep._objects
    def page(*args, **kwargs):
        result=original(*args, **kwargs); packets.append(len(result)); return result
    monkeypatch.setattr(prep, '_objects', page)
    def classify(_s3,_source,objects,**_kw):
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
    monkeypatch.setattr(w,'aws_clients',lambda *_a, **_kw:(original[0],SimpleNamespace(create_job=ambiguous),original[2]))
    with pytest.raises(w.RestoreSubmissionError) as failure: run(inv)
    assert w.classify_task_error(failure.value)[0]=='retry'
    assert receipt(inv)['families']['GLACIER']['phase']=='MANIFEST_READY'
    run(inv)
    assert len(inv.jobs)==1 and len(inv.requests)==2 and inv.requests[0]==inv.requests[1]
    assert len(inv.uploads)==1 and inv.task.state=='SUCCEEDED'


def scheduled_pilot(inv, monkeypatch):
    from app import express_priority

    inv.session.add(run := m.DynamicPipelineRun(source_id=inv.source.id, status='SCHEDULED',
        scheduled_restores=True, target_max_bytes=10**12, target_transfer_seconds=10,
        max_objects=1000, restore_horizon_waves=2, restore_days=3, restore_tier='BULK'))
    inv.session.flush()
    inv.wave.pipeline_run_id = run.id
    inv.wave.restore_submission_deadline_at = m.utcnow() + timedelta(hours=1)
    inv.task.attempts = 1
    inv.session.commit()
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', True)
    monkeypatch.setattr(m, 'global_restore_expiry_preflight',
                        lambda *a, **kw: {'candidate_bytes': 3, 'safe': True})


@pytest.mark.parametrize('release', ['confirmed_parts', 'retry_at_grant_expiry'])
def test_sei_reuses_manifest_when_confirmed_express_parts_release_capacity(inventory, monkeypatch, release):
    from app import express_dispatch_control as control, express_priority
    from app.express_pilot_scope import ApprovedBatch
    from test_express_priority import pilot, snapshot

    inv = inventory
    inv.add(2)
    scheduled_pilot(inv, monkeypatch)
    db = inv.session
    source, wave, obj, item, _, _, point = pilot(db, monkeypatch)
    db.execute(m.incremental_pipeline.batch_runs.insert().values(
        run_id=wave.pipeline_run_id, job_id=11, priority=0))
    approval = ApprovedBatch(11, source.migration_project_id, source.id, 'approved/',
                             source.destination_bucket, source.destination_prefix, 1, item.size_bytes, 'e' * 64)
    monkeypatch.setattr(express_priority, 'APPROVED_BATCH', approval)
    monkeypatch.setattr(ApprovedBatch, 'matches', lambda self, session, **kw: self is approval)
    now = m.utcnow()
    monkeypatch.setattr(m, 'utcnow', lambda: now)
    point.update(snapshot(now))
    point['payload'].update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    point['payload']['occupancy']['additional_bytes'] = 0
    inv.wave.restore_days = 1
    db.execute(update(m.ObjectRecord).where(m.ObjectRecord.wave_id == inv.wave.id)
               .values(size_bytes=4_139_500_000_000))
    part = 512 * 1024**2
    item.state = 'MULTIPART_RESUME'
    obj.multipart_upload_marker, obj.multipart_part_size = 'marker', part
    obj.transfer_progress_bytes = 93 * part
    expires_at = now + control.TTL
    if release == 'retry_at_grant_expiry':
        monkeypatch.setattr(control, 'active_window', lambda *_a, **_kw: control.DispatchWindow(1, expires_at))
        item.retry_at = expires_at - timedelta(seconds=1)
    db.commit()
    with pytest.raises(prep.ExpressCapacityHeld, match='EXPRESS_PRESSURE') as held:
        run(inv)
    prep.release_submission_held(db, inv.task, w, held.value)
    assert not inv.requests and inv.task.attempts == inv.task.failure_count == 0
    if release == 'confirmed_parts':
        db.add_all(m.MultipartCheckpointPart(object_id=obj.id, part_number=n, size_bytes=part,
                   etag='etag', checksum_sha256=w.sha256_b64(b'test')) for n in range(1, 94))
    else:
        item.retry_at = expires_at
    inv.task.state, inv.task.worker_id = 'RUNNING', w.WORKER_ID
    db.commit()
    run(inv)
    assert inv.task.state == 'SUCCEEDED' and item.state == 'MULTIPART_RESUME'
    assert len(inv.uploads) == len(inv.requests) == len(inv.jobs) == 1
    if release == 'retry_at_grant_expiry':
        assert m.utc_timestamp(item.retry_at) == expires_at
        assert not item.attempts and not item.lease_token


def test_sei_waits_for_uncovered_reconciled_parts_before_issuing_restore(inventory, monkeypatch):
    from test_express_priority import reserve_reconciled_parts
    from app import express_window_reservation as windows

    inv = inventory
    inv.add(2)
    scheduled_pilot(inv, monkeypatch)
    inv.wave.restore_days = 1
    inv.session.execute(update(m.ObjectRecord).where(m.ObjectRecord.wave_id == inv.wave.id)
                        .values(size_bytes=4_139_900_000_000))
    item, _, grant = reserve_reconciled_parts(inv.session, monkeypatch)
    with pytest.raises(prep.ExpressCapacityHeld, match='RESTORE_RISK') as held:
        run(inv)
    assert not inv.requests and not receipt(inv)['families']['GLACIER']['issue_started']
    prep.release_submission_held(inv.session, inv.task, w, held.value)
    assert (inv.task.state, inv.task.attempts, inv.task.failure_count) == ('READY', 0, 0)
    # Simulate the reserving worker draining all parts; the original
    # manifest is now eligible without another upload or a duplicate job.
    obj = inv.session.get(m.ObjectRecord, item.object_id)
    obj.transfer_progress_bytes += grant.reserved_bytes
    assert obj.transfer_progress_bytes == obj.size_bytes
    assert windows.settle(inv.session, item.id, item.lease_token, grant.token)
    inv.task.state, inv.task.worker_id = 'RUNNING', w.WORKER_ID
    inv.session.commit()
    run(inv)
    assert inv.task.state == 'SUCCEEDED'
    assert len(inv.uploads) == len(inv.requests) == len(inv.jobs) == 1


@pytest.mark.parametrize('hold', ['EXPRESS_PRESSURE', 'UNKNOWN_BUDGET'])
def test_sei_rechecks_deferred_express_pressure_before_new_restore(inventory, monkeypatch, hold):
    from express_test_window import set_slack
    from test_express_priority import pilot, snapshot

    inv = inventory
    inv.add(3)
    scheduled_pilot(inv, monkeypatch)
    _, _, _, item, _, _, point = pilot(inv.session, monkeypatch)
    now = m.utcnow()
    monkeypatch.setattr(m, 'utcnow', lambda: now)
    point.update(snapshot(now))
    early = now + timedelta(days=1)
    set_slack(point['payload'], 300, size=8_250_000_000_000)
    point['payload']['occupancy']['additional_bytes'] = 0
    item.state, item.retry_at = 'RETRY_WAIT', early
    if hold == 'UNKNOWN_BUDGET':
        item.retry_at = early + timedelta(seconds=1)
        point['payload']['sample_at'] = now - timedelta(seconds=5)
    inv.session.commit()

    with pytest.raises(prep.ExpressCapacityHeld, match=hold) as held:
        run(inv)
    assert not inv.requests and not receipt(inv)['families']['GLACIER']['issue_started']
    prep.release_submission_held(inv.session, inv.task, w, held.value)
    assert (inv.task.state, inv.task.attempts, inv.task.failure_count) == ('READY', 0, 0)
    # A later retry and a fresh measurement allow the same preparation
    # to proceed without uploading a second manifest.
    point['payload']['sample_at'] = now
    item.retry_at = early + timedelta(seconds=1)
    inv.task.state, inv.task.worker_id = 'RUNNING', w.WORKER_ID
    inv.session.commit()
    run(inv)
    assert inv.task.state == 'SUCCEEDED' and item.state == 'RETRY_WAIT'
    assert len(inv.uploads) == len(inv.requests) == len(inv.jobs) == 1


def test_fresh_temporary_restore_waits_without_reupload_or_spending_retry(inventory, monkeypatch):
    from app import express_admission as admission

    inv = inventory
    inv.add(3)
    scheduled_pilot(inv, monkeypatch)
    decisions = iter([admission.Decision('RESTORE_RISK'), admission.Decision('WITHIN_CAPACITY', True)])
    checks = []

    def preflight(session, wave, size, due, *, legacy_safe, issuing_task_id):
        checks.append((wave.id, size, due, legacy_safe, issuing_task_id))
        assert not admission.awaiting_capture(session, {}, issuing_task_id=issuing_task_id)
        return next(decisions)

    monkeypatch.setattr(admission, 'preflight', preflight)
    with pytest.raises(prep.ExpressCapacityHeld, match='RESTORE_RISK') as error:
        run(inv)
    assert receipt(inv)['families']['GLACIER']['issue_started'] is False
    assert len(inv.uploads) == 1 and not inv.requests
    prep.release_submission_held(inv.session, inv.task, w, error.value)
    assert (inv.task.state, inv.task.attempts, inv.task.failure_count) == ('READY', 0, 0)
    assert not admission.awaiting_capture(inv.session, {})
    inv.task.state, inv.task.worker_id = 'RUNNING', w.WORKER_ID
    inv.session.commit()
    run(inv)
    assert checks == [(inv.wave.id, 3, False, True, inv.task.id)] * 2
    assert len(inv.uploads) == len(inv.requests) == 1
    assert inv.task.state == 'SUCCEEDED'


@pytest.mark.parametrize('legacy_receipt', [False, True])
def test_issuance_charges_only_frozen_temporary_membership(inventory, monkeypatch, legacy_receipt):
    from app import express_admission as admission

    inv = inventory
    inv.add(2)
    inv.add(1, storage='STANDARD', start=10)
    inv.add(1, storage='INTELLIGENT_TIERING', start=11)
    inv.session.execute(update(m.ObjectRecord).where(m.ObjectRecord.storage_class != 'DEEP_ARCHIVE')
                        .values(size_bytes=2 * 10**12))
    inv.session.commit()
    scheduled_pilot(inv, monkeypatch)
    monkeypatch.setattr(w, 'classify_intelligent_tiering_access',
        lambda _s3, _source, objects, **kwargs:
            ({obj.id: 'DEEP_ARCHIVE_ACCESS' for obj in objects},
             dict(requests=len(objects), archive_access=0, deep_archive_access=len(objects), direct_access=0)))
    saved = prep._save

    def stop_after_manifest(session, task, context, progress, worker):
        glacier = progress['families'].get('GLACIER', {})
        if glacier.get('issue_started') is False:
            assert glacier['size_bytes'] == 2
            if legacy_receipt:
                del glacier['size_bytes']
            saved(session, task, context, progress, worker)
            raise Crash()
        saved(session, task, context, progress, worker)

    def expiry_preflight(session, wave, **kwargs):
        assert kwargs['candidate_bytes'] == 2
        return {'safe': True}

    def admit(session, wave, size, due, **kwargs):
        assert size == 2 and not due
        return admission.Decision('WITHIN_CAPACITY', True)

    monkeypatch.setattr(m, 'global_restore_expiry_preflight', expiry_preflight)
    monkeypatch.setattr(admission, 'preflight', admit)
    monkeypatch.setattr(prep, '_save', stop_after_manifest)
    with pytest.raises(Crash):
        run(inv)
    assert not inv.requests and len(inv.uploads) == 1
    monkeypatch.setattr(prep, '_save', saved)
    run(inv)
    families = receipt(inv)['families']
    assert families['GLACIER']['size_bytes'] == 2
    assert families['INTELLIGENT_TIERING']['size_bytes'] == 2 * 10**12
    assert len(inv.uploads) == len(inv.requests) == 2
    assert inv.requests[0]['Operation']['S3InitiateRestoreObject']['ExpirationInDays'] == 3
    assert 'ExpirationInDays' not in inv.requests[1]['Operation']['S3InitiateRestoreObject']


@pytest.mark.parametrize('timing,reason', [
    ('expired', 'STALE_BUDGET'), ('expires_during_check', 'STALE_BUDGET'),
    ('inverted', 'UNKNOWN_BUDGET'),
])
def test_sei_checks_fresh_budget_then_preserves_successful_submission_fence(inventory, monkeypatch, timing, reason):
    from app import express_admission as admission, restore_execution as execution
    from test_express_priority import pilot

    inv = inventory
    inv.add(3)
    scheduled_pilot(inv, monkeypatch)
    *_, point = pilot(inv.session, monkeypatch)
    point['payload']['occupancy']['additional_bytes'] = 0
    point['payload'].update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    now = m.utcnow()
    if timing == 'expires_during_check':
        original = admission.demand_deadline
        monkeypatch.setattr(m, 'utcnow', lambda: now)

        def delayed(*args):
            nonlocal now
            result = original(*args)
            now = point['payload']['valid_until']
            monkeypatch.setattr(admission, 'demand_deadline', original)
            return result

        monkeypatch.setattr(admission, 'demand_deadline', delayed)
    else:
        if timing == 'expired':
            point['computed_at'] = point['payload']['observed_at'] = now - timedelta(seconds=31)
        point['payload']['valid_until'] = now - timedelta(seconds=1)

    @contextmanager
    def factory():
        yield inv.session

    monkeypatch.setattr(execution, 'SessionLocal', factory)
    monkeypatch.setattr(execution, 'runtime_settings', lambda _s: inv.settings)
    monkeypatch.setattr(execution, 'claim_task', lambda *_a: inv.task)
    execution.run_once.__wrapped__()
    assert not inv.requests and inv.task.state == 'READY'
    assert inv.task.attempts == inv.task.failure_count == 0
    assert len(inv.uploads) == 1 and receipt(inv)['families']['GLACIER']['issue_started'] is False
    assert inv.task.error == f'{admission.CAPACITY_HOLD_PREFIX}{reason}'
    assert not admission.awaiting_capture(inv.session, point['payload'])
    inv.task.state, inv.task.worker_id = 'RUNNING', w.WORKER_ID
    inv.session.commit()
    assert admission.awaiting_capture(inv.session, point['payload'])
    point['computed_at'] = point['payload']['observed_at'] = m.utcnow()
    point['payload']['valid_until'] = point['computed_at'] + timedelta(seconds=30)
    clients = w.aws_clients(inv.settings, inv.source.aws_region, inv.source)
    task_id = inv.task.id

    def create_after_durable_intent(**request):
        with Session(inv.session.get_bind()) as independent:
            assert independent.get(m.Task, task_id).error is None
            raw = independent.scalar(select(store.preparations.c.progress_json)
                                     .where(store.preparations.c.task_id == task_id))
            assert json.loads(raw)['families']['GLACIER']['issue_started'] is True
            assert admission.awaiting_capture(independent, point['payload'])
        return clients[1].create_job(**request)

    monkeypatch.setattr(w, 'aws_clients',
        lambda *a, **kw: (clients[0], SimpleNamespace(create_job=create_after_durable_intent), clients[2]))
    execution.run_once.__wrapped__()
    assert len(inv.requests) == len(inv.uploads) == 1 and inv.task.state == 'SUCCEEDED'
    assert admission.awaiting_capture(inv.session, point['payload'])
    point['payload']['observed_submissions'] = [inv.task.id]
    assert not admission.awaiting_capture(inv.session, point['payload'])


@pytest.mark.parametrize('legacy_receipt', [False, True])
def test_ambiguous_glacier_replay_does_not_require_new_capacity(inventory, monkeypatch, legacy_receipt):
    from app import express_admission as admission

    inv = inventory
    inv.add(3)
    scheduled_pilot(inv, monkeypatch)
    monkeypatch.setattr(admission, 'preflight', lambda *a, **kw: admission.Decision('WITHIN_CAPACITY', True))
    clients = w.aws_clients(inv.settings, inv.source.aws_region, inv.source)

    def lose_first_response(**request):
        result = clients[1].create_job(**request)
        if len(inv.requests) == 1:
            raise TimeoutError('Simulated lost AWS response')
        return result

    monkeypatch.setattr(w, 'aws_clients',
        lambda *a, **kw: (clients[0], SimpleNamespace(create_job=lose_first_response), clients[2]))
    with pytest.raises(w.RestoreSubmissionError):
        run(inv)
    progress = receipt(inv)
    assert progress['families']['GLACIER']['issue_started'] is True
    if legacy_receipt:
        del progress['families']['GLACIER']['issue_started']
        inv.session.execute(update(store.preparations).values(progress_json=json.dumps(progress)))
    inv.session.commit()
    monkeypatch.setattr(admission, 'preflight', lambda *a, **kw: pytest.fail('Replay is not a new request'))
    run(inv)
    assert inv.requests[0] == inv.requests[1]
    assert len(inv.jobs) == len(inv.uploads) == 1 and inv.task.state == 'SUCCEEDED'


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
    monkeypatch.setattr(w,'aws_clients',lambda *_a, **_kw:pytest.fail('direct objects must not call AWS'))
    monkeypatch.setattr(w,'aws_operation_config',lambda *_a, **_kw:pytest.fail('direct objects must not resolve credentials'))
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
    s3=SimpleNamespace(get_object=get,get_paginator=lambda *_a, **_kw:SimpleNamespace(paginate=lambda **_kw:[{'Contents':[{'Key':'manifest.json'}]}]))
    counts=[];original=importer._packet
    def packet(*args, **kwargs):
        counts.append(len(args[3]));return original(*args, **kwargs)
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
    monkeypatch.setattr(w,'aws_clients',lambda *_a, **_kw:(object(),object(),'123456789012'))
    monkeypatch.setattr(w.time,'sleep',lambda _delay:None)
    calls=[];crashed=[]
    def head(_s3,_source,objects,progress_callback, before_batch):
        before_batch()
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


def legacy_maintenance_poll(inv):
    inv.add(2)
    run(inv)
    task = inv.session.scalar(select(m.Task).where(m.Task.kind == 'POLL_RESTORE'))
    attempt = inv.session.scalar(select(m.RestoreAttempt))
    attempt.job_status, attempt.completed_at = 'Complete', w.utcnow()
    attempt.report_manifest_key, attempt.succeeded_objects = 'manifest.json', 2
    task.attempts, task.failure_count = 6, 5
    w.fail_permanently(inv.session, task, 'RestorePollMaintenancePause')
    inv.wave.status = 'RESTORING'
    inv.session.commit()
    return task, attempt


@pytest.mark.parametrize('etag,size,ready', [('abc',1,True), ('changed',1,False), ('abc',2,False)])
def test_unversioned_missing_receipt_requires_matching_head(inventory, etag, size, ready):
    inv = inventory
    inv.add(1, storage='INTELLIGENT_TIERING_DEEP_ARCHIVE_ACCESS')
    record = inv.session.scalar(select(m.ObjectRecord))
    record.etag = 'abc'
    inv.session.commit()
    run(inv)
    attempt_id = inv.session.scalar(select(m.RestoreAttempt.id))
    packet = next(w.restore_object_packets(inv.session, inv.wave.id, attempt_id=attempt_id))
    def head(**args):
        assert args['IfMatch'] == '"abc"'
        return {'StorageClass':'INTELLIGENT_TIERING','ETag':etag,'ContentLength':size}
    results = []
    available, _ = w.restored_pending_archives_from_head(SimpleNamespace(head_object=head), inv.source,
        packet, observation_callback=lambda identity,response,valid,error:results.append(valid))
    assert results == [ready]
    assert (record.id in available) == ready


@pytest.mark.parametrize('response, expected', [
    ({}, 'AVAILABLE'),
    ({'ArchiveStatus':'ARCHIVE_ACCESS'}, 'ARCHIVED'),
    ({'ArchiveStatus':'DEEP_ARCHIVE_ACCESS','Restore':'ongoing-request = "true"'}, 'IN_PROGRESS'),
    ({'ArchiveStatus':'ARCHIVE_ACCESS','Restore':'ongoing-request="false"'}, 'UNVERIFIED'),
    ({'Restore':'unknown'}, 'UNVERIFIED'),
    ({'StorageClass':None}, 'UNVERIFIED'),
])
def test_missing_receipt_check_is_read_only_and_matches_revision(inventory, monkeypatch, response, expected):
    from app.restore_check import check

    inv = inventory
    inv.add(1, storage='INTELLIGENT_TIERING_DEEP_ARCHIVE_ACCESS')
    run(inv)
    obj = inv.session.scalar(select(m.ObjectRecord))
    obj.etag = 'abc'
    inv.session.commit()
    args = (inv.session, inv.wave.id, obj.restore_attempt_id, obj.id)
    heads = []
    def head(**kwargs):
        heads.append(kwargs)
        return {'StorageClass':'INTELLIGENT_TIERING','ContentLength':1,'ETag':'"abc"',**response}
    monkeypatch.setattr(w, 'aws_clients', lambda *_: (SimpleNamespace(head_object=head),None,None))
    assert check(*args)['state'] == expected
    assert heads == [dict(Bucket='bucket',Key=obj.object_key,ExpectedBucketOwner='123456789012',IfMatch='"abc"')]
    assert check(*args[:-1],obj.id+1)['state'] == 'UNVERIFIED' and len(heads) == 1
    obj.etag = 'different'
    assert check(*args)['state'] == 'UNVERIFIED'
    assert inv.session.scalar(select(m.RestoreObjectResult)).task_status == 'PENDING'


@pytest.mark.parametrize('outcome_kind', ['report', 'readable', 'archived', 'ongoing', 'storage_changed',
                                          'missing', 'batch_failure', 'all_available_policy',
                                          'approved', 'already_running', 'lost_response'])
def test_operator_recovers_availability_without_resubmitting(inventory, monkeypatch, outcome_kind):
    from botocore.response import StreamingBody
    from urllib.parse import quote
    from fastapi import HTTPException

    inv = inventory
    inv.add(2, storage='INTELLIGENT_TIERING_DEEP_ARCHIVE_ACCESS')
    if outcome_kind == 'all_available_policy':
        inv.wave.transfer_release_policy = 'AFTER_ALL_RESTORED'
    run(inv)
    attempt = inv.session.scalar(select(m.RestoreAttempt))
    failed = inv.session.scalar(select(m.Task).where(m.Task.kind == 'POLL_RESTORE'))
    objects = inv.session.scalars(select(m.ObjectRecord).order_by(m.ObjectRecord.id)).all()
    results = inv.session.scalars(select(m.RestoreObjectResult).order_by(m.RestoreObjectResult.object_id)).all()
    results[0].task_status, results[0].report_key = 'SUCCEEDED', 'original.csv'
    attempt.job_status, attempt.succeeded_objects = 'Complete', 2
    attempt.report_manifest_key = 'manifest.json'
    error = ('S3 Batch restore requires operator action: 1 object(s) reported PENDING_EVIDENCE; '
             '1/2 requests are accepted or already in progress')
    w.fail_restore_attempt(inv.session, failed, inv.wave, attempt, error)
    inv.wave.status = 'RESTORING'  # Legacy reconciliation masked the failure.
    w.reconcile_continuous_source_waves(inv.session, inv.source)
    assert inv.wave.status == 'RESTORE_REQUEST_FAILED'
    inv.session.commit()
    with pytest.raises(HTTPException) as exc:
        m.resume_restore_evidence_poll(inv.wave.id, attempt.id + 1, inv.session)
    assert exc.value.status_code == 409
    inv.wave.status = 'PAUSED'
    with pytest.raises(HTTPException) as exc:
        m.resume_restore_evidence_poll(inv.wave.id, attempt.id, inv.session)
    assert exc.value.status_code == 409
    inv.wave.status = 'RESTORE_REQUEST_FAILED'
    outcome = m.resume_restore_evidence_poll(inv.wave.id, attempt.id, inv.session)
    with pytest.raises(HTTPException) as exc:
        m.resume_restore_evidence_poll(inv.wave.id, attempt.id, inv.session)
    assert exc.value.detail['code'] == 'RESTORE_POLL_ALREADY_QUEUED'
    task = inv.session.get(m.Task, outcome['task_id'])
    assert failed.state == 'FAILED' and failed.error == error
    assert task.kind == 'POLL_RESTORE' and task.state == 'READY'
    assert inv.wave.status == 'RESTORING'
    assert attempt.failure_summary == error

    content = io.StringIO()
    csv_writer = csv.writer(content)
    # A contradictory row must not replace evidence that was already accepted.
    csv_writer.writerow(['bucket', quote(objects[0].object_key, safe='/'), '',
                         'failed', '403', 'AccessDenied', 'contradiction'])
    if outcome_kind == 'report':
        csv_writer.writerow(['bucket', quote(objects[1].object_key, safe='/'), 'v',
                             'succeeded', '200', '', ''])
    if outcome_kind == 'batch_failure':
        csv_writer.writerow(['bucket', quote(objects[1].object_key, safe='/'), 'v',
                             'failed', '403', 'AccessDenied', 'not accepted'])
    def get(**args):
        if args.get('IfNoneMatch') == '"batch-etag"':
            raise ClientError({'ResponseMetadata':{'HTTPStatusCode':304},'Error':{'Code':'304'}}, 'GetObject')
        raw = (b'{"Results":[{"Key":"report.csv"}]}' if args['Key'] == 'manifest.json'
               else content.getvalue().encode())
        return {'Body': StreamingBody(io.BytesIO(raw), len(raw)), 'ETag':'"batch-etag"'}
    heads = []
    from botocore.exceptions import ClientError
    def head(**args):
        heads.append((args['Key'],args.get('VersionId')))
        if args['Key'] == objects[1].object_key:
            if outcome_kind == 'missing':
                raise ClientError({'ResponseMetadata':{'HTTPStatusCode':404},'Error':{'Code':'404'}}, 'HeadObject')
            if outcome_kind == 'already_running' and len(heads)>2:
                return {'StorageClass':'INTELLIGENT_TIERING','Restore':'ongoing-request="true"'}
            if outcome_kind in ('archived', 'all_available_policy','approved','already_running','lost_response'):
                return {'StorageClass':'INTELLIGENT_TIERING','ArchiveStatus':'DEEP_ARCHIVE_ACCESS'}
            if outcome_kind == 'ongoing':
                return {'StorageClass':'INTELLIGENT_TIERING','Restore':'ongoing-request="true"'}
            if outcome_kind == 'storage_changed':
                return {'StorageClass':'DEEP_ARCHIVE'}
        return {'StorageClass':'INTELLIGENT_TIERING'}
    s3 = SimpleNamespace(get_object=get, head_object=head, get_paginator=lambda *_: pytest.fail(
        'Recovery must use the original report manifest without searching for a replacement'))
    job_ids = []
    def describe(**kwargs):
        job_ids.append(kwargs['JobId'])
        return {'Job': {'Status': 'Complete', 'ProgressSummary': {'NumberOfTasksSucceeded': 2}}}
    monkeypatch.setattr(w, 'aws_clients', lambda *a, **kw: (
        s3, SimpleNamespace(describe_job=describe), '123456789012'))
    monkeypatch.setattr(w.time, 'sleep', lambda *_: None)
    released = []
    def enqueue(session,wave,at):
        released.append(set(session.scalars(select(m.ObjectRecord.id).where(m.ObjectRecord.state=='RESTORED'))))
        return 1
    monkeypatch.setattr(w, 'enqueue_available_transfer_objects', enqueue)
    task.state, task.worker_id = 'RUNNING', w.WORKER_ID
    inv.session.commit()
    w.poll_restore(inv.session, task, inv.settings)
    inv.session.expire_all()
    assert job_ids == [attempt.job_id]
    assert len(inv.jobs) == 1
    assert inv.session.scalar(select(func.count(m.RestoreAttempt.id))) == 1
    assert inv.session.scalar(select(func.count(m.Task.id)).where(m.Task.kind == 'SUBMIT_BATCH_RESTORE')) == 1
    assert results[0].task_status == 'SUCCEEDED' and results[0].report_key == 'original.csv'
    if outcome_kind == 'batch_failure':
        assert task.state == 'FAILED' and not heads and not released
        assert results[1].task_status == 'FAILED'
        return
    from app.restore_object_observation import observations
    saved=inv.session.execute(select(observations)).mappings().all()
    expected_observation={'readable':'AVAILABLE','archived':'ARCHIVED','ongoing':'IN_PROGRESS',
                          'storage_changed':'UNVERIFIED','missing':'UNVERIFIED','all_available_policy':'ARCHIVED',
                          'approved':'ARCHIVED','already_running':'ARCHIVED','lost_response':'ARCHIVED'}
    if outcome_kind == 'report':
        assert not saved
    else:
        assert [(row['object_id'],row['state']) for row in saved] == [(objects[1].id,expected_observation[outcome_kind])]
        report = {'restore_attempts':[{'id':attempt.id}],
                  'restore_diagnosis':{'pending_evidence':1,'unexpected_failed':0}}
        monkeypatch.setattr(m, '_read_wave_report', lambda *_: report)
        def availability():
            return m.wave_report(inv.wave.id,inv.session)['restore_diagnosis']['pending_availability']
        assert availability() == expected_observation[outcome_kind]
        report['restore_attempts'][0]['id'] += 1
        assert availability() == 'UNVERIFIED'
        report['restore_attempts'][0]['id'] = attempt.id
        report['restore_diagnosis']['pending_evidence'] = 2
        assert availability() == 'UNVERIFIED'
    assert heads == [(obj.object_key,obj.version_id) for obj in objects]
    assert inv.wave.availability_head_requests == 2
    if outcome_kind == 'report':
        assert task.state == 'SUCCEEDED' and inv.wave.status == 'RESTORED'
        assert results[1].task_status == 'SUCCEEDED' and attempt.failure_summary is None
    elif outcome_kind == 'readable':
        assert task.state == 'SUCCEEDED' and inv.wave.status == 'RESTORED'
        assert results[1].task_status == 'PENDING' and attempt.failure_summary is None
        assert released == [{objects[0].id},{obj.id for obj in objects}]
    else:
        assert task.state == 'READY' and inv.wave.status == 'RESTORING'
        assert results[1].task_status == 'PENDING' and attempt.failure_summary == error
        assert objects[0].state == 'RESTORED' and objects[0].restored_at
        assert not objects[1].restored_at
        if outcome_kind == 'all_available_policy':
            assert not released
        else:
            assert released and all(batch == {objects[0].id} for batch in released)
    if outcome_kind in ('approved','already_running','lost_response'):
        from app.restore_object_observation import recovery
        pending = objects[1]
        approval=m.DeepAuditStart(confirmed=True)
        assert m.approve_individual_restore(inv.wave.id,attempt.id,pending.id,approval,inv.session)['state']=='APPROVED'
        with pytest.raises(HTTPException):
            m.approve_individual_restore(inv.wave.id,attempt.id,pending.id,approval,inv.session)
        writes=[]
        def restore(**args):
            writes.append(args)
            if outcome_kind=='lost_response':
                from botocore.exceptions import ReadTimeoutError
                raise ReadTimeoutError(endpoint_url='https://example.invalid')
            return {'ResponseMetadata':{'HTTPStatusCode':202}}
        s3.restore_object=restore
        for _ in range(2):
            task.state, task.worker_id = 'RUNNING', w.WORKER_ID
            inv.session.commit()
            w.poll_restore(inv.session,task,inv.settings)
        assert job_ids == [attempt.job_id]
        assert all(key==pending.object_key for key,_ in heads[2:])
        assert len(writes) == (0 if outcome_kind=='already_running' else 1)
        if writes:
            assert writes[0]['Key']==pending.object_key and writes[0]['VersionId']==pending.version_id
            assert 'Days' not in writes[0]['RestoreRequest']
        assert inv.session.scalar(select(recovery.c.state))=={
            'approved':'ACCEPTED','already_running':'NO_LONGER_ARCHIVED','lost_response':'UNKNOWN'}[outcome_kind]
        assert results[1].task_status=='PENDING'
        from app.restore_object_observation import rechecks
        inv.session.execute(rechecks.update().values(checked_at=w.utcnow()-w.timedelta(hours=7)))
        task.state, task.worker_id = 'RUNNING', w.WORKER_ID
        inv.session.commit()
        old_gets=attempt.completion_report_get_requests
        w.poll_restore(inv.session,task,inv.settings)
        assert attempt.completion_report_get_requests==old_gets+1
        assert len(writes) == (0 if outcome_kind=='already_running' else 1)


def test_legacy_auth_poll_requires_later_matching_unlock_and_recovers_once(inventory):
    inv = inventory
    session = inv.session
    task, attempt = legacy_maintenance_poll(inv)
    attempt.failure_summary = None
    error = 'ClientError (HTTP 403 InvalidClientTokenId AssumeRole): Invalid token [AWS Request ID: example]'
    w.fail_permanently(session, task, error)
    inv.wave.status = 'RESTORE_DRAINING'
    session.commit()
    auth = w.aws_auth_blocker
    assert w.recover_aws_auth_restore_polls(session) == 0
    assert auth.record_failure(session, inv.source, auth.ClientError(
        {'Error': {'Code': 'InvalidClientTokenId'}}, 'AssumeRole'))
    session.commit()
    assert w.recover_aws_auth_restore_polls(session) == 0
    session.execute(update(auth.blocks).values(state='CLEARED', unblocked_at=w.utcnow()))
    session.commit()
    for row, field, value in (
        (task, 'error', 'AccessDenied'), (task, 'lease_expires_at', w.utcnow()),
        (inv.wave, 'status', 'PAUSED'), (inv.source, 'status', 'PAUSED'),
        (attempt, 'succeeded_objects', 1), (attempt, 'failure_summary', 'unrelated'),
        (inv.wave, 'restore_reapproval_required', True), (inv.wave, 'batch_job_id', 'other'),
    ):
        with session.begin_nested() as point:
            setattr(row, field, value)
            session.flush()
            assert w.recover_aws_auth_restore_polls(session) == 0, field
            point.rollback()
    for changes in [dict(context_key='different'), dict(unblocked_at=task.created_at)]:
        with session.begin_nested() as point:
            session.execute(update(auth.blocks).values(**changes))
            assert w.recover_aws_auth_restore_polls(session) == 0
            point.rollback()
    with session.begin_nested() as point:
        session.add(m.Task(wave_id=inv.wave.id, kind='POLL_RESTORE'))
        session.flush()
        assert w.recover_aws_auth_restore_polls(session) == 0
        point.rollback()
    assert w.recover_aws_auth_restore_polls(session) == 1
    session.commit()
    assert w.recover_aws_auth_restore_polls(session) == 0
    assert task.state == 'FAILED' and task.error == error
    assert attempt.failure_summary is None and attempt.job_id == inv.wave.batch_job_id
    assert len(inv.jobs) == 1
    assert session.scalars(select(m.Task.kind).where(m.Task.state == 'READY')).all() == ['POLL_RESTORE']
    assert session.scalar(select(func.count(m.Event.id)).where(
        m.Event.kind == 'RESTORE_POLL_AWS_AUTH_RECOVERED')) == 1


def test_legacy_maintenance_poll_recovers_once_and_checks_existing_job(inventory, monkeypatch):
    inv = inventory
    task, attempt = legacy_maintenance_poll(inv)
    job = attempt.job_id
    assert w.recover_maintenance_restore_polls(inv.session) == 1
    inv.session.commit()
    assert w.recover_maintenance_restore_polls(inv.session) == 0
    assert (task.state, task.error, task.failure_count, task.attempts) == ('READY', None, 5, 5)
    assert attempt.failure_summary is None and attempt.job_id == inv.wave.batch_job_id == job
    assert inv.session.scalar(select(func.count(m.Event.id)).where(
        m.Event.kind == 'RESTORE_POLL_MAINTENANCE_RECOVERED')) == 1
    task.state, task.worker_id = 'RUNNING', w.WORKER_ID
    inv.session.commit()
    monkeypatch.setattr(w, 'aws_clients', lambda *a, **kw: (object(), object(), '123456789012'))
    monkeypatch.setattr(w.time, 'sleep', lambda delay: None)
    def head(s3, source, objects, progress_callback, before_batch):
        before_batch()
        ready = {obj.id: None for obj in objects}
        metrics = dict(requests=len(objects), throttle_retries=0, elapsed_seconds=1.0)
        progress_callback(metrics, ready)
        return ready, metrics
    monkeypatch.setattr(w, 'restored_pending_archives_from_head', head)
    w.poll_restore(inv.session, task, inv.settings)
    assert task.state == 'SUCCEEDED' and inv.wave.status == 'RESTORED'
    assert len(inv.jobs) == 1 and inv.wave.availability_head_requests == 2


def test_legacy_maintenance_poll_respects_holds_and_superseding_work(inventory):
    inv = inventory
    session = inv.session
    task, attempt = legacy_maintenance_poll(inv)
    for row, field, value in (
        (task, 'error', 'AccessDenied'), (task, 'state', 'READY'),
        (task, 'lease_expires_at', w.utcnow()), (inv.wave, 'status', 'PAUSED'),
        (inv.wave, 'restore_reapproval_required', True), (inv.source, 'archived_at', w.utcnow()),
        (inv.wave, 'batch_job_id', 'different'), (attempt, 'failed_objects', 1),
        (attempt, 'failure_summary', 'unrelated failure'), (attempt, 'completed_at', None),
    ):
        with session.begin_nested() as savepoint:
            setattr(row, field, value)
            session.flush()
            assert w.recover_maintenance_restore_polls(session) == 0, field
            savepoint.rollback()
    for kind, state in [('POLL_RESTORE', 'READY'), ('POLL_RESTORE', 'CANCELLED'),
                        ('SUBMIT_BATCH_RESTORE', 'RUNNING')]:
        with session.begin_nested() as savepoint:
            session.add(m.Task(wave_id=inv.wave.id, kind=kind, state=state))
            session.flush()
            assert w.recover_maintenance_restore_polls(session) == 0
            savepoint.rollback()
    session.execute(update(w.maintenance.control).values(active=True))
    assert w.recover_maintenance_restore_polls(session) == 0
    assert task.state == 'FAILED' and task.failure_count == 6
    session.execute(update(w.maintenance.control).values(active=False))
    session.add(m.Task(wave_id=inv.wave.id, kind='TRANSFER_CONTINUOUS', state='READY'))
    session.flush()
    assert w.recover_maintenance_restore_polls(session) == 1


def test_legacy_maintenance_poll_skips_concurrent_owner(inventory):
    inv = inventory
    engine = inv.session.get_bind()
    if engine.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL row locks')
    task, _ = legacy_maintenance_poll(inv)
    with Session(engine) as other:
        assert w.recover_maintenance_restore_polls(inv.session) == 1
        assert w.recover_maintenance_restore_polls(other) == 0
        inv.session.commit()
        assert w.recover_maintenance_restore_polls(other) == 0
        assert other.get(m.Task, task.id).state == 'READY'


def test_poll_maintenance_yields_after_committed_page_and_resumes(inventory,monkeypatch):
    inv=inventory;inv.add(1003);run(inv)
    inv.task=inv.session.scalar(select(m.Task).where(m.Task.kind=='POLL_RESTORE'))
    inv.task.state='RUNNING';inv.task.worker_id=w.WORKER_ID;inv.task.attempts=1
    attempt=inv.session.scalar(select(m.RestoreAttempt));attempt.completed_at=w.utcnow();attempt.report_manifest_key='manifest.json'
    inv.session.commit()
    monkeypatch.setattr(w,'aws_clients',lambda *_a,**_kw:(object(),object(),'123456789012'))
    monkeypatch.setattr(w.time,'sleep',lambda _delay:None)
    token=w.maintenance.admit(inv.session.get_bind(),'raikou-sei',worker=True)
    assert token
    calls=[]
    def head(_s3,_source,objects,progress_callback,before_batch):
        before_batch();calls.append([obj.id for obj in objects])
        ready={obj.id:None for obj in objects};metrics=dict(requests=len(objects),throttle_retries=0,elapsed_seconds=1.0)
        progress_callback(metrics,ready)
        if len(calls)==1:
            w.maintenance.enter(inv.session.get_bind(),actor='test',reason='checkpoint')
        return ready,metrics
    monkeypatch.setattr(w,'restored_pending_archives_from_head',head)
    with pytest.raises(w.RestorePollMaintenancePause):w.poll_restore(inv.session,inv.task,inv.settings)
    assert inv.session.scalar(select(func.count(m.ObjectRecord.id)).where(m.ObjectRecord.state=='RESTORED'))==500
    assert w.release_poll_for_maintenance(inv.session,inv.task.id,inv.wave.id)
    w.maintenance.finish(inv.session.get_bind(),token,'raikou-sei',worker=True)
    with inv.session.get_bind().connect() as check:
        participant=check.execute(select(w.maintenance.participants).where(
            w.maintenance.participants.c.component=='raikou-sei')).mappings().one()
        assert participant['state']=='HELD'
    inv.session.refresh(inv.task)
    assert (inv.task.state,inv.task.worker_id,inv.task.attempts)==('READY',None,0)
    assert attempt.job_id==inv.wave.batch_job_id
    with inv.session.get_bind().begin() as other:
        other.execute(update(w.maintenance.control).where(w.maintenance.control.c.id==1).values(active=False))
    inv.task.state='RUNNING';inv.task.worker_id=w.WORKER_ID;inv.session.commit()
    w.poll_restore(inv.session,inv.task,inv.settings)
    assert inv.task.state=='SUCCEEDED' and inv.wave.status=='RESTORED'
    assert sum(map(len,calls))==1003 and len({item for page in calls for item in page})==1003


@pytest.mark.parametrize('state,owner',[('PAUSED',w.WORKER_ID),('RUNNING','another-worker')])
def test_poll_maintenance_does_not_overwrite_new_owner_or_operator_hold(inventory,state,owner):
    inv=inventory;inv.task.state=state;inv.task.worker_id=owner;inv.session.commit()
    assert not w.release_poll_for_maintenance(inv.session,inv.task.id,inv.wave.id)
    inv.session.refresh(inv.task)
    assert (inv.task.state,inv.task.worker_id)==(state,owner)


def test_poll_maintenance_before_cloud_avoids_new_requests(inventory,monkeypatch):
    inv=inventory;inv.add(1);run(inv)
    inv.task=inv.session.scalar(select(m.Task).where(m.Task.kind=='POLL_RESTORE'))
    inv.task.state='RUNNING';inv.task.worker_id=w.WORKER_ID;inv.session.commit()
    inv.session.execute(update(w.maintenance.control).where(w.maintenance.control.c.id==1).values(active=True))
    inv.session.commit()
    monkeypatch.setattr(w,'aws_clients',lambda *_a,**_kw:pytest.fail('Não iniciar chamada AWS durante manutenção'))
    with pytest.raises(w.RestorePollMaintenancePause):w.poll_restore(inv.session,inv.task,inv.settings)
    assert w.release_poll_for_maintenance(inv.session,inv.task.id,inv.wave.id)


@pytest.mark.parametrize('state,error,signal', [
    ('READY', None, 'NO_RECORDED_ERROR'),
    ('READY', 'incomplete', 'LAST_ERROR_RECORDED'),
    ('FAILED', None, 'FAILED'),
])
def test_historical_poll_count_is_not_current_aws_evidence(state, error, signal):
    from app.diagnostic_evidence import poll_evidence
    value = dict(kind='POLL_RESTORE', state=state, error=error, failure_count=107, attempts=113)
    assert poll_evidence(value.copy()) == dict(value, poll_signal=signal,
        failure_count_scope='HISTORICAL_MAY_INCLUDE_POLLS')
    other = dict(value, kind='TRANSFER_CONTINUOUS')
    assert poll_evidence(other.copy()) == other


def test_poll_missing_maintenance_state_is_held_not_failed(monkeypatch):
    def missing(_session):raise w.maintenance.MaintenanceActive('missing')
    monkeypatch.setattr(w.maintenance,'checkpoint_requested',missing)
    with pytest.raises(w.RestorePollMaintenancePause,match='indisponível'):
        w.restore_poll_maintenance_checkpoint(None)


@pytest.mark.parametrize('mode,minutes', [('P0_IMPORT', 2), ('MANUAL', 5)])
def test_restore_poll_uses_archive_evidence_even_after_delivery(inventory, monkeypatch, mode, minutes):
    inv = inventory
    if mode == 'P0_IMPORT':
        first, second = _express_wave(inv, monkeypatch, [{}, {}])
    else:
        inv.add(2)
        inv.add(1, storage='STANDARD', start=2)
        first, second, direct = inv.session.scalars(select(m.ObjectRecord).order_by(m.ObjectRecord.id))
    run(inv)
    db = inv.session
    task = db.scalar(select(m.Task).where(m.Task.kind == 'POLL_RESTORE'))
    attempt = db.scalar(select(m.RestoreAttempt))
    db.refresh(first)
    start = m.utc_timestamp(first.restore_requested_at)
    attempt.completed_at = start + timedelta(minutes=6)
    attempt.report_manifest_key = 'manifest.json'
    inv.wave.transfer_release_policy = 'AS_OBJECTS_AVAILABLE'
    heads = []
    def head(**kw):
        heads.append(kw['Key'])
        return {'Restore': 'ongoing-request="true"'}
    monkeypatch.setattr(w, 'aws_clients', lambda *a, **kw: (
        SimpleNamespace(head_object=head), object(), '123456789012'))

    def poll(at, expected):
        monkeypatch.setattr(w, 'utcnow', lambda: at)
        task.state, task.worker_id = 'RUNNING', w.WORKER_ID
        db.commit()
        w.poll_restore(db, task, inv.settings)
        db.expire_all()
        assert task.state == 'READY'
        assert task.failure_count == 0 and task.error is None
        assert db.scalar(select(m.Event.kind).where(m.Event.wave_id == inv.wave.id)
                         .order_by(m.Event.id.desc()).limit(1)) == 'RESTORE_POLL_SCHEDULED'
        assert m.utc_timestamp(task.available_at) == at + expected
        details = m.restore_queue_details(inv.wave, task, at, session=db)
        assert details['availability_poll_interval_seconds'] == expected.total_seconds()

    # Direct files do not accelerate a Deep Archive restore.
    poll(attempt.completed_at, timedelta(hours=11, minutes=54))
    if mode == 'MANUAL':
        assert direct.restored_at and not direct.restore_requested_at
    assert sorted(heads) == [first.object_key, second.object_key]
    heads.clear()
    first.restored_at = start + timedelta(hours=11)
    first.state = 'TRANSFERRED'
    poll(start + timedelta(hours=12), timedelta(minutes=minutes))
    assert heads == [second.object_key]
    assert len(inv.requests) == 1


def test_availability_poll_holds_changed_route_preserves_progress_and_resumes(inventory, monkeypatch):
    inv = inventory
    inv.add(3)
    run(inv)
    inv.task = inv.session.scalar(select(m.Task).where(m.Task.kind == 'POLL_RESTORE'))
    inv.task.state = 'RUNNING'
    inv.task.worker_id = w.WORKER_ID
    inv.task.attempts = 1
    attempt = inv.session.scalar(select(m.RestoreAttempt))
    attempt.completed_at = w.utcnow()
    attempt.report_manifest_key = 'manifest.json'
    inv.source.aws_bucket_region = None  # Existing job route can still be monitored.
    inv.source.aws_connection.restore_poll_requests_per_second = 1
    inv.source.aws_connection.restore_poll_concurrency = 1
    inv.session.commit()
    calls = []
    def head_object(**kwargs):
        calls.append(kwargs['Key'])
        return {'Restore':'ongoing-request="false", expiry-date="Fri, 21 Dec 2029 00:00:00 GMT"'}
    monkeypatch.setattr(w, 'aws_clients', lambda *_args, **_kw: (
        SimpleNamespace(head_object=head_object), object(), '123456789012'))
    monkeypatch.setattr(w.time, 'sleep', lambda _delay: None)
    original = w.restore_poll_route_unchanged
    checks = []
    def route_check(session, expected):
        checks.append(1)
        if len(checks) == 3:
            if session.bind.dialect.name == 'postgresql':
                with Session(session.bind) as other:
                    other.get(m.AwsConnectionRegion, expected['profile_id']).active = False
                    other.commit()
            else:
                inv.source.aws_connection_region.active = False
                session.flush()
        return original(session, expected)
    monkeypatch.setattr(w, 'restore_poll_route_unchanged', route_check)
    w.poll_restore(inv.session, inv.task, inv.settings)
    assert len(calls) == 1 and len(checks) == 3
    assert inv.task.state == 'READY' and inv.task.attempts == 0
    assert inv.wave.batch_job_id == attempt.job_id and inv.wave.status != 'FAILED'
    assert inv.session.scalar(select(func.count(m.ObjectRecord.id)).where(
        m.ObjectRecord.state == 'RESTORED')) == 1
    profile = inv.session.get(m.AwsConnectionRegion, inv.source.aws_connection_region_id)
    inv.session.refresh(profile)
    profile.active = True
    inv.task.state = 'RUNNING'
    inv.task.worker_id = w.WORKER_ID
    inv.session.commit()
    monkeypatch.setattr(w, 'restore_poll_route_unchanged', original)
    w.poll_restore(inv.session, inv.task, inv.settings)
    assert len(calls) == 3  # The confirmed first object is not polled twice.
    assert inv.task.state == 'SUCCEEDED' and inv.wave.status == 'RESTORED'


def test_availability_region_hold_does_not_override_concurrent_pause(inventory, monkeypatch):
    inv = inventory
    inv.add(2)
    run(inv)
    inv.task = inv.session.scalar(select(m.Task).where(m.Task.kind == 'POLL_RESTORE'))
    inv.task.state, inv.task.worker_id = 'RUNNING', w.WORKER_ID
    attempt = inv.session.scalar(select(m.RestoreAttempt))
    attempt.completed_at, attempt.report_manifest_key = w.utcnow(), 'manifest.json'
    inv.source.aws_connection.restore_poll_requests_per_second = 1
    inv.source.aws_connection.restore_poll_concurrency = 1
    inv.session.commit()
    calls, checks = [], []
    def head_object(**kwargs):
        calls.append(kwargs['Key'])
        return {'Restore':'ongoing-request="false", expiry-date="Fri, 21 Dec 2029 00:00:00 GMT"'}
    monkeypatch.setattr(w, 'aws_clients', lambda *_, **_kw: (SimpleNamespace(head_object=head_object), object(), '123456789012'))
    monkeypatch.setattr(w.time, 'sleep', lambda _delay: None)
    def route_check(session, _expected):
        checks.append(1)
        if len(checks) <= 2: return True
        if session.bind.dialect.name == 'postgresql':
            with Session(session.bind) as other:
                other.execute(update(m.Task).where(m.Task.id == inv.task.id).values(state='PAUSED'))
                other.commit()
        else:
            inv.task.state = 'PAUSED'
            session.flush()
        return False
    monkeypatch.setattr(w, 'restore_poll_route_unchanged', route_check)
    with pytest.raises(prep.SubmissionHeld):
        w.poll_restore(inv.session, inv.task, inv.settings)
    inv.session.rollback()
    inv.session.refresh(inv.task)
    assert inv.task.state == 'PAUSED' and len(calls) == 1
    assert inv.session.scalar(select(func.count(m.ObjectRecord.id)).where(
        m.ObjectRecord.state == 'RESTORED')) == 1


def test_poll_does_not_contact_aws_when_bucket_observation_conflicts(inventory, monkeypatch):
    inv = inventory
    inv.add(2)
    run(inv)
    inv.task = inv.session.scalar(select(m.Task).where(m.Task.kind == 'POLL_RESTORE'))
    inv.task.state, inv.task.worker_id, inv.task.attempts = 'RUNNING', w.WORKER_ID, 1
    attempt = inv.session.scalar(select(m.RestoreAttempt))
    inv.source.aws_bucket_region = 'sa-east-1'
    inv.session.commit()
    monkeypatch.setattr(w, 'aws_operation_config', lambda *_args, **_kw: pytest.fail('Não acessar credenciais'))
    monkeypatch.setattr(w, 'aws_clients', lambda *_args, **_kw: pytest.fail('Não consultar AWS'))
    w.poll_restore(inv.session, inv.task, inv.settings)
    inv.session.expire_all()
    assert inv.task.state == 'READY' and inv.task.attempts == 0
    assert attempt.job_id == inv.wave.batch_job_id == 'job-1' and inv.wave.status != 'FAILED'


def test_poll_initial_check_rejects_concurrent_profile_change(inventory, monkeypatch):
    inv = inventory
    inv.add(2)
    run(inv)
    inv.task = inv.session.scalar(select(m.Task).where(m.Task.kind == 'POLL_RESTORE'))
    inv.task.state, inv.task.worker_id, inv.task.attempts = 'RUNNING', w.WORKER_ID, 1
    attempt = inv.session.scalar(select(m.RestoreAttempt))
    profile_id = inv.source.aws_connection_region_id
    inv.session.commit()
    check = w.restore_poll_route_unchanged
    def change_before_check(session, expected):
        if session.bind.dialect.name == 'postgresql':
            with Session(session.bind) as other:
                other.get(m.AwsConnectionRegion, profile_id).active = False
                other.commit()
        else:
            inv.source.aws_connection_region.active = False
            session.flush()
        return check(session, expected)
    monkeypatch.setattr(w, 'restore_poll_route_unchanged', change_before_check)
    monkeypatch.setattr(w, 'aws_operation_config', lambda *_args, **_kw: pytest.fail('Não acessar credenciais'))
    monkeypatch.setattr(w, 'aws_clients', lambda *_args, **_kw: pytest.fail('Não consultar AWS'))
    w.poll_restore(inv.session, inv.task, inv.settings)
    inv.session.expire_all()
    assert inv.task.state == 'READY' and inv.task.attempts == 0
    assert attempt.job_id == inv.wave.batch_job_id == 'job-1' and inv.wave.status != 'FAILED'


@pytest.mark.parametrize(('new_state', 'new_worker'), [('PAUSED', None), ('CANCELLED', None), ('RUNNING', 'other-worker')])
def test_poll_initial_region_hold_preserves_concurrent_pause(inventory, monkeypatch, new_state, new_worker):
    inv = inventory
    inv.add(2)
    run(inv)
    inv.task = inv.session.scalar(select(m.Task).where(m.Task.kind == 'POLL_RESTORE'))
    inv.task.state, inv.task.worker_id = 'RUNNING', w.WORKER_ID
    attempt = inv.session.scalar(select(m.RestoreAttempt))
    inv.session.commit()
    def pause_before_hold(session, _expected):
        if session.bind.dialect.name == 'postgresql':
            with Session(session.bind) as other:
                other.execute(update(m.Task).where(m.Task.id == inv.task.id).values(state=new_state, worker_id=new_worker))
                other.commit()
        else:
            inv.task.state, inv.task.worker_id = new_state, new_worker
            session.commit()
        return False
    monkeypatch.setattr(w, 'restore_poll_route_unchanged', pause_before_hold)
    monkeypatch.setattr(w, 'aws_clients', lambda *_args, **_kw: pytest.fail('Não consultar AWS'))
    with pytest.raises(prep.SubmissionHeld):
        w.poll_restore(inv.session, inv.task, inv.settings)
    inv.session.rollback()
    inv.session.expire_all()
    assert (inv.task.state, inv.task.worker_id) == (new_state, new_worker)
    assert attempt.job_id == inv.wave.batch_job_id == 'job-1'
    assert inv.wave.status != 'FAILED'


def test_poll_known_job_allows_missing_bucket_observation_with_proven_route(inventory, monkeypatch):
    inv = inventory
    inv.add(2)
    run(inv)
    inv.task = inv.session.scalar(select(m.Task).where(m.Task.kind == 'POLL_RESTORE'))
    inv.task.state, inv.task.worker_id = 'RUNNING', w.WORKER_ID
    inv.source.aws_bucket_region = None
    inv.session.commit()
    calls = []
    def describe(**kwargs):
        calls.append(kwargs['JobId'])
        return {'Job': {'Status': 'Active', 'ProgressSummary': {}}}
    monkeypatch.setattr(w, 'aws_clients', lambda *_args, **_kw: (object(), SimpleNamespace(describe_job=describe), '123456789012'))
    w.poll_restore(inv.session, inv.task, inv.settings)
    inv.session.expire_all()
    assert calls == ['job-1'] and inv.wave.batch_job_id == 'job-1'
    assert inv.task.state == 'READY' and inv.wave.status != 'FAILED'
    assert round((inv.task.available_at - inv.wave.last_poll_at).total_seconds()) == 360


def test_poll_preserves_describe_result_when_route_changes_before_report(inventory, monkeypatch):
    inv = inventory
    inv.add(2)
    run(inv)
    inv.task = inv.session.scalar(select(m.Task).where(m.Task.kind == 'POLL_RESTORE'))
    inv.task.state, inv.task.worker_id = 'RUNNING', w.WORKER_ID
    inv.task.attempts = 1
    attempt = inv.session.scalar(select(m.RestoreAttempt))
    inv.session.commit()
    calls = []
    def describe(**kwargs):
        calls.append(kwargs)
        if inv.session.bind.dialect.name == 'postgresql':
            with Session(inv.session.bind) as other:
                other.get(m.AwsConnectionRegion, inv.source.aws_connection_region_id).active = False
                other.commit()
        else:
            inv.source.aws_connection_region.active = False
            inv.session.flush()
        return {'Job':{'Status':'Complete', 'ProgressSummary':{'NumberOfTasksSucceeded':2}}}
    monkeypatch.setattr(w, 'aws_clients', lambda *_args, **_kw: (
        object(), SimpleNamespace(describe_job=describe), '123456789012'))
    monkeypatch.setattr(w, 'import_completion_report', lambda *_args, **_kwargs:
        pytest.fail('A rota alterada não deve ler relatório AWS'))
    w.poll_restore(inv.session, inv.task, inv.settings)
    inv.session.expire_all()
    assert len(calls) == 1
    assert attempt.job_id == 'job-1' and attempt.job_status == 'Complete'
    assert attempt.succeeded_objects == 2 and inv.task.state == 'READY' and inv.task.attempts == 0
    assert inv.wave.batch_job_id == 'job-1' and inv.wave.status != 'FAILED'


def test_report_import_holds_changed_route_after_list_and_keeps_describe(inventory, monkeypatch):
    inv = inventory
    inv.add(2)
    run(inv)
    inv.task = inv.session.scalar(select(m.Task).where(m.Task.kind == 'POLL_RESTORE'))
    inv.task.state, inv.task.worker_id, inv.task.attempts = 'RUNNING', w.WORKER_ID, 1
    attempt = inv.session.scalar(select(m.RestoreAttempt))
    inv.session.commit()
    calls = []
    class S3:
        def get_paginator(self, name):
            assert name == 'list_objects_v2'
            return self
        def paginate(self, **_kwargs):
            calls.append('list')
            if inv.session.bind.dialect.name == 'postgresql':
                with Session(inv.session.bind) as other:
                    other.get(m.AwsConnectionRegion, inv.source.aws_connection_region_id).active = False
                    other.commit()
            else:
                inv.source.aws_connection_region.active = False
                inv.session.flush()
            yield {'Contents':[{'Key':'report/manifest.json'}]}
        def get_object(self, **_kwargs):
            pytest.fail('A rota alterada não deve iniciar GetObject')
    control = SimpleNamespace(describe_job=lambda **_kw: {
        'Job':{'Status':'Complete', 'ProgressSummary':{'NumberOfTasksSucceeded':2}}})
    monkeypatch.setattr(w, 'aws_clients', lambda *_args, **_kw: (S3(), control, '123456789012'))
    w.poll_restore(inv.session, inv.task, inv.settings)
    inv.session.expire_all()
    assert calls == ['list'] and inv.task.state == 'READY' and inv.task.attempts == 0
    assert attempt.job_id == 'job-1' and attempt.job_status == 'Complete'
    assert attempt.succeeded_objects == 2 and attempt.report_manifest_key is None
    assert inv.wave.batch_job_id == 'job-1' and inv.wave.status != 'FAILED'


def test_report_import_stops_before_next_page_when_region_changes(inventory, monkeypatch):
    inv = inventory
    inv.add(2)
    run(inv)
    inv.task = inv.session.scalar(select(m.Task).where(m.Task.kind == 'POLL_RESTORE'))
    inv.task.state, inv.task.worker_id, inv.task.attempts = 'RUNNING', w.WORKER_ID, 1
    attempt = inv.session.scalar(select(m.RestoreAttempt))
    inv.session.commit()
    pages = []

    class S3:
        def get_paginator(self, _name): return self
        def paginate(self, **_kwargs):
            pages.append(1)
            if inv.session.bind.dialect.name == 'postgresql':
                with Session(inv.session.bind) as other:
                    other.get(m.AwsConnectionRegion, inv.source.aws_connection_region_id).active = False
                    other.commit()
            else:
                inv.source.aws_connection_region.active = False
                inv.session.flush()
            yield {'Contents': []}
            pages.append(2)
            yield {'Contents': [{'Key': 'manifest.json'}]}
        def get_object(self, **_kwargs):
            pytest.fail('Rota alterada não deve buscar relatório')

    control = SimpleNamespace(describe_job=lambda **_kw: {'Job': {'Status': 'Complete',
        'ProgressSummary': {'NumberOfTasksSucceeded': 2}}})
    monkeypatch.setattr(w, 'aws_clients', lambda *_args, **_kw: (S3(), control, '123456789012'))
    w.poll_restore(inv.session, inv.task, inv.settings)
    inv.session.expire_all()
    assert pages == [1] and inv.task.state == 'READY' and inv.task.attempts == 0
    assert attempt.job_id == 'job-1' and attempt.job_status == 'Complete'
    assert attempt.succeeded_objects == 2 and attempt.report_manifest_key is None
    assert inv.wave.batch_job_id == 'job-1' and inv.wave.status != 'FAILED'


def test_report_import_respects_pause_after_list_and_keeps_describe(inventory, monkeypatch):
    inv = inventory
    inv.add(2)
    run(inv)
    inv.task = inv.session.scalar(select(m.Task).where(m.Task.kind == 'POLL_RESTORE'))
    inv.task.state, inv.task.worker_id = 'RUNNING', w.WORKER_ID
    attempt = inv.session.scalar(select(m.RestoreAttempt))
    inv.session.commit()
    calls = []
    class S3:
        def get_paginator(self, _name): return self
        def paginate(self, **_kwargs):
            calls.append('list')
            if inv.session.bind.dialect.name == 'postgresql':
                with Session(inv.session.bind) as other:
                    other.execute(update(m.Task).where(m.Task.id == inv.task.id).values(state='PAUSED'))
                    other.commit()
            else:
                inv.task.state = 'PAUSED'
                inv.session.commit()
            yield {'Contents':[{'Key':'manifest.json'}]}
        def get_object(self, **_kwargs):
            pytest.fail('Pausa deve impedir nova leitura do relatório')
    control = SimpleNamespace(describe_job=lambda **_kw: {'Job':{'Status':'Complete',
        'ProgressSummary':{'NumberOfTasksSucceeded':2}}})
    monkeypatch.setattr(w, 'aws_clients', lambda *_args, **_kw: (S3(), control, '123456789012'))
    with pytest.raises(prep.SubmissionHeld):
        w.poll_restore(inv.session, inv.task, inv.settings)
    inv.session.rollback()
    inv.session.expire_all()
    assert calls == ['list'] and inv.task.state == 'PAUSED'
    assert attempt.job_id == 'job-1' and attempt.job_status == 'Complete'
    assert attempt.succeeded_objects == 2 and attempt.report_manifest_key is None


def test_poll_preserves_describe_when_paused_before_report(inventory, monkeypatch):
    inv = inventory
    inv.add(2)
    run(inv)
    inv.task = inv.session.scalar(select(m.Task).where(m.Task.kind == 'POLL_RESTORE'))
    inv.task.state, inv.task.worker_id = 'RUNNING', w.WORKER_ID
    attempt = inv.session.scalar(select(m.RestoreAttempt))
    inv.session.commit()
    def describe(**_kwargs):
        if inv.session.bind.dialect.name == 'postgresql':
            with Session(inv.session.bind) as other:
                other.execute(update(m.Task).where(m.Task.id == inv.task.id).values(state='PAUSED'))
                other.commit()
        else:
            inv.task.state = 'PAUSED'
            inv.session.flush()
        return {'Job':{'Status':'Complete', 'ProgressSummary':{'NumberOfTasksSucceeded':2}}}
    class S3:
        def get_paginator(self, *_args):
            pytest.fail('Pausa deve impedir listagem de relatório')
    monkeypatch.setattr(w, 'aws_clients', lambda *_args, **_kw: (
        S3(), SimpleNamespace(describe_job=describe), '123456789012'))
    with pytest.raises(prep.SubmissionHeld):
        w.poll_restore(inv.session, inv.task, inv.settings)
    inv.session.rollback()
    inv.session.expire_all()
    assert inv.task.state == 'PAUSED' and attempt.job_status == 'Complete'
    assert attempt.succeeded_objects == 2 and attempt.report_manifest_key is None


def test_report_partial_updates_rollback_on_regional_change(inventory, monkeypatch):
    from urllib.parse import quote
    from app import restore_completion_import as importer
    inv = inventory
    inv.add(2)
    run(inv)
    inv.task = inv.session.scalar(select(m.Task).where(m.Task.kind == 'POLL_RESTORE'))
    inv.task.state, inv.task.worker_id, inv.task.attempts = 'RUNNING', w.WORKER_ID, 1
    attempt = inv.session.scalar(select(m.RestoreAttempt))
    objects = inv.session.execute(select(m.ObjectRecord.object_key, m.ObjectRecord.version_id)
        .order_by(m.ObjectRecord.id)).all()
    inv.session.commit()
    csv_data = []
    for key, version in objects:
        output = io.StringIO()
        csv.writer(output).writerow(['bucket', quote(key, safe='/'), version or '', 'succeeded', '200', '', ''])
        csv_data.append(output.getvalue().encode())
    packets, gets, changed = [], [], []
    original_packet = importer._packet
    def packet(*args, **kwargs):
        original_packet(*args, **kwargs)
        packets.append(len(args[3]))
    monkeypatch.setattr(importer, '_packet', packet)
    class S3:
        def get_paginator(self, _name): return self
        def paginate(self, **_kwargs): return iter([{'Contents':[{'Key':'manifest.json'}]}])
        def get_object(self, **kwargs):
            gets.append(kwargs['Key'])
            if kwargs['Key'] == 'manifest.json':
                raw = json.dumps({'Results':[{'Key':'one.csv'}, {'Key':'two.csv'}]}).encode()
            elif kwargs['Key'] == 'one.csv':
                if not changed:
                    changed.append(True)
                    if inv.session.bind.dialect.name == 'postgresql':
                        with Session(inv.session.bind) as other:
                            other.get(m.AwsConnectionRegion, inv.source.aws_connection_region_id).active = False
                            other.commit()
                    else:
                        inv.source.aws_connection_region.active = False
                        inv.session.flush()
                raw = csv_data[0]
            elif kwargs['Key'] == 'two.csv' and changed:
                raw = csv_data[1]
            else:
                pytest.fail('Arquivo inesperado')
            return {'Body':io.BytesIO(raw), 'ETag':'"etag"'}
        def head_object(self, **_kwargs):
            return {'Restore':'ongoing-request="false", expiry-date="Fri, 21 Dec 2029 00:00:00 GMT"'}
    control = SimpleNamespace(describe_job=lambda **_kw: {'Job':{'Status':'Complete',
        'ProgressSummary':{'NumberOfTasksSucceeded':2}}})
    monkeypatch.setattr(w, 'aws_clients', lambda *_args, **_kw: (S3(), control, '123456789012'))
    monkeypatch.setattr(w.time, 'sleep', lambda _delay: None)
    w.poll_restore(inv.session, inv.task, inv.settings)
    inv.session.expire_all()
    assert gets == ['manifest.json', 'one.csv'] and packets == [1]
    assert set(inv.session.scalars(select(m.RestoreObjectResult.task_status))) == {'PENDING'}
    assert attempt.job_status == 'Complete' and attempt.succeeded_objects == 2
    assert attempt.report_manifest_key is None and inv.task.state == 'READY'
    profile = inv.session.get(m.AwsConnectionRegion, inv.source.aws_connection_region_id)
    inv.session.refresh(profile)
    profile.active = True
    inv.task.state, inv.task.worker_id = 'RUNNING', w.WORKER_ID
    inv.session.commit()
    w.poll_restore(inv.session, inv.task, inv.settings)
    assert gets == ['manifest.json', 'one.csv', 'manifest.json', 'one.csv', 'two.csv']
    assert set(inv.session.scalars(select(m.RestoreObjectResult.task_status))) == {'SUCCEEDED'}
    assert attempt.report_manifest_key == 'manifest.json' and inv.task.state == 'SUCCEEDED'
    assert len(inv.jobs) == 1 and inv.wave.batch_job_id == 'job-1'


@pytest.mark.parametrize('pause', ['operator', 'task'])
def test_pause_during_create_job_keeps_pause_and_records_accepted_job(inventory, monkeypatch, pause):
    from app import express_admission as admission
    from sqlalchemy.orm import Session
    inv=inventory;inv.add(3)
    original=w.aws_clients(inv.settings,inv.source.aws_region,inv.source)
    def create(**kwargs):
        result=original[1].create_job(**kwargs)
        with Session(inv.session.get_bind()) as operator:
            if pause == 'operator':
                m.pause_wave(inv.wave.id, session=operator)
            else:
                operator.execute(update(m.Wave).where(m.Wave.id==inv.wave.id).values(status='PAUSED'))
                operator.execute(update(m.Task).where(m.Task.id==inv.task.id).values(state='PAUSED'))
                operator.commit()
        # CreateJob has not returned to Sei. Only the persisted intent exists.
        with Session(inv.session.get_bind()) as independent:
            assert independent.get(m.Wave, inv.wave.id).batch_job_id is None
            assert admission.awaiting_capture(independent, {})
        return result
    monkeypatch.setattr(w,'aws_clients',lambda *_a, **_kw:(original[0],SimpleNamespace(create_job=create),original[2]))
    with pytest.raises(prep.SubmissionHeld):run(inv)
    inv.session.expire_all()
    assert inv.wave.status=='PAUSED' and inv.task.state==('CANCELLED' if pause == 'operator' else 'PAUSED')
    assert inv.wave.batch_job_id=='job-1'
    assert receipt(inv)['families']['GLACIER']['phase']=='AWS_ACCEPTED'
    assert len(inv.jobs)==1
    assert set(inv.session.scalars(select(m.ObjectRecord.state))) == {'WAVE_ASSIGNED'}
    assert admission.awaiting_capture(inv.session, {})


@pytest.mark.parametrize('boundary', ['manifest', 'intent', 'legacy', 'partial'])
def test_interrupted_temporary_submission_fences_express_until_recovery(inventory, monkeypatch, boundary):
    from app import express_admission as admission
    from test_express_priority import pilot

    inv = inventory
    inv.add(prep.PAGE + 1)
    source, _, obj, item, task, settings, point = pilot(inv.session, monkeypatch)
    saved = prep._save

    def interrupt(session, current, context, progress, worker):
        saved(session, current, context, progress, worker)
        family = progress['families'].get('GLACIER', {})
        if (family.get('phase') == 'MANIFEST_READY' and boundary != 'partial'
                and family['issue_started'] == (boundary != 'manifest')
                or boundary == 'partial' and family.get('applied_cursor', 0) > 0):
            raise Crash()

    monkeypatch.setattr(prep, '_save', interrupt)
    with pytest.raises(Crash):
        run(inv)
    if boundary == 'legacy':
        progress = receipt(inv)
        del progress['families']['GLACIER']['issue_started']
        inv.session.execute(update(store.preparations).values(progress_json=json.dumps(progress)))
    w.fail_permanently(inv.session, inv.task, 'Simulated interruption')
    with Session(inv.session.get_bind()) as independent:
        assert admission.awaiting_capture(independent, {}) == (boundary != 'manifest')
    if boundary == 'manifest':
        assert not inv.requests
        return
    candidate = m.Wave(source_id=inv.source.id, name='next', restore_days=3, restore_tier='BULK')
    def admit():
        return admission.preflight(inv.session, candidate, 10**12, True, legacy_safe=True)

    assert admit().reason == 'RESTORE_CAPTURE_PENDING'
    # No new barrier for normal operations without runnable Express work.
    source.continuous_transfer_drain_requested = True
    inv.session.flush()
    ordinary = admit()
    assert ordinary.allow and ordinary.reason == 'NO_EXPRESS'
    source.continuous_transfer_drain_requested = False
    inv.session.commit()
    assert not w.claim_continuous_transfer_batch(inv.session, source, settings, task)
    assert obj.multipart_upload_id == 'checkpoint' and obj.transfer_progress_bytes == 1024
    if boundary == 'partial':
        assert set(inv.session.scalars(select(m.ObjectRecord.state).where(
            m.ObjectRecord.wave_id == inv.wave.id))) == {'WAVE_ASSIGNED', 'RESTORE_REQUESTED'}
    # Model an authorized recovery of this same task, not a second submission.
    inv.task.state, inv.wave.status = 'RUNNING', 'READY_FOR_RESTORE'
    inv.session.commit()
    monkeypatch.setattr(prep, '_save', saved)
    run(inv)
    assert len(inv.jobs) == len(inv.uploads) == len(inv.requests) == 1
    assert admission.awaiting_capture(inv.session, point['payload'])
    point['payload']['observed_submissions'] = [inv.task.id]
    assert w.claim_continuous_transfer_batch(inv.session, source, settings, task) == [item]


def test_corrupt_frozen_request_cannot_make_a_new_paid_call(inventory, monkeypatch):
    inv=inventory;inv.add(3)
    original=w.aws_clients(inv.settings,inv.source.aws_region,inv.source)
    def ambiguous(**kwargs):
        original[1].create_job(**kwargs)
        raise TimeoutError()
    monkeypatch.setattr(w,'aws_clients',lambda *_a, **_kw:(original[0],SimpleNamespace(create_job=ambiguous),original[2]))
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
    monkeypatch.setattr(w,'aws_clients',lambda *_a, **_kw:(object(),SimpleNamespace(describe_job=lambda **_kw:{'Job':{'Status':'Complete'}}),'123456789012'))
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
    monkeypatch.setattr(execution,'claim_task',lambda *_a, **_kw:inv.task)
    original=w.aws_clients(inv.settings,inv.source.aws_region,inv.source)
    def create(**kwargs):
        result=original[1].create_job(**kwargs)
        if len(inv.requests)==1:raise TimeoutError()
        return result
    monkeypatch.setattr(w,'aws_clients',lambda *_a, **_kw:(original[0],SimpleNamespace(create_job=create),original[2]))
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
