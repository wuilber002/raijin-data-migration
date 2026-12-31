"""The control grants local preparation only, never transfer."""
import json
from datetime import datetime, timedelta
from types import SimpleNamespace

from fastapi import HTTPException
import pytest
from sqlalchemy import select

from app import express_priority as priority, incremental_pipeline as inc, main, real_worker
from app import express_authorization as control
from test_express_dispatch_control import stable_discovery_resources
from test_express_first_file import proposed
from test_incremental_pipeline import inventory, session, request_body


@pytest.fixture
def operator(proposed, monkeypatch):
    db, source, record = proposed
    monkeypatch.setattr(main, 'RAIJIN_BUILD_REVISION', 'a' * 40)
    admin = main.ConsoleUser(username='owner', password_hash='unused', role='ADMIN')
    db.add(admin)
    db.commit()
    principal = dict(role='ADMIN', id=admin.id)
    request = SimpleNamespace(state=SimpleNamespace(console_principal=principal))

    def post(action, **payload):
        return main.manage_express_preparation(source.id, action, payload, request, db)

    proposal = json.dumps(record)
    result = post('review', proposal=proposal)
    assert result['local_checks_passed']
    body = dict(proposal=proposal, fingerprint=result['candidate_fingerprint'],
                build=main.RAIJIN_BUILD_REVISION, revision=0, confirm=True)
    return db, source, post, body, principal


def test_normal_release_read_only_and_admin_boundary(operator):
    db, source, post, body, principal = operator
    assert main.auth_route_requirement('/api/express-preparation/1/review', 'POST') == main.ConsoleRole.ADMIN
    assert control.status(db, source.id)['inventory_only'] is True
    with pytest.raises(HTTPException) as error:
        post('authorize', **body)
    assert error.value.status_code == 409
    for role in ['VIEWER', 'OPERATOR']:
        principal['role'] = role
        for action in ['review', 'authorize', 'revoke']:
            with pytest.raises(HTTPException) as error:
                post(action, **body)
            assert error.value.status_code == 403
    assert not db.scalar(select(control.grants.c.id))
    assert not priority.incremental_discovery_enabled(source, db)


def exercise_controller_preparation(db, monkeypatch):
    """Sei is busy on a different wave; only the approved singleton may pass."""
    from sqlalchemy.orm import sessionmaker
    from app import express_dispatch_control as dispatch
    from test_restored_transfer_priority import queued

    task = db.scalars(select(main.Task)).one()
    _, other, _, unrelated = queued(db, 'other-source')
    db.delete(unrelated)
    other.status = 'RESTORE_DRAINING'
    poll = main.Task(wave_id=other.id, kind='POLL_RESTORE', state='RUNNING', worker_id='sei',
                     lease_expires_at=main.utcnow() + timedelta(minutes=5))
    ordinary = main.Task(wave_id=other.id, kind='PREPARE_STANDARD',
                         available_at=main.utcnow() - timedelta(minutes=1))
    db.add_all([poll, ordinary])
    db.commit()
    with monkeypatch.context() as controller:
        controller.setattr(real_worker, 'WORKER_ID', 'shin')
        controller.setattr(real_worker, 'WORKER_ROLE', 'raikou-shin')
        controller.setattr(real_worker, 'SessionLocal', sessionmaker(bind=db.bind))
        # Keep the real maintenance wrapper, claim, checkpoints and queue handoff.
        for name in ('reconcile_controller_sources', 'refresh_due_global_aws_pricing',
                     'replan_controller_sources', 'materialize_dynamic_pipeline_horizon',
                     'reconcile_restored_transfer_lane'):
            controller.setattr(real_worker, name, lambda *a, **kw: None)
        with monkeypatch.context() as expired:
            expired.setattr(dispatch, '_now', lambda: main.utcnow() + timedelta(hours=2))
            assert real_worker.claim_task(db, 300, express_preparation_only=True) is None
            db.rollback()
        if db.bind.dialect.name == 'postgresql':
            # An overlapping Sei claim has not yet committed its lease.
            with sessionmaker(bind=db.bind)() as sei:
                sei.execute(select(main.Task.id).where(main.Task.id == task.id).with_for_update())
                assert real_worker.claim_task(db, 300, express_preparation_only=True) is None
                db.rollback()
        real_worker.run_once('raikou-shin')
        db.expire_all()
        assert (task.state, task.worker_id, task.attempts) == ('SUCCEEDED', 'shin', 1), task.error
        assert (poll.state, poll.worker_id) == ('RUNNING', 'sei')
        assert (ordinary.state, ordinary.attempts) == ('READY', 0)
        assert real_worker.claim_task(db, 300, express_preparation_only=True) is None
        db.rollback()


@pytest.mark.parametrize('key,consumer', [
    ('shared/only.bin', 'sei'), ('error.parquet', 'sei'),
    ('error.parquet', 'shin'), ('shared/only.bin', 'shin'),
    ('error.parquet', 'handover'),
])
def test_ui_file_through_dispatch_and_revocation(operator, monkeypatch, key, consumer):
    from app import express_dispatch_control as dispatch, restore_submission
    from app.express_window_reservation import WindowUnavailable, commit_intent
    from sqlalchemy.orm import sessionmaker
    from test_express_dispatch_window import publish_test_budget
    from test_express_priority import snapshot

    db, source, post, body, principal = operator
    # This table is installed separately by production migrations, not Base.metadata.
    commit_intent.create(db.connection(), checkfirst=True)
    monkeypatch.setattr(dispatch.runtime_context, 'boot_identity', lambda: 'a'*36)
    for path in (key, key + '.bak'):
        db.add(main.ObjectRecord(source_id=source.id, object_key=path, destination_object_key=path,
            size_bytes=23_000_000, storage_class='STANDARD', last_modified=main.utcnow(),
            etag='private-etag', state='DISCOVERED'))
    db.commit()
    checked = post('review', inventory_key=key)
    assert checked['reason'] == 'AVAILABLE' and not dispatch.artifact(db)
    assert key not in str(checked)
    del body['proposal']
    body.update(inventory_key=key, fingerprint=checked['candidate_fingerprint'])
    grant = post('authorize', description='Single object', **body)
    job_id = grant['discovery']['job_id']
    config = db.query(main.WaveCreationConfiguration).filter_by(source_id=source.id, mode=inc.MODE).one()
    assert main.wave_configurations.describe(db, config, source)['parameters']['description'] == 'Single object'
    assert not priority.dispatch_permitted(db)
    calls = []
    scope = priority.preparation_scope(db)

    def head(**args):
        calls.append(args)
        return dict(ResponseMetadata={'HTTPStatusCode': 200}, ContentLength=scope.size,
                    ETag='"private-etag"', LastModified=scope.modified)
    monkeypatch.setattr(real_worker, 'aws_clients', lambda *_: (SimpleNamespace(head_object=head), None, None))

    def step():
        job = real_worker.claim_discovery_job(db, 300)
        assert job.id == job_id
        inc.run(db, source, None, job)
        db.expire_all()
        return job.state

    assert step() == 'PAUSED'
    config = db.scalars(select(main.WaveCreationConfiguration)).one()
    main.choose_incremental_scope(source.id, config.id, inc.PreviewChoice(
        job_id=job_id, revision=config.revision, choice='INCLUDE_LISTED'), db)
    assert step() == 'SUCCEEDED'
    assert calls == [dict(Bucket=scope.bucket, Key=key, IfMatch='"private-etag"')]
    if '/' not in key:
        job = db.get(main.DiscoveryJob, job_id)
        assert main.discovery_queue_rows([(job, source)], db)[0]['current_prefix'] is None
        page = main.list_wave_configurations(source.id, None, 50, db, persisted_only=True,
                                             defer_editability=True, request=SimpleNamespace(
                                                 state=SimpleNamespace(console_principal=principal)))
        assert page['items'] and key not in str(page)
        policy = db.execute(select(priority.policies)).one()
        obj = db.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == key))
        assert priority.eligible(policy, source, obj)
        sibling = SimpleNamespace(**(vars(obj) | dict(object_key=key+'.bak', destination_object_key=key+'.bak')))
        assert not priority.eligible(policy, source, sibling)
    assert dispatch.artifact(db).matches(db, first_dispatch=True)
    assert not priority.dispatch_permitted(db)
    state = dispatch.configuration_snapshot(db, source.id)
    assert state['state'] == 'PREPARATION_PENDING'
    post('revoke', revision=1, build=body['build'], confirm=True)
    state = dispatch.configuration_snapshot(db, source.id)
    assert state['state'] == 'OFF' and key not in str(state)
    assert dispatch.configuration_snapshot(db, source.id + 1) is None
    request = SimpleNamespace(state=SimpleNamespace(console_principal=principal))

    def authorize(**overrides):
        payload = {k: state[k] for k in ('revision', 'job_id', 'build', 'generation', 'boot')}
        payload.update(confirm=True)
        return main.manage_express_dispatch(source.id, 'authorize', payload | overrides, request, db)

    for invalid in (dict(job_id=job_id+1), dict(confirm=False), dict(boot='b'*36),
                    dict(gates_accepted=dict.fromkeys(dispatch.GATES, True))):
        with pytest.raises(HTTPException):
            authorize(**invalid)
        db.rollback()
    settings = main.runtime_settings(db)
    real_worker.release_dynamic_restore_horizon(db, settings)
    assert not db.scalar(select(main.Task.id))
    assert authorize()['state'] == 'AUTHORIZED'
    audit = db.scalars(select(main.ConsoleAuthAuditEvent).where(
        main.ConsoleAuthAuditEvent.event_type == 'EXPRESS_DISPATCH_AUTHORIZED')).one()
    assert json.loads(audit.detail_json)['gates'] == []
    assert priority.dispatch_permitted(db)
    real_worker.release_dynamic_restore_horizon(db, settings)
    monkeypatch.setattr(real_worker, 'aws_clients', lambda *_: pytest.fail('Unexpected provider call'))
    monkeypatch.setattr(real_worker, 'capture_source_completion_estimate',
                        lambda *_: pytest.fail('P0 must not aggregate the entire source'))
    if consumer == 'shin':
        exercise_controller_preparation(db, monkeypatch)
    else:
        task = real_worker.claim_task(db, 300, real_worker.RAIKOU_RESTORE_TASK_KINDS)
        assert task and task.kind == 'PREPARE_STANDARD'
        restore_submission.submit(db, task, settings, real_worker)
    db.expire_all()
    item = db.scalars(select(main.TransferQueueItem)).one()
    assert item.state == 'READY' and not db.scalar(select(main.RestoreAttempt.id))
    assert db.get(main.ObjectRecord, item.object_id).object_key == key
    stamp = main.utcnow()
    with monkeypatch.context() as risk:
        point = snapshot(stamp)
        point['payload']['reason'] = 'AT_RISK'
        risk.setattr(priority, 'published', lambda *_, **__: point)
        assert priority.candidate(db, {source.id}, stamp, claim=True) is None
        assert not item.lease_token and not item.attempts
    db.add(main.RuntimeLaneControlState(id=1, approved_workers=2, effective_worker_cap=2))
    obj = db.get(main.ObjectRecord, item.object_id)
    obj.multipart_upload_id, obj.multipart_upload_marker, obj.multipart_part_size = 'upload', 'marker', 16777216
    publish_test_budget(db, snapshot(stamp))
    db.commit()
    from app import wave_health
    assert not wave_health.collect(db)['waves']
    with monkeypatch.context() as expired:
        expired.setattr(dispatch, '_now', lambda: stamp + timedelta(hours=2))
        alert = wave_health.collect(db)['waves'][item.wave_id]
        assert alert == dict(severity='danger', legacy_dispatch=dict(
            source_id=source.id, job_id=job_id, state='EXPIRED'))
        expired.setattr(dispatch.runtime_context, 'boot_identity', lambda: 'b'*36)
        assert wave_health.collect(db)['waves'][item.wave_id]['legacy_dispatch']['state'] == 'CHANGED'
        wave = db.get(main.Wave, item.wave_id)
        original = wave.status
        for hidden in ('PAUSED', 'COMPLETED'):
            wave.status = hidden
            db.flush()
            assert item.wave_id not in wave_health.collect(db)['waves']
        wave.status = original
        db.flush()
    assert not wave_health.collect(db)['waves']
    assert (obj.multipart_upload_id, obj.multipart_upload_marker) == ('upload', 'marker')
    monkeypatch.setattr(real_worker, 'SessionLocal', sessionmaker(bind=db.bind))
    monkeypatch.setattr(real_worker, 'utcnow', lambda: stamp)
    monkeypatch.setattr(real_worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(priority, 'published', lambda *_, **__: snapshot(stamp))
    if consumer == 'handover':
        from app import express_import as p, express_import_authority as grants
        item.state = 'MULTIPART_RESUME'
        obj.restored_at = stamp - timedelta(days=4)
        db.commit()
        assert dispatch.diagnostics(db)['reason'] == 'ELIGIBLE'
        item.retry_at = stamp + timedelta(minutes=10)
        db.flush()
        assert dispatch.diagnostics(db)['reason'] == 'BACKOFF'
        assert not real_worker._continuous_ready_item_count(db, source.id, stamp)
        db.rollback()
        with pytest.raises(HTTPException):
            main.manage_express_dispatch(source.id, 'handover', dict(revision=1, job_id=job_id,
                build=body['build'], confirm=True, wave_id=item.wave_id, boot=state['boot'],
                generation=state['generation']), request, db)
        db.rollback()
        main.manage_express_dispatch(source.id, 'revoke', dict(revision=1, job_id=job_id,
            build=body['build'], confirm=True), request, db)
        panel = dispatch.configuration_snapshot(db, source.id)
        assert panel['handover_wave_id'] == item.wave_id
        payload = {k: panel[k] for k in ('revision','job_id','build','boot','generation')}
        payload.update(confirm=True, wave_id=item.wave_id)
        with pytest.raises(HTTPException):
            main.manage_express_dispatch(source.id, 'handover', payload | dict(wave_id=-1), request, db)
        db.rollback()
        db.execute(p.active.insert().values(slot=1, run_id=999, wave_id=999))
        with pytest.raises(HTTPException):
            main.manage_express_dispatch(source.id, 'handover', payload, request, db)
        db.rollback()
        main.manage_express_dispatch(source.id, 'handover', payload, request, db)
        wave = db.get(main.Wave, item.wave_id)
        assert dispatch.configuration_snapshot(db, source.id) is None
        assert grants.authority(db, wave, obj, stamp + timedelta(days=1)) == grants.HANDOVER_END
        assert priority.candidate(db, {source.id}, stamp, claim=True) is item
        assert (obj.multipart_upload_id, obj.multipart_upload_marker) == ('upload', 'marker')
        from test_restored_transfer_priority import queued
        _, other, _, _ = queued(db, 'ordinary-page')
        db.add_all(main.Task(wave_id=other.id, kind='TRANSFER_CONTINUOUS',
            available_at=stamp - timedelta(hours=1)) for _ in range(64))
        db.commit()
        transfer = real_worker.claim_task(db, 300, frozenset({'TRANSFER_CONTINUOUS'}))
        assert transfer and transfer.wave_id == wave.id
        assert real_worker.claim_continuous_transfer_batch(db, source, settings, transfer) == [item]
        db.commit()
        gate = real_worker.express_dispatch_options(db, item, source)['express_window']
        assert dispatch.configuration_snapshot(db, source.id) is None
        db.commit()
        with gate.admit((100,), part_numbers=(1,), request_ids={}, upload_id='upload'):
            assert gate.issue_hold(('upload', 'marker', 16777216)) is None
        scope = db.scalar(select(p.approvals.c.scope))
        p.change(db, source.id, wave.pipeline_run_id, 'revoke', dict(scope=scope, confirm=True), principal['id'])
        assert grants.authority(db, wave, obj, stamp) is None
        return
    transfer = real_worker.claim_task(db, 300, frozenset({'TRANSFER_CONTINUOUS'}))
    assert transfer and real_worker.claim_continuous_transfer_batch(db, source, settings, transfer) == [item]
    db.commit()
    gate = real_worker.express_dispatch_options(db, item, source)['express_window']
    db.commit()
    with gate.admit((100,), part_numbers=(1,), request_ids={}, upload_id='upload'):
        assert gate.issue_hold(('upload', 'marker', 16777216)) is None
        main.manage_express_dispatch(source.id, 'revoke', dict(revision=1, job_id=job_id,
            build=body['build'], confirm=True), request, db)
        assert gate.issue_hold(('upload', 'marker', 16777216)) == 'DISPATCH_PAUSED'
    assert not priority.dispatch_permitted(db)
    with pytest.raises(WindowUnavailable):
        real_worker.express_dispatch_options(db, item, source)


@pytest.fixture
def enabled(operator, monkeypatch):
    monkeypatch.setattr(priority, 'OPERATIONAL_PREPARATION', True)
    assert not priority.observer_build()
    return operator


@pytest.mark.parametrize('change', [
    dict(last_modified='2026-12-22T14:00:00+00:60'),
    dict(last_modified='2026-12-22T12:00:00-00:60'),
    dict(etag='"private-etag'), dict(etag='""private-etag""'),
])
def test_malformed_identity_cannot_reuse_valid_preparation_fingerprint(enabled, change):
    db, source, post, body, _ = enabled
    proposal = json.dumps(json.loads(body['proposal']) | change)
    with pytest.raises(HTTPException, match='EXPRESS_INVALID_PROPOSAL'):
        post('authorize', **(body | dict(proposal=proposal)))
    db.rollback()
    assert control.status(db, source.id)['state'] == 'OFF'
    with pytest.raises(HTTPException, match='EXPRESS_INVALID_PROPOSAL'):
        post('review', proposal=proposal)
    assert not db.scalar(select(control.grants.c.id))


def test_destination_conflict_after_review_prevents_authorization(enabled):
    db, source, post, body, _ = enabled
    key = json.loads(body['proposal'])['key']
    db.add(main.ObjectRecord(source_id=source.id, object_key='/' + key, destination_object_key=key,
        size_bytes=123, storage_class='STANDARD'))
    db.commit()
    with pytest.raises(HTTPException, match='EXPRESS_REVIEW_FAILED'):
        post('authorize', **body)
    db.rollback()
    assert control.status(db, source.id)['state'] == 'OFF'
    assert post('review', proposal=body['proposal'])['reason'] == 'DESTINATION_CONFLICT'


def test_recheck_and_revoke(enabled, monkeypatch):
    db, source, post, body, _ = enabled
    for patch in [dict(confirm=1), dict(fingerprint=''), dict(build='b' * 40),
                  dict(proposal=body['proposal'].replace('private-etag', 'other')),
                  dict(proposal='x' * 16385), dict(revision=1)]:
        with pytest.raises(HTTPException):
            post('authorize', **(body | patch))
        db.rollback()
    result = post('authorize', **body)
    assert result['state'] == 'AUTHORIZED' and result['revision'] == 1
    assert 'private' not in str(result) and body['fingerprint'] not in str(result)
    assert not priority.incremental_discovery_enabled() and not priority.PILOT_ENABLED
    assert priority.incremental_discovery_enabled(source, db)
    assert control.status(db, source.id + 1)['state'] == 'OTHER_SOURCE'
    with pytest.raises(HTTPException):
        post('authorize', **body)
    db.rollback()
    with monkeypatch.context() as changed:
        changed.setattr(main, 'RAIJIN_BUILD_REVISION', 'b' * 40)
        assert priority.preparation_scope(db) is None
    with monkeypatch.context() as changed:
        changed.setattr(priority, 'PILOT_OPERATOR_APPROVED', True)
        assert priority.preparation_scope(db) is None
    with monkeypatch.context() as changed:
        changed.setattr(main, 'utcnow', lambda: result['expires_at'])
        assert priority.preparation_scope(db) is None
        assert control.status(db, source.id)['state'] == 'EXPIRED'
    source.destination_bucket = 'changed'
    assert priority.preparation_scope(db) is None
    db.rollback()
    assert post('revoke', revision=1, build=body['build'], confirm=True)['state'] == 'OFF'
    assert not priority.incremental_discovery_enabled(source, db)
    assert db.scalar(select(control.grants.c.proposal)) is None
    evidence = db.scalars(select(main.ConsoleAuthAuditEvent).where(
        main.ConsoleAuthAuditEvent.event_type.like('EXPRESS_PREPARATION_%'))).all()
    assert len(evidence) == 2 and all('private' not in row.detail_json for row in evidence)


def test_new_preparation_cannot_bypass_unsettled_dispatch(enabled):
    from test_express_dispatch_control import previous_dispatch

    db, source, post, body, _ = enabled
    obj, item = previous_dispatch(db)
    with pytest.raises(HTTPException, match='EXPRESS_PREVIOUS_DISPATCH_HELD'):
        post('authorize', **body)
    db.rollback()
    panel = control.status(db, source.id)
    assert panel['state'] == 'PREVIOUS_DISPATCH_HELD' and 'private' not in str(panel)
    assert not db.scalar(select(control.grants.c.id))
    assert obj.multipart_upload_marker == 'private-marker'
    assert item.state == 'MULTIPART_RESUME'


def test_preparation_requires_dispatch_revocation_even_after_expiry(enabled):
    from datetime import timedelta
    from app.express_dispatch_control import dispatch_control
    from test_restored_transfer_priority import queued

    db, source, post, body, _ = enabled
    previous, wave, obj, _ = queued(db, 'previous')
    stamp = main.utcnow() - timedelta(hours=2)
    db.execute(dispatch_control.insert().values(id=1, revision=1, source_id=previous.id,
        job_id=1, build='b'*40, boot='old-boot', generation=0, candidate='c'*64,
        fingerprint='d'*64, issued_at=stamp, expires_at=stamp + timedelta(hours=1)))
    db.commit()
    assert control.status(db, source.id)['state'] == 'DISPATCH_PENDING'
    with pytest.raises(HTTPException, match='EXPRESS_REVOKE_FIRST'):
        post('authorize', **body)
    db.rollback()
    assert not db.scalar(select(control.grants.c.id))
    db.execute(dispatch_control.update().values(revision=2, revoked_at=main.utcnow()))
    db.commit()
    assert control.status(db, source.id)['state'] == 'PREVIOUS_DISPATCH_HELD'
    with pytest.raises(HTTPException, match='EXPRESS_PREVIOUS_DISPATCH_HELD'):
        post('authorize', **body)
    db.rollback()
    run = main.DynamicPipelineRun(source_id=previous.id)
    db.add(run)
    db.flush()
    wave.pipeline_run_id = run.id
    db.add(main.ImportPipelineItem(pipeline_run_id=run.id, object_id=obj.id, sequence=1, wave_id=wave.id))
    db.execute(inc.batch_runs.insert().values(run_id=run.id, job_id=1, priority=0))
    db.commit()
    assert control.status(db, source.id)['state'] == 'OFF'
    assert post('authorize', **body)['state'] == 'AUTHORIZED'
    obj.multipart_upload_marker = 'late-marker'
    db.commit()
    assert control.status(db, source.id)['state'] == 'REVOKE_ONLY'
    assert priority.preparation_scope(db, lock=True) is None
    assert post('revoke', revision=1, build=body['build'], confirm=True)['state'] == 'OFF'
    assert control.status(db, source.id)['state'] == 'PREVIOUS_DISPATCH_HELD'


@pytest.mark.parametrize('authorized', [False, True])
def test_expired_commit_reservation_blocks_preparation_not_revocation(enabled, authorized):
    from datetime import timedelta
    from app.express_window_reservation import reservation

    db, source, post, body, _ = enabled
    if authorized:
        assert post('authorize', **body)['state'] == 'AUTHORIZED'
    db.execute(reservation.insert().values(id=1, item_id=123, token='private', lease_token='private',
        part_count=0, reserved_bytes=0, valid_until=main.utcnow() - timedelta(hours=1)))
    db.commit()
    if authorized:
        assert priority.preparation_scope(db, lock=True) is None
        assert control.status(db, source.id)['state'] == 'MULTIPART_HELD'
        assert post('revoke', revision=1, build=body['build'], confirm=True)['state'] == 'OFF'
        body = body | dict(revision=2)
    with pytest.raises(HTTPException, match='EXPRESS_MULTIPART_PENDING') as error:
        post('authorize', **body)
    assert error.value.status_code == 409
    db.rollback()
    pending = control.status(db, source.id)
    assert pending['state'] == 'MULTIPART_PENDING' and 'private' not in str(pending)
    assert not db.scalar(select(control.grants.c.proposal))
    assert db.scalar(select(reservation.c.token)) == 'private'


def test_configuration_page_reads_one_preparation_snapshot(enabled, monkeypatch):
    from sqlalchemy import event

    db, source, post, body, principal = enabled
    request = SimpleNamespace(state=SimpleNamespace(console_principal=principal))
    post('authorize', **body)
    main.create_incremental_pipeline(source.id, request_body(
        prefix_uri=json.loads(body['proposal'])['prefix_uri']), db)
    statements = []

    def record(conn, cursor, statement, *args):
        if 'express_preparation_control' in statement:
            statements.append(statement)

    def page(role, reads):
        principal['role'] = role
        statements.clear()
        event.listen(db.bind, 'before_cursor_execute', record)
        try:
            result = main.list_wave_configurations(source.id, None, 50, db, persisted_only=True,
                                                    defer_editability=True, request=request)
        finally:
            event.remove(db.bind, 'before_cursor_execute', record)
        assert len(statements) == reads
        assert ('express_control' in result) == (role == 'ADMIN')
        assert 'private-etag' not in str(result) and body['fingerprint'] not in str(result)
        return result

    for role in ('ADMIN', 'OPERATOR', 'VIEWER'):
        result = page(role, 1)
        assert result['incremental_enabled'] and result['items'][0]['preparation_mode'] == 'SINGLE_USE'
    from app.express_window_reservation import reservation
    db.execute(reservation.insert().values(id=1, item_id=123, token='private-token', lease_token='lease',
        part_count=0, reserved_bytes=0, valid_until=main.utcnow()))
    held = page('ADMIN', 1)
    assert held['express_control']['state'] == 'MULTIPART_HELD'
    assert not held['incremental_enabled'] and 'preparation_mode' not in held['items'][0]
    assert 'private-token' not in str(held)
    db.rollback()
    post('revoke', revision=1, build=body['build'], confirm=True)
    result = page('ADMIN', 1)
    assert result['express_control']['state'] == 'OFF'
    assert not result['incremental_enabled'] and 'preparation_mode' not in result['items'][0]
    monkeypatch.setattr(priority, 'OPERATIONAL_PREPARATION', False)
    monkeypatch.setattr(priority, 'UI_SINGLE_FILE', False)
    assert not page('ADMIN', 0)['express_control']['enabled']


def test_postgres_competing_authorization_preserves_revocation(enabled):
    from sqlalchemy.orm import Session

    db, _, post, body, _ = enabled
    if db.get_bind().dialect.name != 'postgresql':
        pytest.skip('PostgreSQL transaction advisory locks')
    with Session(db.bind) as other:
        control.lock_grant_issuance(other)
        with pytest.raises(HTTPException, match='EXPRESS_REFRESH_REQUIRED'):
            post('authorize', **body)
        db.rollback()
        other.rollback()
        assert post('authorize', **body)['state'] == 'AUTHORIZED'
        control.lock_grant_issuance(other)
        assert post('revoke', revision=1, build=body['build'], confirm=True)['state'] == 'OFF'


def test_revoke_preparation_does_not_wait_for_reservation_metadata(enabled):
    db, source, post, body, principal = enabled
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL table locks')
    post('authorize', **body)
    request = SimpleNamespace(state=SimpleNamespace(console_principal=principal))

    def page():
        db.connection().exec_driver_sql("SET LOCAL lock_timeout = '350ms'")
        result = main.list_wave_configurations(source.id, None, 50, db, persisted_only=True,
                                                defer_editability=True, request=request)
        assert not result['incremental_enabled']
        assert body['fingerprint'] not in str(result) and 'private-etag' not in str(result)
        assert db.connection().exec_driver_sql("SHOW lock_timeout").scalar() == '350ms'
        return result['express_control']

    with db.bind.connect() as blocker:
        blocker.exec_driver_sql('LOCK express_multipart_window_reservations IN ACCESS EXCLUSIVE MODE')
        assert control.configuration_snapshot(db, SimpleNamespace(id=source.id+1))[1]['state'] == 'CONTROL_UNAVAILABLE'
        panel = page()
        assert panel['state'] == 'REVOKE_ONLY'
        receipt = post('revoke', revision=panel['revision'], build=panel['build'], confirm=True)
        assert receipt['state'] == 'OFF' and receipt['revision'] == 2
        assert blocker.scalar(select(control.grants.c.proposal)) is None
        assert page()['state'] == 'CONTROL_UNAVAILABLE'
        with pytest.raises(HTTPException, match='EXPRESS_STALE'):
            post('revoke', revision=panel['revision'], build=panel['build'], confirm=True)
        db.rollback()
    assert control.status(db, source.id)['state'] == 'OFF'


def test_postgres_revocation_serializes_with_preparation(enabled):
    from sqlalchemy.exc import OperationalError
    from sqlalchemy.orm import Session
    db, source, post, body, principal = enabled
    if db.get_bind().dialect.name != 'postgresql':
        pytest.skip('PostgreSQL row locking')
    post('authorize', **body)
    assert priority.preparation_scope(db, lock=True)
    with Session(db.get_bind()) as other:
        with pytest.raises(OperationalError) as error:
            control.change(other, source.id, principal['id'], revision=1,
                           build=body['build'], revoke=True)
        assert error.value.orig.sqlstate == '55P03'
        other.rollback()
        db.commit()
        control.change(other, source.id, principal['id'], revision=1, build=body['build'], revoke=True)
        other.commit()
    assert priority.preparation_scope(db) is None


@pytest.mark.parametrize('change', [
    dict(ETag='other'), dict(ContentLength=42), dict(LastModified=None),
    dict(StorageClass='GLACIER'), dict(ArchiveStatus='ARCHIVE_ACCESS'),
    dict(Restore='ongoing-request="false"'), dict(DeleteMarker=True),
    dict(ResponseMetadata={'HTTPStatusCode': 404}), dict(Key='private folder/first.bak'),
])
def test_exact_head_mismatch_never_stages_a_file(enabled, monkeypatch, change):
    db, source, post, body, _ = enabled
    review = post('review', proposal=body['proposal'], selection='EXACT_KEY')
    body.update(selection='EXACT_KEY', fingerprint=review['candidate_fingerprint'])
    grant = post('authorize', **body)
    scope = priority.preparation_scope(db)
    config = main.create_incremental_pipeline(source.id, request_body(
        prefix_uri=None, preparation_revision=grant['revision']), db)
    main.request_incremental_discovery(source.id, config['configuration_id'],
        inc.DiscoveryRequest(request_id='first-request', revision=config['revision']), db)
    response = dict(ResponseMetadata={'HTTPStatusCode': 200}, ContentLength=scope.size,
                    ETag=scope.etag, LastModified=scope.modified) | change
    calls = []
    def head(**request):
        calls.append(request)
        return response
    monkeypatch.setattr(real_worker, 'aws_clients', lambda *_: (SimpleNamespace(head_object=head), None, None))
    job = real_worker.claim_discovery_job(db, 300)
    inc.run(db, source, None, job)
    assert calls == [dict(Bucket=scope.bucket, Key=scope.key, IfMatch='"private-etag"')]
    assert job.state == 'FAILED' and scope.key not in job.error
    assert not db.scalar(select(inc.items.c.job_id))
    assert not db.scalar(select(main.Wave.id))


def test_inventory_file_rechecks_identity_and_never_falls_back_to_new(enabled):
    db, source, post, body, _ = enabled
    key = 'shared/path with spaces/%2F+Á.zip'
    for invalid in (None, '', '  ', '/folder/name', 'folder/', 's3://bucket/file', key+'\nother'):
        with pytest.raises(HTTPException, match='EXPRESS_INVALID_PROPOSAL'):
            post('review', inventory_key=invalid)
    with pytest.raises(HTTPException, match='EXPRESS_INVALID_PROPOSAL'):
        post('review', inventory_key=key, proposal=body['proposal'])
    obj = main.ObjectRecord(source_id=source.id, object_key=key, destination_object_key=key,
        size_bytes=16*1024**2, storage_class='STANDARD', etag='private-etag',
        last_modified=main.utcnow(), state='DISCOVERED')
    db.add(obj)
    db.commit()
    assert post('review', inventory_key=key.lower())['reason'] == 'NOT_IN_INVENTORY'
    assert post('review', inventory_key=key)['reason'] == 'OUTSIDE_FIRST_FILE_SCOPE'
    obj.size_bytes += 1
    obj.storage_class = 'GLACIER'
    assert not post('review', inventory_key=key)['local_checks_passed']
    obj.storage_class = 'STANDARD'
    db.commit()
    result = post('review', inventory_key=key)
    assert result['reason'] == 'AVAILABLE' and key not in str(result) and obj.etag not in str(result)
    del body['proposal']
    body.update(inventory_key=key, fingerprint=result['candidate_fingerprint'])
    obj.etag = 'another'
    db.commit()
    with pytest.raises(HTTPException, match='EXPRESS_REVIEW_FAILED'):
        post('authorize', **body)
    db.rollback()
    db.delete(obj)
    db.commit()
    with pytest.raises(HTTPException, match='EXPRESS_REVIEW_FAILED'):
        post('authorize', **body)
    db.rollback()
    assert not db.scalar(select(control.grants.c.id))


@pytest.mark.parametrize('exact', [False, True, 'inventory', 'root'])
@pytest.mark.parametrize('revoke', ['during_list', 'at_preview', 'after_choice', None])
def test_operational_single_listing(enabled, monkeypatch, revoke, exact):
    db, source, post, body, _ = enabled
    if exact:
        record = json.loads(body['proposal'])
        del record['prefix_uri']
        if exact == 'root':
            record['key'] = 'error.parquet'
        for key in [record['key'], record['key']+'.bak', 'private folder/other']:
            db.add(main.ObjectRecord(source_id=source.id, object_key=key, destination_object_key=key,
                size_bytes=record['size_bytes'], storage_class='STANDARD', etag=record['etag'],
                last_modified=datetime.fromisoformat(record['last_modified'].replace('Z', '+00:00')),
                state='DISCOVERED'))
        db.commit()
        proposal = json.dumps(record)
        checked = post('review', proposal=proposal, selection='EXACT_KEY')
        assert checked['reason'] == 'AVAILABLE' and checked['candidate_fingerprint'] != body['fingerprint']
        with pytest.raises(HTTPException, match='EXPRESS_REVIEW_FAILED'):
            post('authorize', **body, selection='EXACT_KEY')
        db.rollback()
        body.update(proposal=json.dumps(record | dict(selection='EXACT_KEY')),
                    fingerprint=checked['candidate_fingerprint'])
        with pytest.raises(HTTPException, match='EXPRESS_INVALID_PROPOSAL'):
            post('authorize', **body, selection='PREFIX')
        db.rollback()
        if exact in ('inventory', 'root'):
            assert post('review', inventory_key=record['key']) == checked
            del body['proposal']
            body['inventory_key'] = record['key']
    grant = post('authorize', **body)
    scope = priority.preparation_scope(db)
    with pytest.raises(HTTPException):
        main.create_incremental_pipeline(source.id, request_body(), db)
    db.rollback()
    if exact:
        _, panel = control.configuration_snapshot(db, source)
        assert panel['selection'] == 'EXACT_KEY' and 'private' not in str(panel)
        with pytest.raises(HTTPException, match='EXPRESS_REFRESH_REQUIRED'):
            main.create_incremental_pipeline(source.id, request_body(prefix_uri=None, preparation_revision=2), db)
        db.rollback()
        payload = request_body(prefix_uri=None, preparation_revision=grant['revision'])
    else:
        payload = request_body(prefix_uri=json.loads(body['proposal'])['prefix_uri'])
    config = main.create_incremental_pipeline(source.id, payload, db)
    job_id = main.request_incremental_discovery(source.id, config['configuration_id'],
        inc.DiscoveryRequest(request_id='first-request', revision=config['revision']), db)['job_id']

    def fetch(**kwargs):
        if revoke == 'during_list':
            post('revoke', revision=1, build=body['build'], confirm=True)
        if exact:
            assert kwargs == dict(Bucket=scope.bucket, Key=scope.key, IfMatch='"private-etag"')
            return dict(ResponseMetadata={'HTTPStatusCode': 200}, ContentLength=scope.size,
                        ETag='"private-etag"', LastModified=scope.modified)
        assert kwargs == dict(Bucket=scope.bucket, Prefix=scope.prefix, MaxKeys=2)
        return dict(Name=scope.bucket, Prefix=scope.prefix, MaxKeys=2,
                    IsTruncated=False, KeyCount=1, Contents=[dict(Key=scope.key, Size=scope.size,
            ETag=scope.etag, LastModified=scope.modified, StorageClass='STANDARD')])
    s3 = SimpleNamespace(head_object=fetch) if exact else SimpleNamespace(list_objects_v2=fetch)
    monkeypatch.setattr(real_worker, 'aws_clients', lambda *_: (s3, None, None))

    def step():
        job = real_worker.claim_discovery_job(db, 300)
        assert job.id == job_id
        inc.run(db, source, None, job)
        db.expire_all()
        return job.state
    if revoke == 'during_list':
        assert step() == 'READY'
        assert real_worker.claim_discovery_job(db, 300) is None
        assert not db.scalar(select(inc.items.c.job_id))
        assert not db.scalar(select(main.Wave.id))
    def accept():
        main.choose_incremental_scope(source.id, config['configuration_id'],
            inc.PreviewChoice(job_id=job_id, revision=config['revision'], choice='INCLUDE_LISTED'), db)

    if revoke:
        if revoke in ('at_preview', 'after_choice'):
            assert step() == 'PAUSED'
            if revoke == 'after_choice':
                accept()
                with monkeypatch.context() as clock:
                    clock.setattr(main, 'utcnow', lambda: grant['expires_at'])
                    assert real_worker.claim_discovery_job(db, 300) is None
                db.rollback()
            post('revoke', revision=1, build=body['build'], confirm=True)
        if exact in ('inventory', 'root'):
            assert not post('review', inventory_key=record['key']+'.bak')['local_checks_passed']
            result = post('review', inventory_key=record['key'])
        else:
            changed = body['proposal'].replace('private-etag', 'new-etag')
            assert not post('review', proposal=changed)['local_checks_passed']
            result = post('review', proposal=body['proposal'])
        assert result['local_checks_passed'] and result['resume_job'] == job_id
        with pytest.raises(HTTPException):
            post('authorize', **(body | dict(revision=2)))
        db.rollback()
        post('authorize', **(body | dict(revision=2, resume_job=job_id)))
        assert db.scalars(select(inc.batches.c.job_id)).one() == job_id
    else:
        assert step() == 'PAUSED'
    if revoke != 'during_list':
        monkeypatch.setattr(real_worker, 'aws_clients', lambda *_: pytest.fail('No second listing'))
        if revoke != 'after_choice':
            accept()
        assert step() == 'SUCCEEDED'
        assert db.scalars(select(main.Wave.id)).one()
        if exact:
            assert db.scalars(select(inc.items.c.object_key)).one() == scope.key
            assert db.scalars(select(main.ObjectRecord.object_key).where(
                main.ObjectRecord.wave_id.is_not(None))).one() == scope.key
    for model in (main.Task, main.RestoreAttempt, main.TransferQueueItem):
        assert not db.scalar(select(model.id))
