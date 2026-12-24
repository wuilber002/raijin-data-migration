"""Real Raiju entrypoint and multipart coordinator across isolated processes."""
import io
import os
from datetime import timedelta
from multiprocessing import get_context
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app import express_priority, main, real_worker as worker, restore_submission
from test_incremental_pipeline import inventory, listing, listed_batch, page, scope, session
from app import console_read_models as rm, restore_slack
from test_console_read_models import settle


DATA = b'abcdefghijklmnopq'


def _turn(schema, stage, modified, now, sender):
    from app import transfer_execution as executor, transfer_timing
    url = make_url(os.environ['RAIJIN_TEST_POSTGRES_URL'])
    assert url.host in ('127.0.0.1', 'localhost') and url.database == 'maintenance_test'
    assert schema.startswith('restore_priority_test_') and schema.replace('_', '').isalnum()
    engine = create_engine(url, connect_args={'options': f'-c search_path={schema}'})
    executor.SessionLocal = worker.SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)
    worker.WORKER_ID = 'raiju-restart'
    express_priority.PILOT_ENABLED = stage != 'rollback'
    telemetry = []
    transfer_timing._emit_console = lambda payload, **kw: telemetry.append(payload)
    main.utcnow = rm.now = worker.utcnow = lambda: now
    worker.DIRECT_SHA_LIMIT = 4
    worker.effective_multipart_part_size = lambda *_: 4
    worker._raiju_host_capacity = lambda *_: worker.RaijuHostCapacity(8, 1, 'test', 8 << 30, 12 << 30)
    s3, dest = Mock(), Mock()
    worker.aws_clients = lambda *_: (s3, None, None)
    worker.read_oci_runtime_config = lambda: {}
    worker.oci.auth.signers.InstancePrincipalsSecurityTokenSigner = object
    worker.resolve_object_storage_namespace = lambda *_: ('test', None)
    worker.object_storage_client = lambda *a, **kw: dest
    s3.head_object.return_value = dict(ETag='"opaque"', ContentLength=len(DATA), LastModified=modified)
    s3.get_object_tagging.return_value = {'TagSet': []}
    def read(**args):
        assert args['IfMatch'] == '"opaque"'
        lo, hi = map(int, args['Range'][6:].split('-'))
        return dict(Body=io.BytesIO(DATA[lo:hi+1]))
    s3.get_object.side_effect = read
    dest.create_multipart_upload.return_value.data.upload_id = 'restart'
    dest.list_multipart_upload_parts.return_value = SimpleNamespace(headers={}, data=[
        dict(partNumber=i, size=4, etag=str(i)) for i in range(1, 5)])
    def upload(ns, bucket, key, uid, number, payload, **kw):
        assert uid == 'restart' and payload == DATA[(number-1)*4:number*4]
        return SimpleNamespace(headers={'etag': str(number)})
    dest.upload_part.side_effect = upload
    if stage == 'stop':
        run = worker.raiju_multipart.run
        def stop_after_window(numbers, size, cap, check, copy, save, digest, report, **options):
            def interrupt(*values):
                report(*values)
                worker.request_worker_shutdown()
            return run(numbers, size, cap, check, copy, save, digest, interrupt, **options)
        worker.raiju_multipart.run = stop_after_window
    executor.run_once('raiju')
    if stage == 'rollback':
        assert not s3.mock_calls and not dest.mock_calls
    windows = [row['multipart'] for row in telemetry if 'multipart' in row]
    expected = {'stop': [(4, 16)], 'resume': [(1, 1)]}
    with executor.SessionLocal() as db:
        item = db.scalars(select(main.TransferQueueItem)).one()
        from app import express_decisions
        context = (stage, windows, dest.upload_part.call_count, item.state, item.decision_reason,
                   db.get(main.Wave, item.wave_id).status, db.get(main.ObjectRecord, item.object_id).state,
                   list(db.execute(select(express_decisions.history.c.reason))),
                   [row.get('no_claim_reasons') for row in telemetry],
                   item.available_at, item.retry_at, now,
                   list(db.execute(select(main.Task.state, main.Task.available_at, main.Task.error))))
    assert [(row['parallel_parts'], row['bytes']) for row in windows] == expected.get(stage, []), context
    if stage in expected:
        assert any('claim' in row.get('phases', {}) for row in telemetry)
    sender.send((sorted(call.args[4] for call in dest.upload_part.call_args_list),
                 dest.create_multipart_upload.call_count, dest.commit_multipart_upload.call_count))
    sender.close()
    engine.dispose()


def test_restart_raiju_with_pressure_then_resume_once(listing, monkeypatch):
    db, source, _, _ = listing
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('Process restart requires shared PostgreSQL')
    schema = db.scalar(text('SELECT current_schema()'))
    data = page('approved/restart')
    entry = data['Contents'][0]
    entry['Size'] = len(DATA)
    listed_batch(listing, 'worker-restart', data)
    run = db.scalars(select(main.DynamicPipelineRun)).one()
    wave = db.scalars(select(main.Wave)).one()
    assert main._prepare_standard_waves(db, run, [wave], 2, main.utcnow()) == {wave.id}
    db.add(main.RuntimeLaneControlState(id=1, approved_workers=2, effective_worker_cap=2))
    main.runtime_settings(db).raiju_transfer_timing_enabled = True
    db.commit()
    task = worker.claim_task(db, 300, worker.RAIKOU_RESTORE_TASK_KINDS)
    restore_submission.submit(db, task, main.runtime_settings(db), worker)
    at = main.utcnow() + timedelta(seconds=1)
    protected = main.Wave(source_id=source.id, name='protected', max_bytes=10**12,
                          restore_days=3, restore_tier='BULK', status='RESTORING')
    db.add(protected)
    db.flush()
    db.add(main.ObjectRecord(source_id=source.id, wave_id=protected.id, object_key='archive/pending',
        storage_class='DEEP_ARCHIVE', state='RESTORING', size_bytes=10**12,
        restore_requested_at=at-timedelta(days=3)+timedelta(hours=6)))
    db.add_all(main.RuntimeLaneMeasurement(observed_at=at-timedelta(seconds=age),
        aggregate_mbps=900, active_workers=2) for age in (0,20,40))
    db.commit()
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    monkeypatch.setattr(rm, 'now', lambda: now)
    now = at
    with db.bind.begin() as connection:
        rm.install(connection)
    rm.start_bootstrap(db.bind)
    settle(db.bind, max_turns=200)
    ctx = get_context('spawn')

    def preserved_state():
        from app import express_decisions, incremental_pipeline
        return [db.execute(select(table).order_by(*table.primary_key.columns)).all() for table in (
            main.MultipartCheckpointPart.__table__, main.WaveCreationConfiguration.__table__,
            express_priority.policies, express_decisions.history, incremental_pipeline.batch_runs,
            incremental_pipeline.run_owners, incremental_pipeline.items)]

    for stage, expected in [('stop', ([1,2,3,4], 1, 0)), ('rollback', ([], 0, 0)),
                            ('pressure', ([], 0, 0)),
                            ('resume', ([5], 0, 1)), ('idle', ([], 0, 0))]:
        for rate in ([900]*4 if stage == 'resume' else [10] if stage == 'pressure' else [900]):
            # PG capture triggers use clock_timestamp(). Keep the synthetic
            # clock within the 15s lag guard even on a fast test host.
            now += timedelta(seconds=1)
            db.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=rate, active_workers=2))
            db.commit()
            settle(db.bind, max_turns=200)
        with db.bind.connect() as connection:
            point = rm.read_snapshot(connection, restore_slack.SCOPE, 0)['payload']
            assert point['pending_restore_bytes'] == 10**12
            assert point['reason'] == ('AT_RISK' if stage == 'pressure' else 'OBSERVED'), (stage, point)
            assert point['healthy_samples'] == (0 if stage == 'pressure' else 2)
        receiver, sender = ctx.Pipe(duplex=False)
        child = ctx.Process(target=_turn, args=(schema, stage, entry['LastModified'], now, sender))
        child.start()
        sender.close()
        child.join(55)
        assert child.exitcode == 0
        result = receiver.recv()
        receiver.close()
        child.close()
        db.expire_all()
        item = db.scalars(select(main.TransferQueueItem)).one()
        obj = db.get(main.ObjectRecord, item.object_id)
        assert result == expected, (stage, item.state, item.decision_reason,
            list(db.execute(select(main.Task.state, main.Task.error))))
        assert not item.lease_token and not db.scalar(select(main.RestoreAttempt.id))
        parts = set(db.scalars(select(main.MultipartCheckpointPart.part_number)))
        if stage == 'stop':
            before_rollback = preserved_state()
        if stage == 'rollback':
            assert preserved_state() == before_rollback
        if stage in ('stop', 'rollback', 'pressure'):
            assert item.state == 'MULTIPART_RESUME' and obj.transfer_progress_bytes == 16
            assert parts == {1,2,3,4} and obj.multipart_upload_id == 'restart'
        else:
            assert item.state == 'TRANSFERRED' and obj.delivery_integrity_status == 'OCI_ACCEPTED'
            assert not parts
