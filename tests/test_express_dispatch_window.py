from concurrent.futures import Future
from datetime import timedelta
from types import SimpleNamespace

import pytest
from sqlalchemy import inspect, select, update
from sqlalchemy.orm import sessionmaker

from app import express_admission, express_priority as priority, express_window_reservation as windows
from app import main, maintenance, real_worker as worker
from test_express_priority import prepare, snapshot
from test_restored_transfer_priority import queued, session


@pytest.fixture
def dispatch(session, monkeypatch):
    source, wave, obj, item, run, config = prepare(session, 'p0-dispatch')
    priority.freeze(session, wave, run, config, source)
    obj.etag = 'source'
    obj.size_bytes = item.size_bytes = 20 * 1024**2
    item.state = 'READY'
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state='RUNNING')
    session.add_all([task, main.RuntimeLaneControlState(id=1, approved_workers=4, effective_worker_cap=4)])
    settings = main.runtime_settings(session)
    session.commit()
    windows.metadata.create_all(session.bind)
    sessions = sessionmaker(bind=session.bind)
    monkeypatch.setattr(worker, 'SessionLocal', sessions)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(priority, 'PILOT_ENABLED', True)
    point = snapshot(main.utcnow())
    monkeypatch.setattr(priority, 'published', lambda *_, **__: point)
    monkeypatch.setattr(express_admission, 'awaiting_capture', lambda *_: False)
    assert worker.claim_continuous_transfer_batch(session, source, settings, task, max_items=1) == [item]
    session.commit()
    gate = worker.express_dispatch_options(session, item, source)['express_window']
    session.rollback()
    return sessions, source, item, gate, point


@pytest.mark.parametrize('change, reason', [
    ('scope', 'SCOPE_CHANGED'), ('revision', 'SCOPE_CHANGED'), ('lease', 'LEASE_LOST'), ('maintenance', 'MAINTENANCE_ACTIVE'),
    ('pressure', 'RESTORE_RISK'), ('stale', 'UNKNOWN_VERSION'),
])
def test_each_dispatch_window_revalidates_after_a_durable_batch(dispatch, monkeypatch, change, reason):
    sessions, source, item, gate, point = dispatch
    gate.check_unresolved()
    with gate.admit((1024**2,)):
        with sessions() as db:
            assert db.scalar(select(windows.reservation.c.item_id)) == item.id
    with sessions.begin() as db:
        assert db.scalar(select(windows.reservation.c.id)) is None
        if change == 'scope':
            db.get(main.Source, source.id).destination_bucket = 'changed'
        if change == 'revision':
            db.get(main.ObjectRecord, item.object_id).etag = 'replacement'
        if change == 'lease':
            db.get(main.TransferQueueItem, item.id).lease_token = 'replaced'
    if change == 'maintenance':
        maintenance.enter(sessions.kw['bind'], actor='fixture', reason='test pause')
    if change == 'pressure':
        monkeypatch.setattr(priority, 'risk_pending', lambda *_: True)
    if change == 'stale':
        point['payload']['valid_until'] = point['computed_at'] - timedelta(seconds=1)
    with pytest.raises(windows.WindowUnavailable, match=reason):
        with gate.admit(()):
            pytest.fail('commit started after a veto')
    with sessions() as db:
        assert db.scalar(select(windows.reservation.c.id)) is None


def test_uncertain_dispatch_blocks_only_express_and_cannot_regrant(dispatch):
    sessions, source, item, gate, _ = dispatch
    with pytest.raises(TimeoutError):
        with gate.admit((1024**2,)):
            raise TimeoutError('outcome unknown')
    with sessions() as db:
        _, _, _, normal = queued(db, 'normal')
        assert worker.express_dispatch_options(db, normal, db.get(main.Source, normal.source_id)) == {}
        assert db.scalar(select(windows.reservation.c.item_id)) == item.id
        parked = db.get(main.TransferQueueItem, item.id)
        parked.state, parked.lease_token = 'MULTIPART_RESUME', None
        db.flush()
        assert priority.candidate(db, {source.id}, main.utcnow(), claim=True) is None
        db.commit()
    with pytest.raises(windows.WindowUnavailable, match='WINDOW_ALREADY_RESERVED'):
        gate.check_unresolved()


@pytest.mark.parametrize('ambiguous', [False, True])
def test_dispatcher_passes_committed_p0_lease_to_the_executor(dispatch, monkeypatch, ambiguous):
    sessions, _, item, _, _ = dispatch
    submitted = []

    class Executor:
        def __init__(self, **_):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def submit(self, fn, *args, **kwargs):
            future = Future()
            try:
                future.set_result(fn(*args, **kwargs))
            except Exception as error:
                future.set_exception(error)
            return future

    def transfer(*args, express_window):
        assert args[4] == item.object_id
        with sessions() as db:
            current = db.get(main.TransferQueueItem, item.id)
            assert current.state == 'LEASED' and current.lease_token == express_window.lease_token
        express_window.check_unresolved()
        submitted.append(express_window.item_id)
        if ambiguous:
            with sessions.begin() as db:
                obj = db.get(main.ObjectRecord, item.object_id)
                obj.multipart_upload_id = 'held-upload'
                obj.multipart_upload_marker = 'c' * 32
                db.add(main.MultipartCheckpointPart(object_id=obj.id, part_number=1,
                    size_bytes=obj.size_bytes, etag='part', checksum_sha256='A' * 43 + '='))
            with express_window.admit(()):
                with sessions() as db:
                    express_window.prepare_commit(db, obj=db.get(main.ObjectRecord, item.object_id),
                        endpoint='https://oci.test', namespace='ns', bucket=args[3],
                        key='approved/file', checksum='B' * 43 + '=')
                raise TimeoutError('commit outcome unknown')
        monkeypatch.setattr(priority, 'PILOT_ENABLED', False)
        raise worker.ExpressMultipartWindowClosed('RESTORE_RISK')

    allocation = dict(target=1, effective_worker_cap=1, observed_lane_mbps=0, observed_per_raiju_mbps=0,
                      host_capacity_factor=1, host_capacity_reason='test', marginal_gain_mbps=0, reason='test')
    monkeypatch.setattr(worker, 'ThreadPoolExecutor', Executor)
    monkeypatch.setattr(worker, 'transfer_object', transfer)
    monkeypatch.setattr(worker, 'aws_clients', lambda *_: (None, None, None))
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', lambda: None)
    monkeypatch.setattr(worker, 'resolve_object_storage_namespace', lambda *_: ('test', None))
    monkeypatch.setattr(worker, '_continuous_raiju_worker_count', lambda *_, **__: dict(allocation))
    monkeypatch.setattr(worker, '_continuous_aggregate_rate_sample', lambda *_, **__: (0, False))
    monkeypatch.setattr(worker, '_continuous_operational_ceiling_mbps', lambda *_, **__: (100, 0))
    monkeypatch.setattr(worker, '_raiju_host_capacity', lambda *_: SimpleNamespace(effective_cap=1, factor=1, reason='test'))
    monkeypatch.setattr(worker.LaneConcurrencyController, 'desired_workers', lambda *_, **__: (1, None))

    with sessions() as db:
        task = db.scalar(select(main.Task).where(main.Task.wave_id == item.wave_id))
        task.worker_id = worker.WORKER_ID
        task.lease_expires_at = main.utcnow() + timedelta(minutes=5)
        current = db.get(main.TransferQueueItem, item.id)
        current.state, current.lease_token, current.lease_owner, current.lease_expires_at = 'READY', None, None, None
        current.attempts = 0
        db.get(main.ObjectRecord, item.object_id).state = 'RESTORED'
        settings = db.get(main.RuntimeSettings, 1)
        db.commit()
        worker.transfer_continuous(db, task, settings)
        db.refresh(current)
        assert current.state == ('MULTIPART_RESUME' if ambiguous else 'READY')
        assert current.attempts == 0 and current.lease_token is None
        held = db.scalar(select(windows.reservation.c.item_id))
        assert held == (item.id if ambiguous else None)
    assert submitted == [item.id]
    if not ambiguous:
        return

    from app import express_decisions

    def retained(db):
        obj = main.ObjectRecord.__table__.c
        queue = main.TransferQueueItem.__table__.c
        return (
            db.execute(select(windows.reservation)).all(),
            db.execute(select(windows.commit_intent)).all(),
            db.execute(select(main.MultipartCheckpointPart.__table__).where(
                main.MultipartCheckpointPart.object_id == item.object_id)).all(),
            db.execute(select(obj.multipart_upload_id, obj.multipart_upload_marker,
                obj.delivery_integrity_status).where(obj.id == item.object_id)).one(),
            db.execute(select(queue.state, queue.attempts, queue.lease_token).where(queue.id == item.id)).one(),
            db.execute(select(priority.policies).where(priority.policies.c.wave_id == item.wave_id)).one(),
            db.execute(select(express_decisions.history).where(express_decisions.history.c.wave_id == item.wave_id)
                .order_by(express_decisions.history.c.id)).all(),
        )

    with sessions() as db:
        _, normal_wave, normal_obj, normal_item = queued(db, 'ordinary-after-express-rollback')
        discovery = main.DiscoveryJob(source_id=item.source_id, mode='INCREMENTAL_PREFIX', state='READY',
            checkpoint_pages_completed=2, checkpoint_objects_observed=5)
        db.add_all([discovery, main.Task(wave_id=normal_wave.id, kind='TRANSFER_CONTINUOUS', state='READY')])
        db.commit()
        discovery_id, normal_wave_id, normal_obj_id, normal_item_id = (
            discovery.id, normal_wave.id, normal_obj.id, normal_item.id)
        before = retained(db)
        assert all(before)

    engine = sessions.kw['bind']
    target = 'a' * 40
    run = maintenance.enter(engine, actor='test', reason='Controlled Express reversal', revision=target)
    for component in maintenance.COMPONENTS:
        assert maintenance.admit(engine, component, worker=True) is None
    assert maintenance.status(engine, inspect_work=False)['state'] == 'QUIESCENT'
    with sessions() as db:
        assert worker.claim_task(db, 300, frozenset({'TRANSFER_CONTINUOUS'})) is None
        assert worker.claim_discovery_job(db, 300) is None

    # Simulate installing a P0-disabled artifact, not a production updater run.
    tables = inspect(engine).get_table_names()
    maintenance.mark(engine, 'UPDATING', execution_id=run['execution_id'])
    monkeypatch.setattr(priority, 'PILOT_ENABLED', False)
    with engine.begin() as conn:
        conn.execute(update(maintenance.participants).values(revision=target))
    maintenance.mark(engine, 'PAUSED_AFTER_UPDATE', execution_id=run['execution_id'],
        update_result=dict(maintenance_id=run['execution_id'], state='SUCCEEDED', current_revision=target))
    with sessions() as db:
        assert retained(db) == before
        assert inspect(engine).get_table_names() == tables
    assert not maintenance.resume(engine, execution_id=run['execution_id'])['active']

    ordinary_submitted = []
    with sessions() as db:
        def ordinary_transfer(*args, **kwargs):
            assert not kwargs and args[4] == normal_obj_id
            obj = db.get(main.ObjectRecord, normal_obj_id)
            obj.state, obj.transferred_at = 'TRANSFERRED', main.utcnow()
            ordinary_submitted.append(obj.id)

        monkeypatch.setattr(worker, 'transfer_object', ordinary_transfer)
        assert worker.claim_discovery_job(db, 300) is None
        ordinary_task = worker.claim_task(db, 300, frozenset({'TRANSFER_CONTINUOUS'}))
        assert ordinary_task.wave_id == normal_wave_id
        worker.transfer_continuous(db, ordinary_task, db.get(main.RuntimeSettings, 1))
        assert db.get(main.TransferQueueItem, normal_item_id).state == 'TRANSFERRED'
        assert retained(db) == before
        saved_job = db.get(main.DiscoveryJob, discovery_id)
        assert (saved_job.state, saved_job.checkpoint_pages_completed, saved_job.checkpoint_objects_observed) == ('READY', 2, 5)
        assert db.scalar(select(main.RestoreAttempt.id)) is None
    assert ordinary_submitted == [normal_obj_id]
