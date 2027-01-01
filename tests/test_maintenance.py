from datetime import datetime, timedelta, timezone
import os
from pathlib import Path

import pytest
from sqlalchemy import BigInteger, create_engine, insert, select, text, update
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.exc import NoResultFound
from types import SimpleNamespace

os.environ.setdefault("DATABASE_URL", "sqlite+pysqlite:///:memory:")
_password = Path("/tmp/raijin-maintenance-test-password")
_password.write_text("maintenance-test-only", encoding="utf-8")
os.environ.setdefault("POSTGRES_PASSWORD_FILE", str(_password))

from app import maintenance as m
from app.main import Base, DiscoveryJob, RuntimeSettings, Source, Task, TaskState, Wave


@compiles(BigInteger, "sqlite")
def _sqlite_big_integer(_type, _compiler, **_kwargs):
    return "INTEGER"


@pytest.fixture
def database(tmp_path):
    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'maintenance.db'}")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        session.add(RuntimeSettings(id=1, continuous_transfer_drain_requested=True))
        session.commit()
    yield engine
    engine.dispose()


def acknowledge_workers(engine):
    for component in m.COMPONENTS:
        assert m.admit(engine, component, worker=True) is None


def test_manual_checklist_distinguishes_worker_and_global_blockers(database):
    for _ in range(21):
        m.admit(database, "HTTP POST /api/waves")
    token = m.admit(database, "raiju", worker=True)
    m.enter(database, actor="admin", reason="manual")
    assert m.admit(database, "raikou-shin", worker=True) is None
    with database.begin() as conn:
        conn.execute(update(m.participants).where(m.participants.c.component == "raikou-shin")
                     .values(generation=0))
    snapshot = m.status(database, inspect_work=False)
    rows = {item["component"]: item["state"] for item in snapshot["checkpoints"]}
    assert tuple(rows) == m.COMPONENTS
    assert rows["raiju"] == "WORKING"
    assert rows["raikou-shin"] == "WAITING"
    assert rows["raikou-sei"] == "UNKNOWN"
    acknowledge_workers(database)
    assert m.status(database)["checkpoints"][4]["state"] == "WORKING"
    m.finish(database, token, "raiju", worker=True)
    snapshot = m.status(database)
    assert all(item["state"] == "HELD" for item in snapshot["checkpoints"])
    assert snapshot["blockers"] and not snapshot["quiescent"]
    with database.begin() as conn:
        conn.execute(update(m.participants).where(m.participants.c.component == "raiju")
                     .values(protocol=0))
    assert m.status(database)["checkpoints"][4]["state"] == "UNKNOWN"


def test_pending_poll_and_external_restore_do_not_block_safe_update(database):
    tomorrow = datetime.now(timezone.utc) + timedelta(hours=12)
    with sessionmaker(bind=database)() as session:
        source = Source(name="static", s3_bucket="bucket", aws_region="us-east-1", destination_bucket="dest")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="wave-64", status="RESTORING", batch_job_id="accepted-job",
                    restore_tier="BULK", restore_days=4, max_bytes=1024)
        session.add(wave); session.flush()
        session.add(Task(wave_id=wave.id, kind="POLL_RESTORE", state=TaskState.READY,
                         available_at=tomorrow, worker_id="historical-owner"))
        session.commit()
    entered = m.enter(database, actor="admin", reason="update", revision="a" * 40)
    assert not m.status(database)["quiescent"]
    acknowledge_workers(database)
    snapshot = m.status(database)
    assert snapshot["quiescent"]
    assert snapshot["state"] == "QUIESCENT"
    assert snapshot["categories"]["pending_tasks"]["items"][0]["kind"] == "POLL_RESTORE"
    m.mark(database, "UPDATING", execution_id=entered["execution_id"])
    with pytest.raises(m.MaintenanceActive):
        m.resume(database, execution_id=entered["execution_id"])
    m.mark(database, "PAUSED_AFTER_UPDATE", execution_id=entered["execution_id"])
    m.resume(database, execution_id=entered["execution_id"])
    with sessionmaker(bind=database)() as session:
        assert session.get(RuntimeSettings, 1).continuous_transfer_drain_requested
        task = session.scalar(select(Task))
        assert task.state == TaskState.READY
        assert task.available_at.replace(tzinfo=timezone.utc) == tomorrow
        assert session.scalar(select(Wave)).batch_job_id == "accepted-job"


def test_barrier_blocks_admission_and_requires_old_operation_acknowledgement(database):
    token = m.admit(database, "HTTP POST /api/sources")
    entered = m.enter(database, actor="admin", reason="update", revision="a"*40)
    acknowledge_workers(database)
    assert m.admit(database, "HTTP POST /api/waves") is None
    assert not m.status(database)["quiescent"]
    m.finish(database, token, "HTTP POST /api/sources")
    assert m.status(database)["quiescent"]
    assert m.enter(database, actor="admin", reason="same", revision="a"*40)["execution_id"] == entered["execution_id"]
    with pytest.raises(m.MaintenanceActive):
        m.enter(database, actor="admin", reason="different target", revision="b" * 40)


def test_worker_checkpoint_acknowledges_only_after_active_operation_finishes(database,monkeypatch):
    monkeypatch.setitem(globals(),'SessionLocal',sessionmaker(bind=database))
    def work(role='raikou-shin'):
        m.enter(database,actor='test',reason='maintenance')
        with sessionmaker(bind=database)() as session:
            assert m.checkpoint_requested(session)
        with database.connect() as connection:
            assert connection.execute(select(m.operations).where(m.operations.c.component==role)).first()
        raise m.WorkerCheckpoint()
    assert m.guarded_worker(work)() is None
    with database.connect() as connection:
        assert connection.execute(select(m.operations).where(m.operations.c.component=='raikou-shin')).first() is None
        participant=connection.execute(select(m.participants).where(m.participants.c.component=='raikou-shin')).mappings().one()
        assert participant['state']=='HELD'


@pytest.mark.parametrize('block', [None, 'active', 'wrong_revision', 'worker', 'operation',
                                    'discovery', 'lease', 'other_kind', 'stale'])
def test_update_reconciles_only_proven_orphan(database, block):
    from app.main import Event, TransferQueueItem, ObjectRecord
    if block == 'operation':
        m.admit(database, 'HTTP POST /test')
    with sessionmaker(bind=database)() as db:
        source = Source(name='source', s3_bucket='bucket', aws_region='us-east-1', destination_bucket='oci')
        wave = Wave(source=source, name='wave', status='TRANSFER_DRAINING',
                    restore_tier='BULK', restore_days=3, max_bytes=1024)
        db.add(wave)
        db.flush()
        db.add(Task(id=14103, wave_id=wave.id, kind='POLL_RESTORE' if block=='other_kind' else 'TRANSFER_CONTINUOUS',
                    state='RUNNING', attempts=3, worker_id='raiju-vm',
                    lease_expires_at=m.now()+timedelta(minutes=10 if block=='active' else -10)))
        if block == 'discovery':
            db.add(DiscoveryJob(source_id=source.id, state='RUNNING'))
        if block == 'lease':
            obj = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key='test',
                               storage_class='STANDARD', size_bytes=1, state='TRANSFERRING')
            db.add(obj)
            db.flush()
            db.add(TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id,
                                     size_bytes=1, state='LEASED'))
        db.commit()
    run = m.enter(database, actor='admin', reason='update', revision='a'*40)
    if block != 'worker':
        acknowledge_workers(database)
    if block == 'stale':
        with database.begin() as conn:
            conn.execute(update(m.participants).values(last_seen_at=m.now()-timedelta(minutes=5)))
    assert not m.status(database)['quiescent']
    args = database, run['execution_id'], ('b' if block=='wrong_revision' else 'a')*40
    assert m.reconcile_update_transfers(*args) == int(block is None)
    assert m.reconcile_update_transfers(*args) == 0
    assert m.status(database)['quiescent'] == (block is None)
    with sessionmaker(bind=database)() as db:
        task = db.get(Task, 14103)
        assert task.attempts == 3 and task.state == ('RUNNING' if block else 'READY')
        assert len(list(db.scalars(select(Event).where(Event.kind=='TASK_RECOVERED')))) == int(not block)


def test_acknowledgement_does_not_expire_a_crashed_operation(database):
    token = m.admit(database, "raikou-sei", worker=True)
    m.enter(database, actor="admin", reason="update")
    acknowledge_workers(database)
    with database.begin() as connection:
        connection.execute(update(m.operations).where(m.operations.c.id == token).values(started_at=datetime(2020, 1, 1, tzinfo=timezone.utc)))
    assert not m.status(database)["quiescent"]


def test_running_discovery_is_not_hidden_behind_pending_jobs(database):
    with sessionmaker(bind=database)() as session:
        source = Source(name="discovery", s3_bucket="bucket", aws_region="us-east-1", destination_bucket="dest")
        session.add(source); session.flush()
        for _ in range(25):
            session.add(DiscoveryJob(source_id=source.id, state=TaskState.READY))
        session.add(DiscoveryJob(source_id=source.id, state=TaskState.RUNNING))
        session.commit()
    m.enter(database, actor="admin", reason="update")
    acknowledge_workers(database)
    assert not m.status(database)["quiescent"]
    assert "Discovery ainda em execução" in m.status(database)["blockers"]


def test_old_protocol_and_missing_worker_fail_closed(database):
    m.enter(database, actor="admin", reason="update")
    acknowledge_workers(database)
    with database.begin() as connection:
        connection.execute(update(m.participants).where(m.participants.c.component == "raikou-ko").values(protocol=0))
    assert not m.status(database)["quiescent"]


@pytest.mark.parametrize("path,method,expected", [
    ("/api/sources", "POST", True), ("/api/tasks/4/recover", "POST", True),
    ("/api/sources/1/inventory.csv", "GET", True), ("/api/settings", "GET", False),
    ("/api/admin/maintenance/resume", "POST", False), ("/api/auth/logout", "POST", False),
    ("/api/admin/updates/apply", "POST", False), ("/api/maintenance", "GET", False),
    ("/api/admin/updates/cancel", "POST", False),
    ("/api/tasks/407/succeed", "POST", False), ("/api/tasks/407/fail", "POST", False),
    ("/api/tasks/407/heartbeat", "POST", False), ("/api/tasks/claim", "POST", True),
    ("/api/readiness", "GET", False),
    ("/api/readiness/validate", "POST", True),
    ("/api/oci/iam-preflight", "GET", False),
    ("/api/oci/iam-preflight/validate", "POST", True),
])
def test_route_admission_policy(path, method, expected):
    assert m.request_requires_admission(path, method) == expected


def test_resume_idempotent_and_rejects_stale_execution(database):
    first = m.enter(database, actor="admin", reason="manual")
    acknowledge_workers(database)
    m.resume(database, execution_id=first["execution_id"])
    assert not m.resume(database, execution_id=first["execution_id"])["active"]
    second = m.enter(database, actor="admin", reason="manual again")
    acknowledge_workers(database)
    with pytest.raises(m.MaintenanceActive):
        m.resume(database, execution_id=first["execution_id"])
    assert m.status(database)["execution_id"] == second["execution_id"]


def test_manual_maintenance_can_bind_one_explicit_update_target(database):
    entry = m.enter(database, actor="admin", reason="manual window")
    bound = m.enter(database, actor="admin", reason="approved update", revision="a"*40)
    assert bound["execution_id"] == entry["execution_id"] and bound["target_revision"] == "a"*40
    with pytest.raises(m.MaintenanceActive):
        m.enter(database, actor="admin", reason="different update", revision="b"*40)


def test_missing_singleton_after_a_run_is_not_recreated_as_normal(database):
    m.enter(database, actor="admin", reason="hold")
    with database.begin() as connection:
        connection.execute(m.control.delete())
    with pytest.raises(NoResultFound):
        m.admit(database, "must-stay-blocked")
    with pytest.raises(m.MaintenanceActive):
        m.is_active(database)


@pytest.mark.parametrize("previous_drain", [True, False])
def test_manual_release_preserves_current_policy_not_just_old_snapshot(database, previous_drain):
    with database.begin() as connection:
        connection.execute(text("UPDATE runtime_settings SET continuous_transfer_drain_requested=:drain"), {"drain": previous_drain})
    entry = m.enter(database, actor="admin", reason="policy preservation")
    acknowledge_workers(database)
    # A separately authorized host policy change is not overwritten on resume.
    with database.begin() as connection:
        connection.execute(text("UPDATE runtime_settings SET deep_audit_queue_paused=true"))
    m.resume(database, execution_id=entry["execution_id"])
    with sessionmaker(bind=database)() as session:
        policy = session.get(RuntimeSettings, 1)
        assert policy.continuous_transfer_drain_requested == previous_drain
        assert policy.deep_audit_queue_paused


def test_discovery_hold_rolls_back_uncommitted_page_and_preserves_checkpoint(database):
    from app.real_worker import DiscoveryMaintenancePause, ensure_discovery_job_active
    with sessionmaker(bind=database, expire_on_commit=False)() as session:
        source = Source(name="checkpoint", s3_bucket="bucket", aws_region="us-east-1", destination_bucket="dest",
                        status="DISCOVERING", discovery_started_at=datetime.now(timezone.utc),
                        discovery_continuation_token="committed-page-10", discovery_pages_completed=10)
        session.add(source); session.flush()
        job = DiscoveryJob(source_id=source.id, state=TaskState.RUNNING, attempts=1,
                           checkpoint_pages_completed=10, checkpoint_objects_observed=10000)
        session.add(job); session.commit()
        m.enter(database, actor="admin", reason="discovery pause")
        source.discovery_continuation_token = "uncommitted-page-11"
        job.checkpoint_pages_completed = 11
        with pytest.raises(DiscoveryMaintenancePause):
            ensure_discovery_job_active(session, job)
        session.refresh(source); session.refresh(job)
        assert source.discovery_continuation_token == "committed-page-10"
        assert source.discovery_pages_completed == job.checkpoint_pages_completed == 10
        assert job.checkpoint_objects_observed == 10000
        assert job.state == TaskState.READY and job.worker_id is None and job.attempts == 0
        assert source.status == "DISCOVERY_QUEUED"


@pytest.mark.parametrize("multipart", [False, True])
def test_transfer_hold_preserves_delivery_checkpoint_without_marking_failure(multipart):
    from app.real_worker import release_transfer_at_checkpoint
    item = SimpleNamespace(state="LEASED", lease_token="token", lease_owner="raiju", lease_expires_at=datetime.now(timezone.utc),
                           retry_at=None, attempts=2, priority_details_json='{"last_transfer_error":{"message":"older error"}}')
    obj = SimpleNamespace(state="TRANSFERRING", multipart_upload_id="existing-oci-upload" if multipart else None,
                          multipart_parts_json='{"1":{"etag":"accepted-part"}}', transfer_progress_bytes=64000)
    release_transfer_at_checkpoint(item, obj)
    assert item.state == ("MULTIPART_RESUME" if multipart else "READY")
    assert item.lease_token is item.lease_owner is item.lease_expires_at is None
    assert item.attempts == 1 and obj.state == "RESTORED"
    assert obj.multipart_parts_json == '{"1":{"etag":"accepted-part"}}'
    assert obj.transfer_progress_bytes == 64000
    from app.transfer_retry_report import details_dict
    details = details_dict(item.priority_details_json)
    assert details['last_transfer_error']['message'] == 'older error'
    assert details.get('resume_reason') == ('COOPERATIVE_CHECKPOINT' if multipart else None)


def test_worker_boundary_waits_for_lease_heartbeat_to_stop(monkeypatch):
    from app import real_worker as worker
    calls=[]
    class Thread:
        def __init__(self, **kwargs):
            pass
        def start(self):
            calls.append("started")
        def join(self, *args, **kwargs):
            assert not args and not kwargs, "A join timeout must not falsely acknowledge idle"
            calls.append("joined")
    monkeypatch.setattr(worker.threading,"Thread",Thread)
    with worker.task_lease_heartbeat(1,60):
        calls.append("work")
    assert calls == ["started","work","joined"]
