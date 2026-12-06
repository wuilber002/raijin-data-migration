"""Real reservations and Root child turns; no HTTP or physical-GC claim."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
import json
import os
import time
from types import SimpleNamespace
from uuid import uuid4
from sqlalchemy.exc import OperationalError

import pytest
from sqlalchemy import event, select, text, update

from app import (console_export_jobs as jobs, console_export_inputs as inputs,
    console_export_resources as resources, console_export_runtime as runtime,
    console_export_store as files, console_read_models as rm, maintenance)
from app import console_export_report_integrity as native_integrity,console_export_report_snapshot as native_inputs
from test_console_export_native_source_report import native, pricing_postgres, fixture, AT, KEY, KEY_GENERATION, legacy_csv


@pytest.fixture
def worker(native, monkeypatch):
    resources.metadata.create_all(native.engine)
    config = runtime.Config(native.store, KEY, KEY_GENERATION)
    policy = resources.Policy(global_jobs=4, owner_jobs=2, global_output_bytes=16*1024**2,
        owner_output_bytes=8*1024**2, global_input_bytes=128*1024**2, owner_input_bytes=64*1024**2,
        min_free_bytes=1, retry_seconds=1)
    with native.engine.begin() as connection:
        resources.configure(connection, tenant='installation', binding=config.binding, enabled=True, policy=policy)
    monkeypatch.setattr(runtime, 'configured', lambda: config)
    native.config, native.policy = config, policy
    return native


def requested(worker, **values):
    arguments = dict(binding=worker.config.binding, owner=7, kind='source-report', scope=11,
        request_key=uuid4().hex, byte_limit=2*1024**2, input_limit=16*1024**2, retention_seconds=3600)
    arguments.update(values)
    with worker.engine.begin() as connection:
        return resources.request(connection, **arguments)


def tick(worker, *, limit=200, twice=False, rollback=False):
    with rm.projection_transaction(worker.engine) as connection:
        assert rm._lock(connection)
        deadline = time.monotonic()+2
        connection.info['console_projection_budget'] = (connection.get_transaction(), deadline)
        current = rm.state(connection)
        value = runtime.guarded_advance(connection, current, jobs.now(), limit, deadline=deadline)
        assert 0 <= value <= limit
        if twice:
            assert runtime.guarded_advance(connection, current, jobs.now(), limit, deadline=deadline) == 0
        if rollback:
            raise RuntimeError('explicit unit rollback')
        return value


def job(worker, identity):
    with worker.engine.connect() as connection:
        return jobs.get(connection, identity, tenant='installation', owner=7)


def finished(worker, identity, *, limit=200):
    for _ in range(500):
        value = job(worker, identity)
        if value['state'] not in jobs.ACTIVE:
            assert value['state'] == 'READY', value['error_code']
            return value
        assert tick(worker, limit=limit, twice=True)
    pytest.fail('Root export did not converge')


def test_request_idempotency_reserves_once_without_files_or_inventory_or_aggregates(worker, monkeypatch):
    key = uuid4().hex
    def forbidden(*_a, **_k):
        pytest.fail('Admission touched filesystem')
    for method in ('initialize', 'create_job', 'available_bytes', 'write_part'):
        monkeypatch.setattr(files.Store, method, forbidden)
    statements = []
    def record(_c, _cur, statement, *_args):
        statements.append(' '.join(statement.lower().split()))
    event.listen(worker.engine, 'before_cursor_execute', record)
    try:
        first = requested(worker, request_key=key)
        assert requested(worker, request_key=key) == first
        with pytest.raises(jobs.Unavailable, match='REQUEST_CONFLICT'):
            requested(worker, request_key=key, input_limit=1024)
    finally:
        event.remove(worker.engine, 'before_cursor_execute', record)
    with worker.engine.connect() as connection:
        state = resources.state(connection)
        assert state['reserved_jobs'] == 1 and state['output_bytes'] == 2*1024**2 and state['input_bytes'] == 16*1024**2
    assert not any(marker in sql for sql in statements for marker in ('count(', 'sum(', 'from objects', 'from sources', 'from waves', 'from transfer_queue_items'))


def test_owner_and_global_quotas_and_disabled_admission_do_not_partially_reserve(worker):
    first = requested(worker)
    requested(worker)
    with pytest.raises(jobs.Unavailable, match='AGGREGATE_QUOTA'):
        requested(worker)
    requested(worker, owner=8); requested(worker, owner=8)
    with pytest.raises(jobs.Unavailable, match='AGGREGATE_QUOTA'):
        requested(worker, owner=9)
    with worker.engine.begin() as connection:
        resources.configure(connection, tenant='installation', binding=worker.config.binding, enabled=False, policy=worker.policy)
        before = resources.state(connection)
    with pytest.raises(jobs.Unavailable, match='DISABLED'):
        requested(worker, owner=10)
    with worker.engine.connect() as connection:
        assert resources.state(connection) == before
        assert resources.reservation(connection, first['job_id']) is not None


def test_input_and_output_and_retention_limits_are_independent(worker):
    for kwargs in (dict(byte_limit=9*1024**2), dict(input_limit=65*1024**2), dict(retention_seconds=8*86400)):
        with pytest.raises(jobs.Unavailable, match='ADMISSION_EXCEEDED|QUOTA_EXCEEDED'):
            requested(worker, **kwargs)
    with worker.engine.connect() as connection:
        assert resources.state(connection)['reserved_jobs'] == 0


def test_binding_cannot_move_while_storage_is_reserved_and_unmanaged_jobs_are_not_adopted(worker):
    with pytest.raises(jobs.Unavailable, match='REQUEST_CONFLICT'):
        requested(worker, request_key=worker.job['request_key'], byte_limit=worker.job['byte_limit'])
    requested(worker)
    with worker.engine.begin() as connection:
        with pytest.raises(jobs.Unavailable, match='BINDING_IN_USE'):
            resources.configure(connection, tenant='installation', binding='f'*64, enabled=True, policy=worker.policy)
        assert resources.state(connection)['binding'] == worker.config.binding


def test_worker_native_job_finishes_using_separate_committed_phases(worker):
    created = requested(worker)
    ready = finished(worker, created['job_id'])
    output = b''.join(jobs.output(worker.engine, worker.store, ready, signing_key=KEY, signing_generation=KEY_GENERATION))
    assert output == legacy_csv(worker.payload)
    with worker.engine.connect() as connection:
        allocation = resources.reservation(connection, created['job_id'])
        assert allocation['state'] == 'LIVE' and jobs._time(allocation['next_at']) == jobs._time(ready['expires_at'])
        assert resources.state(connection)['reserved_jobs'] == 1  # READY still occupies physical quota.


def test_one_entity_child_units_converge_and_cannot_run_twice_in_one_root_transaction(worker):
    created = requested(worker)
    ready = finished(worker, created['job_id'], limit=1)
    assert ready['next_part'] > 1


def test_round_robin_is_fair_even_with_a_frozen_clock(worker):
    identities = [requested(worker)['job_id'], requested(worker)['job_id']]
    assert tick(worker)
    assert tick(worker)
    with worker.engine.connect() as connection:
        assert all(inputs._frame(connection, identity) is not None for identity in identities)


def test_cancel_and_expire_fence_execution_but_never_free_uncollected_bytes(worker, monkeypatch):
    first = requested(worker)
    second = requested(worker)
    with worker.engine.begin() as connection:
        before = resources.state(connection)
        assert resources.cancel(connection, first['job_id'], owner=7)
        assert not resources.cancel(connection, second['job_id'], owner=99)
    monkeypatch.setattr(jobs, 'now', lambda: AT+timedelta(hours=2))
    tick(worker); tick(worker)
    with worker.engine.connect() as connection:
        after = resources.state(connection)
        for key in ('reserved_jobs', 'output_bytes', 'input_bytes'):
            assert before[key] == after[key]
        for identity in (first['job_id'], second['job_id']):
            assert resources.reservation(connection, identity)['state'] == 'RETIRING'
    assert job(worker, second['job_id'])['state'] == 'EXPIRED'


def test_input_budget_failure_rolls_back_the_copy_and_retains_reservation(worker):
    created = requested(worker, input_limit=1)
    assert tick(worker)
    value = job(worker, created['job_id'])
    assert value['state'] == 'FAILED' and value['error_code'] == 'EXPORT_INPUT_RESERVATION_EXCEEDED'
    with worker.engine.connect() as connection:
        assert inputs._frame(connection, created['job_id']) is None
        assert resources.state(connection)['reserved_jobs'] == 1
        assert resources.reservation(connection, created['job_id'])['state'] == 'RETIRING'


def test_low_space_defers_without_claiming_or_copying_and_other_jobs_can_continue(worker, monkeypatch):
    created = requested(worker)
    monkeypatch.setattr(files.Store, 'available_bytes', lambda _s: 0)
    assert tick(worker)
    value = job(worker, created['job_id'])
    assert value['state'] == 'PREPARING' and value['lease_token'] is None
    with worker.engine.connect() as connection:
        assert inputs._frame(connection, created['job_id']) is None
        assert resources.reservation(connection, created['job_id'])['wait_code'] == 'EXPORT_STORAGE_HEADROOM_LOW'
        assert not runtime.work_pending(connection, worker.current, jobs.now())


def test_candidate_generation_does_not_execute_global_export_work(worker):
    from app import console_generation_context as context
    created = requested(worker)
    with context.candidate(), rm.projection_transaction(worker.engine) as connection:
        deadline = time.monotonic()+2
        connection.info['console_projection_budget'] = (connection.get_transaction(), deadline)
        assert not runtime.work_pending(connection, worker.current, jobs.now())
        assert runtime.guarded_advance(connection, worker.current, jobs.now(), 200, deadline=deadline) == 0
    assert job(worker, created['job_id'])['state'] == 'PREPARING'


def test_future_job_and_reservation_protocols_are_not_rewritten_or_failed(worker):
    created = requested(worker)
    with worker.engine.begin() as connection:
        connection.execute(update(jobs.jobs).where(jobs.jobs.c.job_id == created['job_id']).values(protocol=999))
    assert tick(worker)
    with worker.engine.begin() as connection:
        assert connection.scalar(select(jobs.jobs.c.protocol).where(jobs.jobs.c.job_id == created['job_id'])) == 999
        assert connection.scalar(select(jobs.jobs.c.state).where(jobs.jobs.c.job_id == created['job_id'])) == 'PREPARING'
        connection.execute(update(resources.reservations).values(protocol=999))
    assert tick(worker) == 0


def test_transient_database_failure_is_rolled_back_and_saved_without_sql_or_parameters(worker, monkeypatch):
    created = requested(worker)
    tick(worker)  # Native frame already copied.
    def transient(*_a, **_k):
        raise OperationalError('sensitive-sql', {'secret': 'do-not-persist'}, Exception('provider-detail'))
    monkeypatch.setattr(inputs, 'advance', transient)
    assert tick(worker)
    value = job(worker, created['job_id'])
    assert value['state'] == 'PREPARING' and value['lease_token'] is None and value['error_code'] is None
    with worker.engine.connect() as connection:
        allocation = resources.reservation(connection, created['job_id'])
        assert allocation['wait_code'] == 'EXPORT_DATABASE_RETRY'
        assert 'sensitive' not in str(allocation) and 'provider' not in str(allocation)


def test_sql_rollback_after_fsync_is_replayed_from_prior_intent(worker):
    created = requested(worker)
    for _ in range(100):
        with worker.engine.connect() as connection:
            value = job(worker, created['job_id'])
            intent = jobs._intent(connection, created['job_id'], value['next_part'])
        if intent is not None:
            break
        tick(worker)
    assert intent is not None
    with pytest.raises(RuntimeError, match='explicit unit rollback'):
        tick(worker, rollback=True)
    assert job(worker, created['job_id'])['next_part'] == 0
    ready = finished(worker, created['job_id'])
    assert b''.join(jobs.output(worker.engine, worker.store, ready, signing_key=KEY, signing_generation=KEY_GENERATION)) == legacy_csv(worker.payload)


def test_concurrent_admission_cannot_exceed_global_or_owner_quota(worker):
    if worker.backend != 'postgresql':
        pytest.skip('Row locking and unique-key race exercised on PostgreSQL')
    def attempt(_index):
        try:
            return requested(worker)['job_id']
        except jobs.Unavailable as error:
            assert str(error) == 'EXPORT_AGGREGATE_QUOTA_EXCEEDED'
            return None
    with ThreadPoolExecutor(max_workers=6) as pool:
        admitted = [identity for identity in pool.map(attempt, range(6)) if identity is not None]
    assert len(admitted) == 2 and len(set(admitted)) == 2


def test_quota_row_lock_timeout_does_not_abort_other_root_work(worker):
    if worker.backend != 'postgresql':
        pytest.skip('PostgreSQL row-lock timeout; SQLite has no FOR UPDATE')
    created = requested(worker)
    with worker.engine.begin() as blocker:
        resources.state(blocker, locked=True)
        with rm.projection_transaction(worker.engine) as connection:
            assert rm._lock(connection)
            connection.exec_driver_sql("SET LOCAL lock_timeout='30ms'")
            previous = rm.state(connection)['version']
            connection.execute(update(rm.control).where(rm.control.c.id == 1).values(version=previous+1))
            deadline = time.monotonic()+2
            connection.info['console_projection_budget'] = (connection.get_transaction(), deadline)
            current = rm.state(connection)
            assert runtime.guarded_advance(connection, current, jobs.now(), 1, deadline=deadline) == 1
            assert runtime.guarded_advance(connection, current, jobs.now(), 1, deadline=deadline) == 0
            assert connection.scalar(text('SELECT 1')) == 1
    with worker.engine.connect() as connection:
        assert rm.state(connection)['version'] == previous+1
        assert inputs._frame(connection, created['job_id']) is None


def test_configuration_loader_requires_private_key_and_never_initializes_store(tmp_path, monkeypatch):
    monkeypatch.setattr(runtime, '_cache', None)
    monkeypatch.delenv('RAIJIN_CONSOLE_EXPORT_STORE', raising=False)
    monkeypatch.delenv('RAIJIN_CONSOLE_EXPORT_KEY_FILE', raising=False)
    assert runtime.configured() is None
    key = tmp_path/'signing.json'
    key.write_text(json.dumps(dict(protocol=1, generation=KEY_GENERATION, key=KEY)))
    os.chmod(key, 0o600)
    root = tmp_path/'not-created'
    monkeypatch.setenv('RAIJIN_CONSOLE_EXPORT_STORE', str(root))
    monkeypatch.setenv('RAIJIN_CONSOLE_EXPORT_KEY_FILE', str(key))
    loaded = runtime.configured()
    assert loaded.binding == runtime.Config(files.Store(root), KEY, KEY_GENERATION).binding
    assert not root.exists() and KEY not in repr(loaded)
    os.chmod(key, 0o644)
    monkeypatch.setattr(runtime, '_cache', None)
    with pytest.raises(jobs.Unavailable, match='CONFIGURATION_INVALID'):
        runtime.configured()
    assert not root.exists()
    os.chmod(key, 0o600)
    key.write_text('{"protocol":1,"protocol":999,"generation":"'+KEY_GENERATION+'","key":"'+KEY+'"}')
    monkeypatch.setattr(runtime, '_cache', None)
    with pytest.raises(jobs.Unavailable, match='CONFIGURATION_INVALID'):
        runtime.configured()


def test_actual_root_consume_drives_export_and_maintenance_holds_it(fixture, tmp_path, monkeypatch):
    engine, _factory, _project, source = fixture
    store = files.Store(tmp_path/'root-generated'); store.initialize()
    config = runtime.Config(store, KEY, KEY_GENERATION)
    monkeypatch.setattr(runtime, 'configured', lambda: config)
    with engine.begin() as connection:
        # Full current installs have schema99's native input journal. The
        # minimal rm.install fixture alone intentionally models pre99 input
        # tables, while today's source-report panel is a paged publication.
        # Never parse that reference header as the historical JSON payload.
        assert native_integrity.install(connection)
        resources.configure(connection, tenant='installation', binding=config.binding, enabled=True,
            policy=resources.Policy(min_free_bytes=1))
        value = resources.request(connection, binding=config.binding, owner=7, kind='source-report', scope=source,
            request_key=uuid4().hex, byte_limit=2**20, input_limit=16*1024**2, retention_seconds=3600)
    held = maintenance.enter(engine, actor='test', reason='Root export maintenance hold')
    assert rm.consume(engine, batch_size=1)['state'] == 'PAUSED'
    with engine.connect() as connection:
        assert inputs._frame(connection, value['job_id']) is None
        assert native_inputs._frame(connection,value['job_id']) is None
    for component in maintenance.COMPONENTS:
        assert maintenance.admit(engine, component, worker=True) is None
    maintenance.resume(engine, execution_id=held['execution_id'])
    results = []
    for _ in range(200):
        results.append(rm.consume(engine, batch_size=1))
        with engine.connect() as connection:
            current = jobs.get(connection, value['job_id'], tenant='installation', owner=7)
            if current['state'] == 'READY':
                break
            assert current['state'] in jobs.ACTIVE,current['error_code']
    else:
        with engine.connect() as connection:
            allocation=resources.reservation(connection,value['job_id'])
            state=rm.state(connection)
        pytest.fail('Real Root did not finish native CSV: '+str(dict(
            state=current['state'],error=current['error_code'],wait=allocation['wait_code'],
            root_version=state['version'],export_turns=sum(bool(result.get('export_processed')) for result in results))))
    assert all(result['processed']+result['inventory_processed'] <= 1 for result in results)
    assert any(result.get('export_processed') for result in results)
    assert b''.join(jobs.output(engine, store, current, signing_key=KEY, signing_generation=KEY_GENERATION)).startswith(b'source,wave_id,')


def test_one_entity_root_reserves_an_export_turn_under_original_object_traffic(fixture, tmp_path, monkeypatch):
    from app import main
    engine, factory, _project, source = fixture
    store = files.Store(tmp_path/'reserved-turn'); store.initialize()
    config = runtime.Config(store, KEY, KEY_GENERATION)
    monkeypatch.setattr(runtime, 'configured', lambda: config)
    publishes = []
    original = rm._publish_projects
    def observe(*args, **kwargs):
        publishes.append(kwargs.get('force', False))
        return original(*args, **kwargs)
    monkeypatch.setattr(rm, '_publish_projects', observe)
    with engine.begin() as connection:
        current = rm.state(connection)
        # Simulate other private committed Root units before the reserved slot;
        # no applied object revision or publication is fabricated/relabelled.
        version = current['version']+(24-current['version'])%32
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(version=version))
        resources.configure(connection, tenant='installation', binding=config.binding, enabled=True,
            policy=resources.Policy(min_free_bytes=1))
        value = resources.request(connection, binding=config.binding, owner=7, kind='source-report', scope=source,
            request_key=uuid4().hex, byte_limit=2**20, input_limit=16*1024**2, retention_seconds=3600)
    with factory() as session:
        obj = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.source_id == source))
        obj.size_bytes += 1
        session.commit()
    result = rm.consume(engine, batch_size=1)
    assert result['processed'] == 0 and result['export_processed'] == 1 and result['inventory_processed'] == 1
    assert publishes and not any(publishes)
    with engine.connect() as connection:
        assert inputs._frame(connection, value['job_id']) is not None
        assert connection.execute(select(rm.changes.c.entity_id).where(rm.changes.c.entity_type == 'objects').limit(1)).first() is not None
