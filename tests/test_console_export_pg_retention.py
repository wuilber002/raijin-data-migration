"""Native terminal GC: real snapshot/pin/file proofs before shared quota credit."""
from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace

import pytest
from sqlalchemy import BigInteger, DateTime, Integer, String, Text, delete, event, select, text, update

from app import console_export_jobs as jobs, console_export_resources as resources
from app import console_export_pg_retention as retention, console_export_pg_attempts as attempts
from app import console_export_pg_snapshot as snapshots, console_export_pg_point as point
from app import console_export_lifecycle as lifecycle, console_export_store as files
from app import console_export_inputs as inputs
from test_console_export_pg_attempts import service, state, begin, publish, cleanup
from test_console_export_pg_snapshot import database, operations
from test_cost_pricing_reads_postgres import pricing_postgres


def step(service):
    with service.engine.begin() as connection:
        return retention.retire(connection, service.identity, service.config)


def reclaim(service):
    for _ in range(25):
        if step(service):
            return
    pytest.fail('Native terminal retirement did not converge')


def ready(service, *, empty=False, parts=1):
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant):
        for _ in range(0 if empty else parts):
            publish(service, participant, b'complete\n', rows=1)
        with service.engine.begin() as connection:
            participant.finish(connection, rows=0 if empty else parts,
                size_bytes=0 if empty else parts*9, config=service.config)
    return participant


def cancel(service):
    with service.engine.begin() as connection:
        assert resources.cancel(connection, service.identity, owner=7)


def expire(service):
    with service.engine.begin() as connection:
        assert lifecycle.request_retirement(connection, service.config, service.identity, owner=7)


def receipt(service):
    with service.engine.connect() as connection:
        return lifecycle._ticket(connection, service.identity)


def test_unexpired_ready_job_is_untouched_and_not_adopted_by_retention(service):
    ready(service)
    before = state(service)
    with pytest.raises(jobs.Unavailable, match='RETENTION_NOT_DUE'):
        step(service)
    assert state(service) == before and receipt(service) is None
    assert not service.store.job_absent(service.identity, service.config.storage_identity)


@pytest.mark.parametrize('service', sorted(point.KINDS), indirect=True)
def test_all_five_kinds_release_exact_shared_owner_and_global_quota_only_after_proof(service):
    ready(service, parts=2)
    charged = state(service)[2]
    expire(service)
    assert step(service) is False  # Committed intent, no physical deletion.
    assert not service.store.job_absent(service.identity, service.config.storage_identity)
    assert state(service)[2]['reserved_jobs'] == charged['reserved_jobs'] == 1
    assert receipt(service)['stage'] == 'PARTS'
    while receipt(service)['stage'] != 'FINALIZE':
        assert step(service) is False
        assert state(service)[2]['reserved_jobs'] == 1
    assert service.store.job_absent(service.identity, service.config.storage_identity)
    assert state(service)[1]['state'] == 'STOPPED'
    assert step(service) is True
    job, attempt, counters, allocation = state(service)
    assert job['state'] == 'EXPIRED' and attempt['state'] == 'STOPPED'
    assert allocation['state'] == 'RELEASED' and receipt(service)['stage'] == 'DONE'
    assert all(counters[key] == 0 for key in ('reserved_jobs','input_bytes','output_bytes'))
    with service.engine.connect() as connection:
        owner = resources._owner(connection, 'installation', 7)
        assert all(owner[key] == 0 for key in ('reserved_jobs','input_bytes','output_bytes'))
        assert connection.execute(select(jobs.parts).where(jobs.parts.c.job_id == service.identity)).first() is None
    for _ in range(3):
        assert step(service) is True
    assert state(service)[2] == counters  # No duplicate credit or revision write.
    assert operations(service.engine) == []


@pytest.mark.parametrize('phase', ['queued','opening','reading','stopped'])
def test_cancel_at_every_native_phase_can_reclaim_but_never_requeue(service,phase):
    if phase in {'opening','reading','stopped'}:
        participant = begin(service)
        if phase in {'reading','stopped'}:
            with snapshots.Snapshot(service.engine, participant=participant):
                publish(service, participant, b'partial')
    cancel(service)
    if phase == 'stopped':
        cleanup(service)
        assert state(service)[1]['state'] == 'STOPPED'
    reclaim(service)
    job, attempt, counters, allocation = state(service)
    assert job['state'] == 'CANCELLED' and attempt['state'] == 'STOPPED'
    assert counters['reserved_jobs'] == 0 and allocation['state'] == 'RELEASED'
    with service.engine.begin() as connection:
        with pytest.raises(jobs.Unavailable, match='RESERVATION_MISMATCH'):
            attempts.begin(connection, service.identity, service.config)


def test_live_snapshot_blocks_deletion_even_after_cancel_and_lease_timeout(service,monkeypatch):
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant):
        publish(service, participant, b'partial')
        cancel(service)
        assert step(service) is False
        now = jobs.now()
        monkeypatch.setattr(jobs, 'now', lambda: now+timedelta(seconds=65))
        with pytest.raises(snapshots.Unavailable, match='SNAPSHOT_STILL_ACTIVE'):
            step(service)
        assert state(service)[2]['reserved_jobs'] == 1
        assert not service.store.job_absent(service.identity, service.config.storage_identity)
    reclaim(service)
    assert state(service)[2]['reserved_jobs'] == 0


def test_live_download_and_expired_pin_both_hold_quota_and_original_bytes(service,monkeypatch):
    ready(service)
    download = lifecycle.Download(service.engine, service.config, service.identity, 7)
    expire(service)
    assert step(service) is False
    now = jobs.now()
    monkeypatch.setattr(jobs,'now',lambda: now+timedelta(seconds=65))
    with pytest.raises(jobs.Unavailable, match='DOWNLOAD_ACTIVE'):
        step(service)
    with service.engine.begin() as connection:
        # A pin's TTL does NOT prove the admitted reader stopped.
        lifecycle.reap_pin(connection, download.pin_id, service.config, SimpleNamespace(pay=lambda *_:None))
        assert lifecycle._pin(connection, download.pin_id) is not None
    assert b''.join(download.chunks()) == b'complete\n'
    reclaim(service)
    assert state(service)[2]['reserved_jobs'] == 0


def test_os_reader_lock_alone_protects_artifact_without_pin(service):
    ready(service)
    with service.store.reader(service.identity, service.config.storage_identity):
        expire(service)
        assert step(service) is False
        with pytest.raises(jobs.Unavailable, match='DOWNLOAD_ACTIVE'):
            step(service)
        assert state(service)[2]['reserved_jobs'] == 1
    reclaim(service)


@pytest.mark.parametrize('empty',[False,True])
def test_expiry_is_fenced_automatically_and_empty_signed_artifact_also_reclaims(service,monkeypatch,empty):
    ready(service,empty=empty)
    now = jobs.now()
    monkeypatch.setattr(jobs,'now',lambda:now+timedelta(hours=2))
    reclaim(service)
    assert state(service)[0]['state'] == 'EXPIRED' and state(service)[2]['reserved_jobs'] == 0


def test_disabled_admission_does_not_prevent_terminal_cleanup(service):
    begin(service)
    cancel(service)
    with service.engine.begin() as connection:
        connection.execute(update(resources.control).values(enabled=False))
    reclaim(service)
    assert state(service)[2]['enabled'] is False and state(service)[2]['reserved_jobs'] == 0


def test_first_intent_and_final_credit_require_separate_committed_transactions(service):
    ready(service)
    expire(service)
    with service.engine.begin() as connection:
        assert retention.retire(connection, service.identity, service.config) is False
        with pytest.raises(jobs.Unavailable, match='INTENT_NOT_COMMITTED'):
            retention.retire(connection, service.identity, service.config)
    while state(service)[1]['stage'] != 'RESET':
        step(service)
    with service.engine.begin() as connection:
        assert retention.retire(connection, service.identity, service.config) is False
        assert lifecycle._ticket(connection, service.identity)['stage'] == 'FINALIZE'
        with pytest.raises(jobs.Unavailable, match='INTENT_NOT_COMMITTED'):
            retention.retire(connection, service.identity, service.config)
    assert step(service) is True


@pytest.mark.parametrize('phase',['PARTS','DIRECTORY_VALIDATE','DIRECTORY_REMOVE','RESET','FINALIZE'])
def test_rollback_after_every_destructive_phase_is_replayable_without_quota_credit(service,phase):
    ready(service)
    expire(service)
    for _ in range(15):
        attempt = state(service)[1]
        ticket = receipt(service)
        reached = (ticket and ticket['stage'] == phase) if phase == 'FINALIZE' else attempt['stage'] == phase
        if reached:
            break
        step(service)
    else:
        pytest.fail('Did not reach rollback phase')
    with pytest.raises(RuntimeError,match='lost commit'):
        with service.engine.begin() as connection:
            retention.retire(connection, service.identity, service.config)
            raise RuntimeError('lost commit after physical deletion')
    assert state(service)[2]['reserved_jobs'] == 1
    reclaim(service)
    assert state(service)[2]['reserved_jobs'] == 0


def test_unknown_entry_is_never_removed_or_credited(service):
    ready(service)
    foreign = service.store.root/service.identity/'unmanaged.txt'
    foreign.write_bytes(b'not an export part')
    expire(service)
    with pytest.raises(files.Unavailable, match='DIRECTORY_UNRECOGNIZED'):
        reclaim(service)
    assert foreign.read_bytes() == b'not an export part'
    assert state(service)[2]['reserved_jobs'] == 1


@pytest.mark.parametrize('corruption',['missing-journal','future-journal','future-core','wrong-store','wrong-binding'])
def test_missing_future_or_wrongly_bound_state_never_adopts_or_deletes(service,corruption):
    ready(service)
    expire(service)
    config = service.config
    with service.engine.begin() as connection:
        if corruption == 'missing-journal':
            connection.execute(delete(attempts.attempts).where(attempts.attempts.c.job_id == service.identity))
        elif corruption == 'future-journal':
            connection.execute(update(attempts.control).values(protocol=999))
        elif corruption == 'future-core':
            connection.execute(text('ALTER TABLE console_export_retirements ADD COLUMN future integer'))
        elif corruption == 'wrong-store':
            config = replace(config,storage_identity='f'*32)
        else:
            config = replace(config,signing_generation='f'*32)
    with service.engine.begin() as connection:
        with pytest.raises(jobs.Unavailable):
            retention.retire(connection,service.identity,config)
    assert not service.store.job_absent(service.identity,service.config.storage_identity)
    assert state(service)[2]['reserved_jobs'] == 1


def test_root_retirement_remains_forbidden_even_after_native_partial_cleanup(service):
    participant = begin(service)
    with snapshots.Snapshot(service.engine,participant=participant):
        publish(service,participant,b'partial')
    cancel(service)
    cleanup(service)
    with service.engine.begin() as connection:
        resources.served(connection,service.identity,next_at=jobs.now(),retiring=True)
        with pytest.raises(inputs.Deferred,match='NATIVE_RETIREMENT_PENDING'):
            lifecycle._retire(connection,None,service.identity,service.config,SimpleNamespace())
    reclaim(service)


def test_known_empty_root_extensions_are_checked_but_not_used_as_native_inputs(service):
    with service.engine.begin() as connection:
        inputs.install(connection)
        assert inputs.harden_retirement_guard(connection)
        assert retention.report_integrity.install(connection)
        assert retention.objects.install(connection)
        assert retention.inventory_integrity.install(connection)
        assert retention.spool_integrity.install(connection)
    ready(service)
    expire(service)
    reclaim(service)
    assert state(service)[2]['reserved_jobs'] == 0


@pytest.mark.parametrize('family', ['inputs','reports','inventories','objects','spool'])
def test_partial_optional_family_holds_files_and_quota_without_schema_repair(service,family):
    ready(service)
    expire(service)
    metadata = getattr(retention,family).metadata
    metadata.sorted_tables[0].create(service.engine)
    with pytest.raises(jobs.Unavailable,match='EXTENSION_UNAVAILABLE'):
        step(service)
    assert receipt(service) is None and state(service)[2]['reserved_jobs'] == 1
    assert not service.store.job_absent(service.identity,service.config.storage_identity)


def test_foreign_root_input_for_native_job_is_never_adopted_deleted_or_credited(service):
    ready(service)
    expire(service)
    with service.engine.begin() as connection:
        inputs.install(connection)
        assert inputs.harden_retirement_guard(connection)
        # A conflicting old/private input; no full body is needed to refuse
        # adoption. Populate required scalars only in this disposable schema.
        values = {}
        for column in inputs.frames.c:
            if not column.nullable:
                values[column.name] = (jobs.now() if isinstance(column.type,DateTime) else
                    1 if isinstance(column.type,(Integer,BigInteger)) else
                    '{}' if isinstance(column.type,Text) else 'x')
        values.update(input_id=service.identity,raw_body='canonical evidence: do not touch',raw_chars=37,raw_bytes=37)
        connection.execute(inputs.frames.insert().values(**values))
    statements=[]
    def observe(_c,_cur,sql,*_args):
        statements.append(sql.lower())
    event.listen(service.engine,'before_cursor_execute',observe)
    try:
        with pytest.raises(jobs.Unavailable,match='INPUT_FORMAT_CONFLICT'):
            step(service)
    finally:
        event.remove(service.engine,'before_cursor_execute',observe)
    assert not any('raw_body' in sql for sql in statements)
    assert receipt(service) is None and state(service)[2]['reserved_jobs'] == 1
    with service.engine.connect() as connection:
        assert connection.scalar(select(inputs.frames.c.raw_body)) == 'canonical evidence: do not touch'


def test_retention_removes_at_most_one_part_per_committed_call(service):
    ready(service,parts=3)
    expire(service)
    assert step(service) is False
    counts=[]
    for _ in range(3):
        assert step(service) is False
        with service.engine.connect() as connection:
            counts.append(len(list(connection.scalars(select(jobs.parts.c.ordinal)))))
        assert state(service)[2]['reserved_jobs'] == 1
    assert counts == [2,1,0]
    reclaim(service)


def test_failed_native_job_reclaims_without_clearing_error_or_automatic_retry(service):
    participant=begin(service)
    with snapshots.Snapshot(service.engine,participant=participant):
        publish(service,participant,b'partial')
        with service.engine.begin() as connection:
            jobs.fail(connection,participant.lease,'EXPORT_WAVE_NOT_FOUND')
    reclaim(service)
    job,attempt,counters,_allocation=state(service)
    assert job['state']=='FAILED' and job['error_code']=='EXPORT_WAVE_NOT_FOUND'
    assert attempt['state']=='STOPPED' and counters['reserved_jobs']==0


def test_late_owner_accounting_corruption_blocks_credit_after_physical_cleanup(service):
    begin(service)
    cancel(service)
    while not receipt(service) or receipt(service)['stage'] != 'FINALIZE':
        step(service)
    with service.engine.begin() as connection:
        connection.execute(update(resources.owners).values(output_bytes=0))
    with pytest.raises(jobs.Unavailable,match='ACCOUNTING_INCOMPATIBLE'):
        step(service)
    assert service.store.job_absent(service.identity,service.config.storage_identity)
    assert state(service)[2]['reserved_jobs']==1 and receipt(service)['stage']=='FINALIZE'


def test_one_deadline_includes_catalog_reads_and_guard_is_removed_before_rollback(service,monkeypatch):
    begin(service)
    cancel(service)
    clock=[0.0]
    monkeypatch.setattr(retention.time,'monotonic',lambda:clock[0])
    def latency(_c,_cursor,_sql,*_args):clock[0]+=.02
    with service.engine.begin() as connection:
        event.listen(connection,'before_cursor_execute',latency)
        try:
            with pytest.raises(inputs.Deferred,match='BUDGET_EXHAUSTED'):
                retention.retire(connection,service.identity,service.config,budget_seconds=.01)
        finally:event.remove(connection,'before_cursor_execute',latency)
        assert connection.scalar(select(jobs.jobs.c.state).where(jobs.jobs.c.job_id==service.identity))=='CANCELLED'
        assert lifecycle._ticket(connection,service.identity) is None
    reclaim(service)


def test_nested_phase_reuses_one_listener_and_restores_the_outer_deadline(service,monkeypatch):
    clock=[0.0]
    monkeypatch.setattr(retention.time,'monotonic',lambda:clock[0])
    with service.engine.begin() as connection:
        before=list(connection.dispatch.before_cursor_execute)
        with retention._bounded(connection,2):
            listeners=list(connection.dispatch.before_cursor_execute)
            assert len(listeners)==len(before)+1
            with retention._bounded(connection,1):
                assert list(connection.dispatch.before_cursor_execute)==listeners
                clock[0]=.9
                assert connection.scalar(select(1))==1
            clock[0]=1.5
            assert connection.scalar(select(1))==1
        assert list(connection.dispatch.before_cursor_execute)==before
        assert 'console_export_native_phase_deadlines' not in connection.info


def test_nested_longer_budget_cannot_extend_outer_deadline_or_leak_on_error(service,monkeypatch):
    clock=[0.0]
    monkeypatch.setattr(retention.time,'monotonic',lambda:clock[0])
    with service.engine.begin() as connection:
        before=list(connection.dispatch.before_cursor_execute)
        with pytest.raises(inputs.Deferred,match='BUDGET_EXHAUSTED'):
            with retention._bounded(connection,1):
                with retention._bounded(connection,2):
                    clock[0]=1.1
                    connection.scalar(select(1))
        assert list(connection.dispatch.before_cursor_execute)==before
        assert 'console_export_native_phase_deadlines' not in connection.info
        assert connection.scalar(select(1))==1


@pytest.mark.parametrize('seconds',[True,0,-1,11,float('inf'),'1'])
def test_invalid_phase_budget_cannot_mutate_journal_or_quota(service,seconds):
    cancel(service)
    before=state(service)
    with service.engine.begin() as connection:
        with pytest.raises(jobs.Unavailable,match='BUDGET_INVALID'):
            retention.retire(connection,service.identity,service.config,budget_seconds=seconds)
    assert state(service)==before


def test_deadline_after_physical_deletion_rolls_back_nested_cleanup_and_replays(service,monkeypatch):
    ready(service)
    expire(service)
    assert step(service) is False
    clock=[0.0]
    monkeypatch.setattr(retention.time,'monotonic',lambda:clock[0])
    original=files.Store.cleanup_part
    def slow_delete(store,*args):
        result=original(store,*args)
        clock[0]+=3.0
        return result
    monkeypatch.setattr(files.Store,'cleanup_part',slow_delete)
    with service.engine.begin() as connection:
        with pytest.raises(inputs.Deferred,match='BUDGET_EXHAUSTED'):
            retention.retire(connection,service.identity,service.config)
        assert connection.scalar(select(jobs.parts.c.ordinal).where(jobs.parts.c.job_id==service.identity))==0
        assert resources.state(connection)['reserved_jobs']==1
    monkeypatch.setattr(files.Store,'cleanup_part',original)
    reclaim(service)
    assert state(service)[2]['reserved_jobs']==0
