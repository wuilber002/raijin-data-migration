from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from multiprocessing import get_context
import os

import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app import express_window_reservation as windows, main
from test_restored_transfer_priority import queued, session
from express_test_window import set_slack


def budget(now, reason='OBSERVED'):
    return set_slack(dict(schema=3, mode='OBSERVE', reason=reason, observed_at=now,
                valid_until=now + timedelta(seconds=30), healthy_samples=2,
                conservative_mbps=8), 9)


def prepare(session):
    windows.metadata.create_all(session.bind)
    now = main.utcnow()
    items = []
    for name in ('one', 'two'):
        _, _, obj, item = queued(session, name)
        obj.etag = 'source'
        item.state, item.lease_token = 'LEASED', name
        item.lease_expires_at = now + timedelta(minutes=2)
        items.append((item.id, name))
    session.add(main.RuntimeLaneControlState(id=1))
    session.commit()
    return now, items


def claim(db, item, now, sizes=(2_000_000,) * 4, *, extra=0, reason='OBSERVED'):
    return windows.reserve(db, *item, sizes, observe=lambda _: (budget(now, reason), extra, None),
                           clock=lambda: now, checkpoint_guard_seconds=4)


def test_read_guard_uses_settled_latency_and_waits_before_downloading(session, monkeypatch):
    now, (item, _) = prepare(session)
    point = set_slack(budget(now), None)
    gate = windows.DurableWindow(None, *item, observe=None, clock=None,
                                 checkpoint_guard_seconds=5, import_run_id=76)
    gate.observe_part_reads(2, dict(download=10, upload=90))
    assert gate.read_guard_seconds == 6
    monkeypatch.setattr(windows, 'locked_import_deadline', lambda *_: now + timedelta(minutes=1))
    def attempt(age):
        return windows.reserve(session, *item, (1_000_000,), observe=lambda _: (point, 0, None),
                               clock=lambda: now + timedelta(seconds=age), checkpoint_guard_seconds=5,
                               import_run_id=76, read_guard_seconds=gate.read_guard_seconds)
    assert attempt(19).reason == 'MEASUREMENT_WINDOW_SHORT'
    assert not session.scalar(select(windows.reservation.c.id))
    assert attempt(0).reason == 'RESERVED'
    gate.observe_part_reads(1, dict(download=60))
    assert gate.read_guard_seconds == 8
    for _ in range(6):
        gate.observe_part_reads(1, dict(download=1))
    assert gate.read_guard_seconds == 3


def test_import_renews_before_read_and_never_renews_real_risk(session, monkeypatch):
    now, (item, _) = prepare(session)
    at = now + timedelta(seconds=22)
    point = set_slack(budget(now), None)
    authority = now + timedelta(minutes=1)
    monkeypatch.setattr(windows, 'locked_import_deadline', lambda *_: authority)

    def attempt():
        return windows.reserve(session, *item, (1_000_000,), observe=lambda _: (point, 0, None),
                               clock=lambda: at, checkpoint_guard_seconds=5, import_run_id=76)

    assert attempt().reason == 'MEASUREMENT_WINDOW_SHORT'
    assert not session.scalar(select(windows.reservation.c.id))
    point = set_slack(budget(at), None)
    grant = attempt()
    assert grant.reason == 'RESERVED'
    assert windows.settle(session, *item, grant.token)
    authority = at + timedelta(seconds=5)
    assert attempt().reason == 'AUTHORITY_WINDOW_SHORT'
    point = set_slack(budget(at), 5)
    assert attempt().reason == 'INSUFFICIENT_SLACK'


def test_new_upload_shadow_agrees_with_durable_reservation(session):
    """Compare the first batch with identical deadlines and no later leases."""
    from app import express_shadow, raiju_multipart

    now, (item, _) = prepare(session)
    queue = session.get(main.TransferQueueItem, item[0])
    obj = session.get(main.ObjectRecord, queue.object_id)
    guard = windows.DISPATCH_CHECKPOINT_GUARD_SECONDS
    part = 64 * raiju_multipart.MIB
    # One full part costs exactly one second. A short tail costs a
    # further second when the preceding parts end at an integer second.
    for size in (part - 1, part, part + 1, 3 * part + 1, 50_000_000_000):
        queue.size_bytes = obj.size_bytes = size
        session.flush()
        limit = min(size, windows.MAX_BATCH_PARTS * part)
        sizes = tuple(min(part, size - offset) for offset in range(0, limit, part))
        for slack in (None, 8):
            point = set_slack(dict(budget(now), conservative_mbps=part * 8 / 1e6), slack)
            for age in (0, 1, 2, 20, 21, 22, 23, 23.999999, 24, 25):
                at = now + timedelta(seconds=age)
                predicted = express_shadow.candidate_parts(point, at, size, 64)
                grant = windows.reserve(session, *item, sizes, observe=lambda _: (point, 0, None),
                                        clock=lambda: at, checkpoint_guard_seconds=guard)
                assert grant.reason == ('RESERVED' if predicted else 'NO_PART_FITS')
                assert grant.part_count == predicted
                assert grant.reserved_bytes == sum(sizes[:predicted])
                if predicted:
                    assert windows.settle(session, *item, grant.token)


def test_exact_grant_survives_close_expiry_and_fences_stale_settlement(session):
    now, (first, second) = prepare(session)
    sessions = sessionmaker(bind=session.bind)
    with sessions.begin() as db:
        grant = claim(db, first, now)
        assert grant.part_count == 2 and grant.reserved_bytes == 4_000_000
        assert grant.valid_until == now + timedelta(seconds=30)
        assert grant.issue_before == now + timedelta(seconds=1)
    # A new process/session must not treat elapsed time as remote settlement.
    with sessions.begin() as db:
        later = now + timedelta(seconds=40)
        assert claim(db, second, later).reason == 'WINDOW_ALREADY_RESERVED'
        assert not windows.settle(db, *second, grant.token)
        assert windows.settle(db, *first, grant.token)
    with sessions.begin() as db:
        commit = claim(db, second, later, ())
        assert commit.reason == 'RESERVED' and not commit.part_count
        assert commit.issue_before == later + timedelta(seconds=5)
        assert not windows.settle(db, *first, grant.token)
        assert windows.settle(db, *second, commit.token)


@pytest.mark.parametrize('replacement', [False, True])
def test_unarmed_commit_veto_never_releases_a_part_batch(session, replacement):
    now, (item, _) = prepare(session)
    sessions = sessionmaker(bind=session.bind)
    gate = windows.DurableWindow(sessions, *item, observe=lambda _: (budget(now), 0, None),
                                 clock=lambda: now, checkpoint_guard_seconds=4)
    reason = 'COMMIT_IDENTITY_CHANGED' if replacement else 'DISPATCH_PAUSED'
    with pytest.raises(windows.WindowUnavailable, match=reason):
        with gate.admit(()):
            if replacement:
                with sessions.begin() as db:
                    db.execute(windows.reservation.update().values(part_count=1, reserved_bytes=1))
            raise windows.CommitNotStarted('DISPATCH_PAUSED')
    with sessions() as db:
        assert db.scalar(select(windows.reservation.c.part_count)) == (1 if replacement else None)


def test_republication_cannot_extend_part_or_commit_capacity(session):
    now, (first, _) = prepare(session)
    old = now - timedelta(seconds=25)
    point = dict(budget(now), sample_at=old, sample_basis=[
        [3-i, (old-timedelta(seconds=i*10)).isoformat(), 10] for i in range(3)])

    def reserve(sizes):
        return windows.reserve(session, *first, sizes, observe=lambda _: (point, 0, None),
                               clock=lambda: now, checkpoint_guard_seconds=1)

    for sizes in [(1_000_000,), ()]:
        assert reserve(sizes).reason == 'UNKNOWN_BUDGET'
        assert session.scalar(select(windows.reservation.c.token)) is None
    point['valid_until'] = old + timedelta(seconds=30)
    original_rate = point['conservative_mbps']
    point['conservative_mbps'] = 10
    for sizes in [(1_000_000,), ()]:
        assert reserve(sizes).reason == 'UNKNOWN_BUDGET'
        assert session.scalar(select(windows.reservation.c.token)) is None
    point['conservative_mbps'] = original_rate
    point['windows'][0]['expires_at'] -= timedelta(seconds=1)
    for sizes in [(1_000_000,), ()]:
        assert reserve(sizes).reason == 'UNKNOWN_BUDGET'
        assert session.scalar(select(windows.reservation.c.token)) is None
    point['windows'][0]['expires_at'] += timedelta(seconds=1)
    point.update(reason='WOULD_FIT', healthy_samples=0)
    assert reserve(()).reason == 'UNKNOWN_BUDGET'
    point.update(reason='OBSERVED', healthy_samples=2)
    assert reserve((1_000_000,)).reason == 'RESERVED'
    session.rollback()


def test_invalid_risky_or_rolled_back_window_never_remains_reserved(session):
    now, (first, _) = prepare(session)
    sessions = sessionmaker(bind=session.bind)
    with sessions() as db:
        assert claim(db, first, now, reason='AT_RISK').reason == 'AT_RISK'
        assert claim(db, first, now, extra=4_000_000).reason == 'NO_PART_FITS'
        assert claim(db, (first[0], 'expired-token'), now).reason == 'LEASE_LOST'
        assert claim(db, first, now).reason == 'RESERVED'
        db.rollback()
    with sessions() as db:
        assert db.scalar(select(windows.reservation.c.token)) is None


def test_shared_lane_lock_blocks_a_concurrent_raiju(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Requires an independent PostgreSQL writer')
    now, (first, second) = prepare(session)
    sessions = sessionmaker(bind=session.bind)
    with sessions() as owner, ThreadPoolExecutor(max_workers=1) as pool:
        def competing_claim():
            with sessions.begin() as db:
                return claim(db, second, now).reason
        assert claim(owner, first, now).reason == 'RESERVED'
        assert pool.submit(competing_claim).result(timeout=5) == 'CONTROLLER_UNAVAILABLE'
        owner.commit()
        assert pool.submit(competing_claim).result(timeout=5) == 'WINDOW_ALREADY_RESERVED'


def _reserve_and_exit(schema, item, now, sender):
    url = make_url(os.environ['RAIJIN_TEST_POSTGRES_URL'])
    assert url.host in ('127.0.0.1', 'localhost') and url.database == 'maintenance_test'
    assert schema.startswith('restore_priority_test_') and schema.replace('_', '').isalnum()
    engine = create_engine(url, connect_args={'options': f'-c search_path={schema}'})
    sessions = sessionmaker(bind=engine)
    with sessions.begin() as db:
        grant = claim(db, item, now)
    sender.send(grant)
    sender.close()
    engine.dispose()


def test_replacement_process_does_not_reuse_an_unsettled_grant(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Requires a PostgreSQL database shared between processes')
    now, (first, second) = prepare(session)
    schema = session.scalar(text('SELECT current_schema()'))
    ctx = get_context('spawn')

    def turn(item, at):
        parent, sender = ctx.Pipe(duplex=False)
        with parent, sender:
            process = ctx.Process(target=_reserve_and_exit, args=(schema, item, at, sender))
            process.start()
            sender.close()
            try:
                assert parent.poll(20)
                result = parent.recv()
                process.join(5)
                assert process.exitcode == 0
                return result
            finally:
                if process.is_alive():
                    process.terminate()
                    process.join(5)

    original = turn(first, now)
    assert original.token and original.part_count == 2
    later = now + timedelta(seconds=40)
    assert turn(second, later).reason == 'WINDOW_ALREADY_RESERVED'
    evidence = windows.RecoveryEvidence(*first, original.token, worker_fenced=True, remote_settled=False)
    assert not windows.recover_orphan(session, *first, original.token, evidence=evidence)
    evidence = replace(evidence, remote_settled=True)
    assert not windows.recover_orphan(session, *second, original.token, evidence=evidence)
    assert not windows.recover_orphan(session, *first, original.token, evidence=evidence)
    owner = session.get(main.TransferQueueItem, first[0])
    owner.state, owner.lease_token = 'MULTIPART_RESUME', None
    session.flush()
    # This synthetic grant has no durable request IDs. A new process
    # cannot reconstruct them from lease expiry or a blanket assertion.
    assert not windows.recover_orphan(session, *first, original.token, evidence=evidence)
    session.commit()
    assert turn(second, later).reason == 'WINDOW_ALREADY_RESERVED'


def test_uncertain_copy_retains_grant_until_exact_recovery(session):
    now, (first, second) = prepare(session)
    item = session.get(main.TransferQueueItem, first[0])
    session.get(main.ObjectRecord, item.object_id).multipart_upload_id = 'upload'
    session.commit()
    sessions = sessionmaker(bind=session.bind)
    window = windows.DurableWindow(sessions, *first, observe=lambda _: (budget(now), 0, None),
                                   clock=lambda: now, checkpoint_guard_seconds=4)
    with pytest.raises(TimeoutError):
        trace = {}
        with window.admit((2_000_000,) * 2, part_numbers=(2, 4), request_ids=trace, upload_id='upload'):
            requests = tuple(windows.PartRequest(n, trace[n], 'upload', 2_000_000) for n in (2, 4))
            raise TimeoutError("unknown remote outcome")
    with sessions.begin() as db:
        token = db.scalar(select(windows.reservation.c.token))
        assert token and claim(db, second, now).reason == 'WINDOW_ALREADY_RESERVED'
        evidence = windows.RecoveryEvidence(*first, token, worker_fenced=False, remote_settled=True,
                                            requests=requests)
        assert not windows.recover_orphan(db, *first, token, evidence=evidence)
        evidence = replace(evidence, worker_fenced=True)
        owner = db.get(main.TransferQueueItem, first[0])
        owner.state, owner.lease_token = 'MULTIPART_RESUME', None
        db.flush()
        for changed in ((), requests[:1], requests[:1] * 2,
                        (requests[0], requests[1]._replace(client_request_id='other'))):
            assert not windows.recover_orphan(db, *first, token, evidence=replace(evidence, requests=changed))
        assert len(db.execute(select(windows.part_requests)).all()) == 2
        assert windows.recover_orphan(db, *first, token, evidence=evidence)
        assert db.scalar(select(windows.part_requests.c.token)) is None
        assert claim(db, second, now).part_count == 2


def test_part_trace_rejects_changed_upload_without_leaving_reservation(session):
    now, (first, _) = prepare(session)
    sessions = sessionmaker(bind=session.bind)
    window = windows.DurableWindow(sessions, *first, observe=lambda _: (budget(now), 0, None),
                                   clock=lambda: now, checkpoint_guard_seconds=4)
    trace = {}
    with pytest.raises(windows.WindowUnavailable, match='EXPRESS_UPLOAD_CHANGED'):
        with window.admit((2_000_000,), part_numbers=(1,), request_ids=trace, upload_id='other-upload'):
            pytest.fail('Upload authorization was not pinned')
    assert not trace
    with sessions() as db:
        assert db.scalar(select(windows.reservation.c.token)) is None
        assert db.scalar(select(windows.part_requests.c.token)) is None


@pytest.mark.parametrize('veto', ['RESTORE_RISK', 'CONTROLLER_UNAVAILABLE'])
@pytest.mark.parametrize('receipt', [False, True])
def test_sibling_veto_fences_old_positive_read_but_accepts_inflight_checkpoint(session, veto, receipt):
    from threading import Event

    now, (first, _) = prepare(session)
    item = session.get(main.TransferQueueItem, first[0])
    session.get(main.ObjectRecord, item.object_id).multipart_upload_id = 'upload'
    session.commit()
    started, release = Event(), Event()

    def check(upload, _grant, intent):
        assert intent is None
        if upload == 'earlier-read':
            started.set()
            assert release.wait(5)
        if upload == 'veto':
            return veto
        return None

    window = windows.DurableWindow(sessionmaker(bind=session.bind), *first,
        observe=lambda _: (budget(now), 0, None), clock=lambda: now,
        checkpoint_guard_seconds=4, issue_hold=check)
    issuance, trace = windows.PartIssuance(), {}
    with pytest.raises(windows.WindowUnavailable, match=veto):
        with window.admit((1_000_000,) * 3, part_numbers=(1, 2, 3), request_ids=trace,
                          upload_id='upload', issuance=issuance) as count:
            assert count == 3
            window.before_part_call(issuance, 'issued', 1, trace[1])
            with ThreadPoolExecutor(max_workers=1) as pool:
                slow = pool.submit(window.before_part_call, issuance, 'earlier-read', 2, trace[2])
                try:
                    assert started.wait(5)
                    window.before_part_call(issuance, 'veto', 3, trace[3])
                finally:
                    release.set()
                    with pytest.raises(windows.WindowUnavailable, match=veto):
                        slow.result(timeout=5)
                    if receipt:
                        issuance.checkpointed(1, trace[1])
    assert (session.scalar(select(windows.reservation.c.token)) is None) == receipt
    assert (session.scalar(select(windows.part_requests.c.token)) is None) == receipt


def test_only_the_issued_request_can_acknowledge_its_checkpoint():
    now = main.utcnow()
    issuance = windows.PartIssuance()
    issuance.arm(now + timedelta(seconds=10), {1: 'first', 2: 'second'})
    issuance.begin(lambda: now, 2, 'second')
    issuance.begin(lambda: now, 1, 'first')
    issuance.checkpointed(1, 'first')
    with pytest.raises(windows.WindowUnavailable, match='INVALID_PART_REQUEST'):
        issuance.checkpointed(2, 'first')
    with pytest.raises(windows.WindowUnavailable, match='INVALID_PART_REQUEST'):
        issuance.begin(lambda: now, 1, 'first')
    assert issuance.close()
    with pytest.raises(windows.WindowUnavailable, match='INVALID_PART_REQUEST'):
        issuance.checkpointed(2, 'second')


def test_normal_exit_without_a_checkpoint_still_retains_the_reservation(session):
    now, (first, _) = prepare(session)
    sessions = sessionmaker(bind=session.bind)
    item = session.get(main.TransferQueueItem, first[0])
    session.get(main.ObjectRecord, item.object_id).multipart_upload_id = 'same-upload'
    session.commit()
    window = windows.DurableWindow(sessions, *first, observe=lambda _: (budget(now), 0, None),
                                   clock=lambda: now, checkpoint_guard_seconds=4)
    issuance = windows.PartIssuance()
    trace = {}
    with pytest.raises(windows.WindowUnavailable, match='EXPRESS_OUTCOME_UNCONFIRMED'):
        with window.admit((2_000_000,), part_numbers=(1,), request_ids=trace,
                          upload_id='same-upload', issuance=issuance):
            issuance.begin(lambda: now, 1, trace[1])
    with sessions() as db:
        assert db.scalar(select(windows.reservation.c.token)) == db.scalar(select(windows.part_requests.c.token))
        assert db.scalar(select(windows.part_requests.c.part_number)) == 1


@pytest.mark.parametrize('entered_sdk', [False, True])
@pytest.mark.parametrize('elapsed', [1, 30])
def test_expired_part_grant_releases_only_when_no_part_entered_sdk(session, entered_sdk, elapsed):
    now, (first, _) = prepare(session)
    sessions = sessionmaker(bind=session.bind)
    item = session.get(main.TransferQueueItem, first[0])
    session.get(main.ObjectRecord, item.object_id).multipart_upload_id = 'same-upload'
    session.commit()
    clock = now
    window = windows.DurableWindow(sessions, *first, observe=lambda _: (budget(now), 0, None),
                                   clock=lambda: clock, checkpoint_guard_seconds=4)
    issuance = windows.PartIssuance()
    trace = {}
    with pytest.raises(windows.WindowUnavailable, match='STALE_BUDGET'):
        with window.admit((2_000_000, 2_000_000), part_numbers=(1, 2), request_ids=trace,
                          upload_id='same-upload', issuance=issuance) as count:
            assert count == 2 and set(trace) == {1, 2}
            if entered_sdk:
                issuance.begin(lambda: now + timedelta(microseconds=999999), 1, trace[1])
            # Nine seconds of restore slack minus four for transfer and four for checkpoint.
            clock = now + timedelta(seconds=elapsed)
            issuance.begin(lambda: clock, 2, trace[2])
    assert not trace
    with pytest.raises(windows.WindowUnavailable, match='PART_WINDOW_CLOSED'):
        issuance.begin(lambda: now, 2, 'closed')
    with sessions() as db:
        assert (db.scalar(select(windows.reservation.c.token)) is not None) == entered_sdk
        assert len(db.scalars(select(windows.part_requests.c.token)).all()) == (2 if entered_sdk else 0)
