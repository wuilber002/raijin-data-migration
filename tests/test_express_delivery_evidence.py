"""PostgreSQL-only receipt evidence, no cloud or production credentials."""
from datetime import timedelta
from time import perf_counter
import json
import sys

import pytest
from sqlalchemy import event, func, literal, select, text

from app import express_delivery_evidence as evidence, express_priority, incremental_pipeline, main
from test_express_priority import prepare
from test_restored_transfer_priority import queued, session


VALID_CHECKSUM = 'A' * 43 + '='


def test_assisted_delivery_requires_exact_independent_evidence(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Requires PostgreSQL read-only snapshots')
    end = main.utcnow() - timedelta(minutes=1)
    start = end - timedelta(minutes=10)
    at = start + timedelta(minutes=5)
    source, wave, obj, item, run, config = prepare(session, 'private-source')
    express_priority.freeze(session, wave, run, config, source)
    session.execute(incremental_pipeline.batch_runs.insert().values(run_id=run.id, job_id=1, priority=0))
    obj.size_bytes = item.size_bytes = evidence.DIRECT_SHA_LIMIT + 1
    item.created_at = start
    obj.state = item.state = 'TRANSFERRED'
    obj.transferred_at = obj.delivery_integrity_verified_at = item.transferred_at = at
    obj.delivery_integrity_status = 'OCI_ACCEPTED'
    obj.delivery_integrity_algorithm = 'SHA256_MULTIPART'
    obj.delivery_integrity_checksum = VALID_CHECKSUM
    item.decision_reason = 'OCI multipart commit independently verified by operator'
    seg = main.TransferLaneSegment(queue_item_id=item.id, source_id=item.source_id, wave_id=item.wave_id,
        started_at=start, completed_at=at-timedelta(minutes=1), bytes_transferred=0)
    session.add(seg)
    event_data = dict(kind='EXPRESS_MULTIPART_COMMIT_RECONCILED', wave_id=wave.id, source_id=source.id,
        message=f'Queue item {item.id}: OCI commit verified without retransmission', created_at=at)

    def check(status, *, assisted=0, multiple=0):
        session.commit()
        report = evidence.measure(session.bind, start, end)
        assert report['status'] == status, report
        assert 'private-' not in json.dumps(report)
        lane = report['lanes']['EXPRESS']
        assert lane['assisted_files'] == assisted and lane['assisted_bytes'] == assisted * obj.size_bytes
        assert lane['files'] == 1 and lane['bytes'] == obj.size_bytes
        assert lane['multiple_credit_files'] == multiple

    check('PARTIAL')
    receipt = main.Event(**event_data)
    session.add(receipt)
    check('OBSERVED', assisted=1)
    for field, wrong in [('source_id', None), ('wave_id', None), ('message', 'Queue item 0'),
                         ('kind', 'OTHER'), ('created_at', start), ('created_at', end+timedelta(days=1))]:
        setattr(receipt, field, wrong)
        check('PARTIAL')
        setattr(receipt, field, event_data[field])
    item.transferred_at = end
    check('PARTIAL')
    item.transferred_at = at
    seg.completed_at = end
    check('PARTIAL')
    seg.completed_at = at
    seg.bytes_transferred = obj.size_bytes
    check('PARTIAL', multiple=1)
    seg.bytes_transferred = 0
    session.add(main.Event(**dict(event_data, created_at=start)))
    check('PARTIAL', multiple=1)


def test_delivery_classes_and_coverage(session, monkeypatch, capsys):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Requires PostgreSQL read-only snapshots')
    start = main.utcnow() - timedelta(minutes=15)
    end = start + timedelta(minutes=10)
    source, wave, obj, item, run, config = prepare(session, 'private-source')
    express_priority.freeze(session, wave, run, config, source)
    membership = incremental_pipeline.batch_runs
    session.execute(membership.insert().values(run_id=run.id, job_id=1, priority=0))
    _, _, archive, restored = queued(session, 'cold', restored=True)
    _, _, normal, peer = queued(session, 'normal')
    _, _, outside, excluded = queued(session, 'end')

    def complete(record, row, at, size, wait):
        record.size_bytes = row.size_bytes = size
        row.created_at = start - timedelta(minutes=5)
        record.transferred_at = record.delivery_integrity_verified_at = at
        record.delivery_integrity_algorithm = 'SHA256_MULTIPART' if size > evidence.DIRECT_SHA_LIMIT else 'SHA256'
        record.delivery_integrity_checksum = VALID_CHECKSUM
        record.delivery_integrity_status = 'OCI_ACCEPTED'
        record.state = 'VERIFIED'
        row.state, row.transferred_at = 'TRANSFERRED', at + timedelta(seconds=1)
        session.add(main.TransferLaneSegment(queue_item_id=row.id, source_id=row.source_id,
            wave_id=row.wave_id, started_at=row.created_at + timedelta(seconds=wait), completed_at=at,
            bytes_transferred=size))

    complete(obj, item, start, 50_000_000_000, 10)
    obj.archive_status = ''
    complete(normal, peer, end - timedelta(microseconds=1), 1024, 15)
    complete(archive, restored, start + timedelta(seconds=30), 600_000_000, 20)
    complete(outside, excluded, end, 1000, 5)
    session.add(main.TransferLaneSegment(queue_item_id=item.id, source_id=item.source_id,
        wave_id=item.wave_id, started_at=start - timedelta(seconds=20), completed_at=start))
    session.commit()
    engine = session.bind
    statements = []
    def capture(conn, cursor, statement, *_):
        statements.append(' '.join(statement.lower().split()))
    monkeypatch.setattr(main, 'engine', engine)
    monkeypatch.setattr(sys, 'argv', ['measure', '--start', start.isoformat(), '--end', end.isoformat()])
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        assert evidence.run() == 0
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
    assert statements[0].endswith('repeatable read read only')
    assert 'set local jit = off' in statements
    assert len([s for s in statements if 'from objects' in s]) == 1
    output = capsys.readouterr().out
    assert 'private-' not in output and 'approved/' not in output
    report = json.loads(output)
    assert report['status'] == 'OBSERVED' and not report['pilot_authorized']
    lanes = report['lanes']
    assert lanes['EXPRESS']['files'] == 1 and lanes['EXPRESS']['bytes'] == 50_000_000_000
    assert lanes['EXPRESS']['redispatched_files'] == 1 and lanes['EXPRESS']['p95_wait_s'] == 10
    assert lanes['RESTORED']['completed_mbps'] == 8 and lanes['RESTORED']['max_wait_s'] == 20
    assert lanes['ORDINARY']['small_files'] == 1 and lanes['ORDINARY']['bytes'] == 1024

    def read():
        session.commit()
        return evidence.measure(engine, start, end)

    with monkeypatch.context() as limits:
        limits.setattr(evidence, 'MAX_OBJECTS', 2)
        result = read()
        assert result['status'] == 'OBJECT_LIMIT' and not result['lanes']
        limits.setattr(evidence, 'MAX_OBJECTS', 3)
        limits.setattr(evidence, 'MAX_SEGMENTS', 3)
        result = read()
        assert result['status'] == 'SEGMENT_LIMIT' and not result['lanes']
    for invalid in ('private-receipt', 'B' * 43 + '=', VALID_CHECKSUM + '-2'):
        obj.delivery_integrity_checksum = invalid
        result = read()
        assert result['excluded'] == {'UNCONFIRMED_RECEIPT': 1}
        assert 'EXPRESS' not in result['lanes'] and invalid not in json.dumps(result)
    obj.delivery_integrity_checksum = VALID_CHECKSUM
    resumed = session.query(main.TransferLaneSegment).filter_by(queue_item_id=item.id, bytes_transferred=0).one()
    resumed.bytes_transferred = obj.size_bytes
    duplicate = read()
    assert duplicate['status'] == 'PARTIAL'
    assert duplicate['lanes']['EXPRESS']['multiple_credit_files'] == 1
    assert duplicate['lanes']['EXPRESS']['bytes'] == obj.size_bytes
    resumed.bytes_transferred = 0
    session.query(main.TransferLaneSegment).filter_by(queue_item_id=peer.id).delete()
    missing = read()
    assert missing['status'] == 'PARTIAL'
    assert missing['lanes']['ORDINARY']['missing_credit_files'] == 1
    assert missing['lanes']['ORDINARY']['wait_samples'] == 0
    session.execute(membership.delete())
    normal.delivery_integrity_status = 'OCI_PREEXISTING'
    restored.state = 'LEASED'
    result = read()
    assert result['status'] == 'PARTIAL' and not result['lanes']
    assert result['excluded'] == {'CONFLICTING_P0': 1, 'UNSETTLED_QUEUE': 1, 'PREEXISTING': 1}
    restored.state = 'TRANSFERRED'
    archive.delivery_integrity_checksum = None
    assert read()['excluded']['UNCONFIRMED_RECEIPT'] == 1
    archive.delivery_integrity_checksum = 'private-receipt'
    restored.created_at = end
    result = read()
    assert result['lanes']['RESTORED']['wait_samples'] == 0
    assert result['lanes']['RESTORED']['min_wait_s'] is None
    assert evidence.measure(engine, start - timedelta(minutes=1), start)['status'] == 'EMPTY'
    for left, right in [(end, start), (start, start), (end - timedelta(hours=2), end),
                        (start, main.utcnow() + timedelta(minutes=5))]:
        with pytest.raises(ValueError):
            evidence.measure(engine, left, right)


def test_restore_events_distinguish_reapproval_from_expiry_and_preserve_p0_alerts(session, monkeypatch):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Requires PostgreSQL read-only snapshots')
    start = main.utcnow() - timedelta(minutes=5)
    end = start + timedelta(minutes=1)
    _, _, _, cold = queued(session, 'private-cold', restored=True)
    source, wave, _, hot, run, config = prepare(session, 'private-hot')
    express_priority.freeze(session, wave, run, config, source)
    session.execute(incremental_pipeline.batch_runs.insert().values(run_id=run.id, job_id=1, priority=0))
    session.add(main.TransferLaneSegment(queue_item_id=cold.id, source_id=cold.source_id, wave_id=cold.wave_id,
        started_at=start, completed_at=end, bytes_transferred=0))
    cold.created_at = start - timedelta(seconds=2)
    assert main.mark_restore_reapproval_required(session, cold, 'Temporary restored copy expired before transfer')
    session.flush()
    recorded = session.query(main.Event).filter_by(kind='RESTORE_REAPPROVAL_REQUIRED', wave_id=cold.wave_id).one()
    recorded.created_at = start

    def add(kind, message, row=cold, at=start):
        session.add(main.Event(source_id=row.source_id, wave_id=row.wave_id, created_at=at, kind=kind,
                               message=message))

    add('RESTORE_REAPPROVAL_REQUIRED', 'private-provider: Temporary restored copy expired before transfer')
    add('BATCH_RESTORE_SUBMITTED', 'private-job')
    add('BATCH_RESTORE_SUBMITTED', 'outside', at=end)
    for state in ('ACCEPTED', 'IN_PROGRESS', 'ACCESS_DENIED', 'APPROVAL_EXPIRED'):
        add('INDIVIDUAL_RESTORE_RESULT', f'Attempt #1, object #123: {state}.')
    add('INDIVIDUAL_RESTORE_APPROVED', 'private-approval')
    session.commit()
    report = evidence.measure_dispatches(session.bind, start, end)
    assert report['status'] == 'OBSERVED' and 'private' not in json.dumps(report)
    assert report['restore_events'] == dict(status='COUNTED', records=7, unmatched=0, express_markers=0,
        counts=dict(batch_submissions=1, deadline_reapprovals=1, other_reapprovals=1,
                    individual_accepted=1, individual_in_progress=1, individual_rejected=1,
                    other_individual_results=1))
    add('BATCH_RESTORE_SUBMITTED', 'private-job', row=hot)
    session.add(main.Event(created_at=start, message='no context', kind='BATCH_RESTORE_SUBMITTED'))
    session.commit()
    report = evidence.measure_dispatches(session.bind, start, end)
    assert report['status'] == 'PARTIAL' and report['restore_events']['status'] == 'REVIEW'
    assert report['restore_events']['express_markers'] == report['restore_events']['unmatched'] == 1
    session.execute(incremental_pipeline.batch_runs.delete())
    session.commit()
    assert evidence.measure_dispatches(session.bind, start, end)['restore_events']['express_markers'] == 1
    monkeypatch.setattr(evidence, 'MAX_RESTORE_EVENTS', 8)
    capped = evidence.measure_dispatches(session.bind, start, end)
    assert capped['status'] == 'PARTIAL' and capped['restore_events'] == {'status': 'EVENT_LIMIT'}


def test_dispatch_window_includes_unfinished_files_and_clips_intervals(session, monkeypatch, capsys):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Requires PostgreSQL read-only snapshots')
    end = main.utcnow() - timedelta(minutes=1)
    start = end - timedelta(seconds=100)
    source, wave, _, hot, run, config = prepare(session, 'private-hot')
    express_priority.freeze(session, wave, run, config, source)
    session.execute(incremental_pipeline.batch_runs.insert().values(run_id=run.id, job_id=1, priority=0))
    hot.state = 'MULTIPART_RESUME'
    _, _, _, cold = queued(session, 'private-cold', restored=True)
    _, _, _, peer = queued(session, 'private-peer')

    def segment(row, left, right, reason=None):
        row.created_at = start - timedelta(seconds=100)
        entry = main.TransferLaneSegment(queue_item_id=row.id, source_id=row.source_id, wave_id=row.wave_id,
            started_at=start + timedelta(seconds=left), exit_reason=reason,
            completed_at=None if right is None else start + timedelta(seconds=right))
        session.add(entry)
        return entry

    segment(hot, -60, -30)
    segment(hot, 0, 20, 'Express multipart window closed; delivery evidence preserved')
    segment(hot, 30, 100, 'transient transfer error; returned to retry queue')
    segment(cold, -10, 120)
    segment(peer, 1, 12, 'OCI 401: automatic copy retry 1/3 in 60s; no new restore')
    segment(peer, 100, 105)
    session.commit()
    monkeypatch.setattr(main, 'engine', session.bind)
    monkeypatch.setattr(sys, 'argv', ['measure', '--dispatches', '--start', start.isoformat(),
                                     '--end', end.isoformat()])
    assert evidence.run() == 0
    output = capsys.readouterr().out
    assert 'private-' not in output and 'approved/' not in output
    report = json.loads(output)
    assert report['status'] == 'OBSERVED' and not report['pilot_authorized']
    assert report['measurement'] == 'LOCAL_DISPATCH_INTERVALS'
    lanes = report['lanes']
    assert lanes['EXPRESS']['dispatches'] == lanes['EXPRESS']['redispatches'] == 2
    assert lanes['EXPRESS']['checkpoint_holds'] == 1
    assert lanes['EXPRESS']['retry_returns'] == 0  # exit at end belongs to the next window
    assert lanes['EXPRESS']['busy_seconds'] == 90
    assert lanes['RESTORED']['mean_busy_workers'] == 1
    assert lanes['RESTORED']['dispatches'] == 0 and lanes['RESTORED']['p95_wait_s'] is None
    assert lanes['ORDINARY']['p95_wait_s'] == 101 and lanes['ORDINARY']['first_dispatches'] == 1
    assert lanes['ORDINARY']['retry_returns'] == 1 and lanes['ORDINARY']['busy_seconds'] == 11

    def read(left=start, right=end):
        session.commit()
        return evidence.measure_dispatches(session.bind, left, right)

    following = read(end, end + timedelta(seconds=30))['lanes']
    assert following['EXPRESS']['retry_returns'] == 1 and following['EXPRESS']['busy_seconds'] == 0
    assert following['ORDINARY']['redispatches'] == 1
    assert following['RESTORED']['busy_seconds'] == 20
    peer.created_at = start + timedelta(seconds=3)
    invalid = read()['lanes']['ORDINARY']
    assert invalid['first_dispatches'] == 1 and not invalid['redispatches']
    assert not invalid['wait_samples'] and invalid['p95_wait_s'] is None
    peer.created_at = start - timedelta(seconds=100)
    assert read(start - timedelta(hours=1), start - timedelta(minutes=10))['status'] == 'EMPTY'
    with monkeypatch.context() as limits:
        limits.setattr(evidence, 'MAX_SEGMENTS', 3)
        capped = read()
        assert capped['status'] == 'SEGMENT_LIMIT' and not capped['lanes']

    pending = segment(peer, 35, None)
    partial = read()
    assert partial['status'] == 'PARTIAL'
    assert partial['lanes']['ORDINARY']['open_segments'] == 1
    assert partial['lanes']['ORDINARY']['mean_busy_workers'] is None
    pending.completed_at = start + timedelta(seconds=50)
    pending.source_id = source.id
    assert read()['excluded'] == {'UNMATCHED_QUEUE': 1}
    pending.source_id = peer.source_id
    pending.started_at = start + timedelta(seconds=10)
    assert read()['lanes']['ORDINARY']['busy_seconds'] is None
    pending.started_at = start + timedelta(seconds=35)
    pending.exit_reason = 'reconciled after Raiju interruption; queue item is READY'
    assert read()['status'] == 'PARTIAL'
    session.execute(incremental_pipeline.batch_runs.delete())
    assert read()['excluded'] == {'CONFLICTING_P0': 2}


def test_first_dispatch_backlog_separates_holds_and_history(session, monkeypatch, capsys):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Requires PostgreSQL read-only snapshots')
    now = main.utcnow()
    source, wave, _, hot, run, config = prepare(session, 'private-hot')
    express_priority.freeze(session, wave, run, config, source)
    session.execute(incremental_pipeline.batch_runs.insert().values(run_id=run.id, job_id=1, priority=0))
    hot.state = 'READY'
    settings = main.RuntimeSettings(id=1)
    session.add(settings)
    cold_source, cold_wave, archive, cold = queued(session, 'private-archive', restored=True)
    _, _, _, peer = queued(session, 'peer')
    _, _, _, retried = queued(session, 'retried')
    _, _, _, held = queued(session, 'held')
    _, _, _, leased = queued(session, 'leased')
    _, _, _, started = queued(session, 'started')
    _, _, _, done = queued(session, 'done')
    done.state = 'TRANSFERRED'
    for row in (hot, cold, peer, retried, held, leased, started):
        row.created_at = now - timedelta(hours=3)
        row.available_at = now - timedelta(minutes=30)
    leased.state, leased.attempts = 'LEASED', 1
    leased.lease_token = 'private-lease'
    leased.lease_expires_at = now + timedelta(minutes=5)
    held.available_at = now + timedelta(hours=1)
    retried.state, retried.retry_at = 'RETRY_WAIT', now + timedelta(minutes=5)
    started.last_dispatched_at = now - timedelta(minutes=10)
    session.add(main.TransferLaneSegment(queue_item_id=started.id, source_id=started.source_id,
        wave_id=started.wave_id, started_at=started.last_dispatched_at, completed_at=now))
    session.commit()
    monkeypatch.setattr(main, 'engine', session.bind)
    monkeypatch.setattr(sys, 'argv', ['measure', '--backlog'])
    statements = []

    def capture(conn, cursor, statement, *_):
        statements.append(' '.join(statement.lower().split()))

    event.listen(session.bind, 'before_cursor_execute', capture)
    try:
        assert evidence.run() == 0
    finally:
        event.remove(session.bind, 'before_cursor_execute', capture)
    raw = capsys.readouterr().out
    assert 'private-' not in raw and 'approved/' not in raw
    report = json.loads(raw)
    assert not report['pilot_authorized'] and report['measurement'] == 'LOCAL_FIRST_DISPATCH_BACKLOG'
    assert statements[0].endswith('repeatable read read only')
    assert sum('from transfer_queue_items' in sql for sql in statements) == 1
    assert report['previously_dispatched'] == 1 and report['pending_files'] == 6
    assert report['lanes']['EXPRESS']['PILOT_HELD']['files'] == 1
    ordinary = report['lanes']['ORDINARY']
    assert set(ordinary) == {'WAITING', 'LEASED', 'RETRY_SCHEDULED', 'NOT_YET_AVAILABLE'}
    assert ordinary['WAITING']['files'] == ordinary['WAITING']['bytes'] == 1
    assert 10800 <= ordinary['WAITING']['max_age_s'] < 10860
    assert 1800 <= ordinary['WAITING']['p95_due_s'] < 1860
    assert ordinary['LEASED']['max_due_s'] is None
    assert report['lanes']['RESTORED']['WAITING']['files'] == 1

    def read(wave_id=None):
        session.commit()
        return evidence.measure_backlog(session.bind, wave_id=wave_id)

    with monkeypatch.context() as limits:
        limits.setattr(evidence, 'MAX_BACKLOG', 1)
        capped = read()
        assert capped['status'] == 'OBJECT_LIMIT' and not capped['lanes']
        assert read(cold_wave.id)['pending_files'] == 1
    assert read(done.wave_id)['status'] == 'EMPTY'
    assert read(started.wave_id)['previously_dispatched'] == 1
    leased.lease_expires_at = now - timedelta(minutes=1)
    assert read(leased.wave_id)['excluded'] == {'LEASE_UNCONFIRMED': 1}
    leased.lease_expires_at = now + timedelta(minutes=5)
    leased.lease_token = None
    assert read(leased.wave_id)['status'] == 'PARTIAL'
    leased.lease_token = 'private-lease'
    started.last_dispatched_at = None
    peer.last_dispatched_at = now
    result = read()
    assert result['status'] == 'PARTIAL' and result['excluded'] == {'DISPATCH_MISMATCH': 2}
    cold_wave.status = 'PAUSED'
    assert 'PAUSED' in read(cold_wave.id)['lanes']['RESTORED']
    cold_wave.status = 'TRANSFER_DRAINING'
    for owner in (cold_source, cold_source.migration_project, settings):
        owner.continuous_transfer_drain_requested = True
        assert 'DRAINING' in read(cold_wave.id)['lanes']['RESTORED']
        owner.continuous_transfer_drain_requested = False
    archive.restore_expires_at = now - timedelta(minutes=1)
    assert 'EXPIRED' in read(cold_wave.id)['lanes']['RESTORED']
    archive.restore_expires_at = None
    cold.created_at = now + timedelta(minutes=10)
    assert read(cold_wave.id)['excluded'] == {'INVALID_CLOCK': 1}
    cold.created_at = now - timedelta(hours=1)
    session.add(main.MultipartCheckpointPart(object_id=archive.id, part_number=1, etag='private-etag',
        size_bytes=1, checksum_sha256='private-checksum'))
    assert read(cold_wave.id)['excluded'] == {'UNCONFIRMED_HISTORY': 1}
    session.execute(incremental_pipeline.batch_runs.delete())
    assert read(wave.id)['excluded'] == {'CONFLICTING_P0': 1}
    for options in (['--start', now.isoformat()], ['--end', now.isoformat()],
                    ['--dispatches'], ['--wave-id', '0']):
        monkeypatch.setattr(sys, 'argv', ['measure', '--backlog', *options])
        with pytest.raises(SystemExit) as error:
            evidence.run()
        assert error.value.code == 2


def test_backlog_pages_share_one_snapshot_and_fail_closed(session, monkeypatch, capsys):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Requires PostgreSQL read-only snapshots')
    for i in range(4):
        queued(session, f'private-{i}')
    engine = session.bind
    monkeypatch.setattr(evidence, 'BACKLOG_PAGE', 2)
    monkeypatch.setattr(evidence, 'MAX_BACKLOG', 4)
    original = evidence._summarize_backlog
    fetched = []

    def concurrent_change(pages, *args):
        def stream():
            for page in pages:
                fetched.append(len(page))
                if len(fetched) == 1:
                    with engine.begin() as writer:
                        writer.execute(text("UPDATE transfer_queue_items SET state = 'CANCELLED'"))
                yield page
        return original(stream(), *args)

    with monkeypatch.context() as scoped:
        scoped.setattr(evidence, '_summarize_backlog', concurrent_change)
        result = evidence.measure_backlog(engine)
        assert result['pending_files'] == 4 and fetched == [2, 2]
    assert evidence.measure_backlog(engine)['status'] == 'EMPTY'
    with engine.begin() as writer:
        writer.execute(text("UPDATE transfer_queue_items SET state = 'READY'"))
    monkeypatch.setattr(evidence, 'MAX_BACKLOG', 3)
    result = evidence.measure_backlog(engine)
    assert result['status'] == 'OBJECT_LIMIT'
    assert result['pending_files'] is result['previously_dispatched'] is None
    assert not result['lanes'] and not result['excluded']
    monkeypatch.setattr(main, 'engine', engine)
    monkeypatch.setattr(sys, 'argv', ['measure', '--backlog'])
    with monkeypatch.context() as scoped:
        scoped.setattr(evidence, 'BACKLOG_BUDGET_SECONDS', 0)
        with pytest.raises(SystemExit) as error:
            evidence.run()
        assert error.value.code == 2 and not capsys.readouterr().out
    assert evidence.measure_backlog(engine)['status'] == 'OBJECT_LIMIT'


def test_backlog_percentile_uses_all_waits_even_with_uneven_pages():
    waits = [(2, 200, i, 'RESTORED', 'WAITING') for i in range(1, 101)]
    pages = [waits[:95], [(1, 20, 5, 'ORDINARY', 'WAITING')], waits[95:],
             [(1, 1000, 1000, 'RESTORED', 'PAUSED')]]
    result = evidence._summarize_backlog(pages, main.utcnow(), None, float('inf'))
    assert result['pending_files'] == 102
    assert result['lanes']['RESTORED']['WAITING'] == dict(
        files=100, bytes=200, max_age_s=200, max_due_s=100, p95_due_s=95)
    assert result['lanes']['ORDINARY']['WAITING']['p95_due_s'] == 5
    assert result['lanes']['RESTORED']['PAUSED']['p95_due_s'] is None


def test_compare_three_reader_outputs_for_one_window(session, monkeypatch, capsys):
    from app import express_lane_comparison as comparison, runtime_context

    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Requires PostgreSQL read-only snapshots')
    monkeypatch.setattr(runtime_context, 'RAIJIN_BUILD_REVISION', 'a' * 40)
    monkeypatch.setattr(runtime_context, 'boot_identity', lambda: '12345678-1234-1234-1234-123456789abc')
    monkeypatch.setattr(main, 'engine', session.bind)
    _, _, obj, item = queued(session, 'private-delivery', restored=True)
    queued(session, 'private-waiting', restored=True)
    now = main.utcnow()
    item.created_at = now - timedelta(seconds=60)
    obj.transferred_at = obj.delivery_integrity_verified_at = item.transferred_at = now
    obj.delivery_integrity_status = 'OCI_ACCEPTED'
    obj.delivery_integrity_algorithm = 'SHA256'
    obj.delivery_integrity_checksum = 'private-receipt'
    obj.state = item.state = 'TRANSFERRED'
    session.add(main.TransferLaneSegment(queue_item_id=item.id, source_id=item.source_id,
        wave_id=item.wave_id, started_at=now-timedelta(seconds=10), completed_at=now, bytes_transferred=1))
    session.commit()

    def read(*options):
        monkeypatch.setattr(sys, 'argv', ['measure', *options])
        assert evidence.run() == 0
        return json.loads(capsys.readouterr().out)

    snapshot = read('--backlog')
    end = session.scalar(text('SELECT statement_timestamp()'))
    times = ['--start', (end-timedelta(minutes=10)).isoformat(), '--end', end.isoformat()]
    _, _, summary = comparison.scenario((read(*times), read(*times, '--dispatches'), snapshot))
    assert summary['restore_events']['deadline_reapprovals'] == 0
    assert summary['restore_events']['individual_accepted'] == 0
    restored = summary['lanes']['RESTORED']
    assert restored['first_dispatch_p95_s'] == 50 and restored['mean_busy_workers'] == pytest.approx(10/600)
    assert restored['small_files'] == restored['waiting_files'] == 1
    assert 'private-' not in json.dumps(summary)


def test_delivery_window_with_older_history(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Requires PostgreSQL read-only snapshots')
    source, wave, _, original = queued(session, 'scale')
    original.state = 'CANCELLED'
    end = main.utcnow() - timedelta(minutes=1)
    start = end - timedelta(minutes=10)

    def seed(table, **values):
        session.execute(table.insert().from_select(list(values), select(*values.values())))

    for first, last, stamp in [(100, 20099, start - timedelta(days=1)), (20100, 21099, start + timedelta(seconds=15))]:
        i = func.generate_series(first, last).column_valued('i')
        common = dict(source_id=literal(source.id), wave_id=literal(wave.id))
        done = dict(**common, size_bytes=literal(1024), state=literal('TRANSFERRED'),
                    transferred_at=literal(stamp))
        seed(main.ObjectRecord.__table__, **done, id=i, object_key=func.concat('private/', i),
             storage_class=literal('STANDARD'), delivery_integrity_status=literal('OCI_ACCEPTED'),
             delivery_integrity_verified_at=literal(stamp), delivery_integrity_checksum=literal('receipt'),
             delivery_integrity_algorithm=literal('SHA256'))
        seed(main.TransferQueueItem.__table__, **done, id=i, object_id=i,
             created_at=literal(stamp - timedelta(seconds=20)))
        seed(main.TransferLaneSegment.__table__, **common, queue_item_id=i, bytes_transferred=literal(1024),
             started_at=literal(stamp - timedelta(seconds=12)), completed_at=literal(stamp))
    session.execute(text('ANALYZE objects, transfer_queue_items, transfer_lane_segments'))
    session.commit()
    result = evidence.measure(session.bind, start, end)
    assert result['status'] == 'OBSERVED'
    assert result['lanes']['ORDINARY']['files'] == 1000
    assert result['lanes']['ORDINARY']['bytes'] == 1024000
    assert result['lanes']['ORDINARY']['p95_wait_s'] == 8
    intervals = evidence.measure_dispatches(session.bind, start, end)
    assert intervals['status'] == 'OBSERVED'
    active = intervals['lanes']['ORDINARY']
    assert active['first_dispatches'] == 1000 and active['p95_wait_s'] == 8
    assert active['busy_seconds'] == 12000 and active['mean_busy_workers'] == 20

    # Pending volume similar to the full 400 TB scenario, not a live pilot.
    _, backlog_wave, _, anchor = queued(session, 'backlog', source=source)
    anchor.state = 'CANCELLED'
    i = func.generate_series(21100, 29099).column_valued('i')
    common = dict(source_id=literal(source.id), wave_id=literal(backlog_wave.id),
                  size_bytes=literal(50_000_000_000))
    seed(main.ObjectRecord.__table__, **common, id=i, object_key=func.concat('private/', i),
         storage_class=literal('STANDARD'), state=literal('RESTORED'))
    seed(main.TransferQueueItem.__table__, **common, id=i, object_id=i, state=literal('READY'),
         available_at=literal(end), created_at=literal(start))
    session.execute(text('ANALYZE objects, transfer_queue_items, transfer_lane_segments'))
    session.commit()
    samples = []
    for _ in range(20):
        before = perf_counter()
        backlog = evidence.measure_backlog(session.bind, wave_id=backlog_wave.id)
        samples.append((perf_counter() - before) * 1000)
        assert backlog['status'] == 'OBSERVED' and backlog['pending_files'] == 8000
        waiting = backlog['lanes']['ORDINARY']['WAITING']
        assert waiting['bytes'] == 400_000_000_000_000
        assert waiting['max_age_s'] - waiting['p95_due_s'] == pytest.approx(600)
    print(f'First dispatch backlog, 20 reads of 8,000 files: P95 {sorted(samples)[18]:.2f} ms')

    # One consistent global snapshot across two waves and 21k historical rows.
    _, cold_wave, _, cold = queued(session, 'restored', restored=True)
    cold.state = 'CANCELLED'
    i = func.generate_series(29100, 51099).column_valued('i')
    common = dict(source_id=literal(cold_wave.source_id), wave_id=literal(cold_wave.id),
                  size_bytes=literal(1024))
    seed(main.ObjectRecord.__table__, **common, id=i, object_key=func.concat('private/', i),
         storage_class=literal('DEEP_ARCHIVE'), state=literal('RESTORED'),
         restore_requested_at=literal(start - timedelta(days=1)))
    seed(main.TransferQueueItem.__table__, **common, id=i, object_id=i, state=literal('READY'),
         available_at=literal(end), created_at=literal(start))
    session.execute(text('ANALYZE objects, transfer_queue_items, transfer_lane_segments'))
    session.commit()
    samples = []
    for _ in range(20):
        before = perf_counter()
        backlog = evidence.measure_backlog(session.bind)
        samples.append((perf_counter() - before) * 1000)
        assert backlog['status'] == 'OBSERVED' and backlog['pending_files'] == 30000
        assert backlog['lanes']['RESTORED']['WAITING']['files'] == 22000
        assert backlog['lanes']['ORDINARY']['WAITING']['bytes'] == 400_000_000_000_000
    print(f'Global backlog, 20 reads of 30,000 files: P95 {sorted(samples)[18]:.2f} ms')
