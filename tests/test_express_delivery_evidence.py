"""PostgreSQL-only receipt evidence, no cloud or production credentials."""
from datetime import timedelta
import json
import sys

import pytest
from sqlalchemy import event, func, literal, select, text

from app import express_delivery_evidence as evidence, express_priority, incremental_pipeline, main
from test_express_priority import prepare
from test_restored_transfer_priority import queued, session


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
        record.delivery_integrity_checksum = 'private-receipt'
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


def test_delivery_window_with_older_history(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Requires PostgreSQL read-only snapshots')
    source, wave, _, _ = queued(session, 'scale')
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
