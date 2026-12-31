"""Opt-in load check; uses only the isolated local PostgreSQL test schema."""
import os
import time
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from app import express_import_sequence as sequence, main as m
from test_express_admission import observation, AT
from test_restored_transfer_priority import session
from test_wave_configurations import inventory


def test_p0_small_dispatch_pages(inventory, monkeypatch):
    from sqlalchemy import event, insert, update
    from test_express_priority import snapshot
    from app import real_worker as worker
    db, source, _ = inventory
    monkeypatch.setattr(m, 'utcnow', lambda: AT)
    monkeypatch.setattr(worker, 'utcnow', lambda: AT)
    monkeypatch.setattr(m.express_priority, 'ui_build', lambda: 'a' * 40)
    from express_test_window import set_slack
    point = snapshot(AT)
    set_slack(point['payload'], 7200)
    monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: point)
    settings = m.runtime_settings(db)
    settings.max_throughput_mbps = 0
    source.migration_project = m.MigrationProject(name='small')
    db.add(m.RuntimeLaneControlState(id=1, approved_workers=2, effective_worker_cap=2))
    keys = [f'small/{i:05d}' for i in range(2001)]
    db.execute(insert(m.ObjectRecord), [dict(source_id=source.id, object_key=key,
        size_bytes=64, etag='tag', storage_class='STANDARD', state='DISCOVERED') for key in keys])
    db.commit()
    data = m.PrioritizedWaveImport(content='\n'.join(f's3://{source.s3_bucket}/{key}' for key in keys),
        pipeline_priority=0, max_bytes=10**12, restore_days=3, restore_tier='BULK',
        transfer_release_policy='AS_OBJECTS_AVAILABLE')
    scope = m.preview_prioritized_wave_import(source.id, data, session=db)['express']['scope']
    run = m.express_import.reserve(db, source.id, data, actor_id=1, scope=scope)
    wave = sequence.advance(db, run, settings)
    assert wave
    wave.status = 'RESTORED'
    task = m.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state='RUNNING')
    db.add(task)
    obj = m.ObjectRecord
    db.execute(update(obj).where(obj.wave_id == wave.id).values(restored_at=AT, state='RESTORED'))
    db.execute(update(obj).where(obj.object_key == keys[0]).values(etag='changed'))
    db.commit()
    reads = []
    def count(_conn, _cursor, sql, *_args):
        if sql.lstrip().startswith('SELECT'):
            reads.append(sql[:40])
    start = time.monotonic()
    event.listen(db.bind, 'before_cursor_execute', count)
    try:
        for expected in (999, 999, 2, 0):
            assert m.enqueue_available_transfer_objects(db, wave, AT) == expected
            db.commit()
    finally:
        event.remove(db.bind, 'before_cursor_execute', count)
    print('P0 admission', db.bind.dialect.name, len(reads), 'reads', time.monotonic() - start, 'seconds')
    assert len(reads) < 80
    q = m.TransferQueueItem
    assert db.query(q).filter_by(wave_id=wave.id).count() == 2000
    assert not db.scalar(m.select(q.id).join(obj).where(obj.object_key == keys[0]))
    ordinary = m.Wave(source_id=source.id, name='ordinary', max_bytes=100, restore_days=3,
                      restore_tier='BULK', status='TRANSFER_DRAINING')
    db.add(ordinary)
    db.flush()
    regular = db.scalars(m.select(obj).where(obj.wave_id.is_(None))).first()
    regular.wave_id, regular.state, regular.storage_class = ordinary.id, 'RESTORED', 'STANDARD'
    regular.restored_at = AT
    db.flush()
    assert m.enqueue_available_transfer_objects(db, ordinary, AT) == 1
    db.commit()
    # Exercise the continuous contract, not the retired pilot grant. A
    # finishing wave keeps its preference only below expiry risk and P0.
    from datetime import timedelta
    from test_wave_completion_preference import point as finishing
    from test_restored_transfer_priority import queued
    finishing(db, ordinary)
    other, _, archive, urgent = queued(db, 'urgent', restored=True, expires=True)
    urgent.available_at = archive.restored_at = AT
    urgent.predicted_transfer_seconds = 120
    urgent.restore_expires_at = archive.restore_expires_at = AT + timedelta(minutes=10)
    db.commit()
    sources = {source.id, other.id}
    def winner():
        return m.select_global_transfer_lane_candidate(db, sources, AT, record_decision=False)
    assert winner().id == urgent.id
    assert not m.express_priority.candidate(db, {source.id}, AT, claim=True)
    db.rollback()
    urgent.restore_expires_at = archive.restore_expires_at = AT + timedelta(days=3)
    db.commit()
    assert winner().wave_id == wave.id
    first = worker.claim_continuous_transfer_batch(db, source, settings, task, max_items=1)
    assert len(first) == 1 and first[0].wave_id == wave.id
    db.commit()
    # A non-urgent temporary restore precedes ordinary completion work
    # globally. Once that peer leaves the lane, the local source can drain.
    assert winner().id == urgent.id
    sources.remove(other.id)
    assert winner().wave_id == ordinary.id
    second = worker.claim_continuous_transfer_batch(db, source, settings, task, max_items=1)
    assert len(second) == 1 and second[0].wave_id == ordinary.id


@pytest.mark.skipif(os.getenv('RAIJIN_P0_LOAD') != '1', reason='opt-in million-row test')
@pytest.mark.parametrize("count", [100_000, 1_000_000])
def test_p0_million_inventory(inventory, monkeypatch, count):
    db, source, objects = inventory
    if db.get_bind().dialect.name != 'postgresql':
        pytest.skip('PostgreSQL only')
    for obj in objects:
        obj.etag = 'tag'
    db.commit()
    db.execute(text("""
        INSERT INTO objects (source_id, object_key, destination_object_key, size_bytes,
            storage_class, state, etag, is_current_revision, metadata_json, tags_json,
            transfer_elapsed_seconds, planned_transfer_seconds, transfer_progress_bytes,
            transfer_rate_mbps, multipart_parts_json, audit_progress_bytes, audit_rate_mbps)
        SELECT :source, 'data/' || lpad(i::text, 7, '0'), '', 1024, 'DEEP_ARCHIVE',
            'DISCOVERED', 'tag', true, '{}', '{}', 0, 0, 0, 0, '{}', 0, 0
        FROM generate_series(1, :count) AS i
    """), {'source': source.id, 'count': count})
    db.execute(text('ANALYZE objects'))
    db.commit()
    monkeypatch.setattr(m, 'utcnow', lambda: AT)
    monkeypatch.setattr(m.express_priority, 'ui_build', lambda: 'a' * 40)
    monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: dict(payload=observation()))
    request = SimpleNamespace(state=SimpleNamespace(console_principal=dict(id=1, role=m.ConsoleRole.ADMIN)))
    payload = m.DynamicWaveCreate(restore_days=3, restore_tier='BULK', pipeline_priority=0,
        express_scope='SOURCE', approved_destination='target')
    start = time.monotonic()
    result = m.create_dynamic_waves(source.id, payload, db, request)
    timings = []
    for cycle in range(40):
        before = time.monotonic()
        run = db.get(m.DynamicPipelineRun, result['pipeline_run_id'])
        wave = sequence.advance(db, run, m.runtime_settings(db))
        db.commit()
        timings.append(time.monotonic() - before)
        if cycle < 39:
            assert wave is None
            db.expunge_all()
    assert wave is not None
    from resource import getrusage, RUSAGE_SELF
    print(f'P0 planning ({count}): {time.monotonic()-start:.2f}s; max cycle: {max(timings):.2f}s; '
          f'reserve max: {max(timings[:-1]):.2f}s; final: {timings[-1]:.2f}s; '
          f'pytest peak RSS (Linux KiB): {getrusage(RUSAGE_SELF).ru_maxrss}')
    assert db.query(m.ObjectRecord).filter_by(wave_id=wave.id).count() == 10000
    assert db.query(m.ImportPipelineItem).count() == 10000
    assert not sequence.advance(db, run, m.runtime_settings(db))
