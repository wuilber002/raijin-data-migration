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


@pytest.mark.skipif(os.getenv('RAIJIN_P0_LOAD') != '1', reason='opt-in million-row test')
def test_p0_million_inventory(inventory, monkeypatch):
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
        FROM generate_series(1, 1000000) AS i
    """), {'source': source.id})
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
    print(f'P0 planning: {time.monotonic()-start:.2f}s; max cycle: {max(timings):.2f}s; '
          f'reserve max: {max(timings[:-1]):.2f}s; final: {timings[-1]:.2f}s; '
          f'pytest peak RSS (Linux KiB): {getrusage(RUSAGE_SELF).ru_maxrss}')
    assert db.query(m.ObjectRecord).filter_by(wave_id=wave.id).count() == 10000
    assert db.query(m.ImportPipelineItem).count() == 10000
    assert not sequence.advance(db, run, m.runtime_settings(db))
