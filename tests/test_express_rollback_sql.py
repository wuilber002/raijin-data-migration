"""Read-only operational evidence for a specific incremental batch."""
from contextlib import closing
from pathlib import Path

import pytest
from sqlalchemy import select

from app import incremental_pipeline, main
from test_incremental_pipeline import inventory, listed_batch, listing, page, scope, session


def test_rollback_inspection_distinguishes_missing_batches_from_preserved_work(listing):
    db, _, _, _ = listing
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('Operator query uses psql and PostgreSQL')
    source = Path('scripts/inspect-express-rollback.sql').read_text()
    script = source.split('BEGIN', 1)[1].split('\\else', 1)[0]
    script = 'BEGIN' + script

    with closing(db.bind.raw_connection()) as raw, raw.driver_connection.cursor() as cursor:
        def read(job_id):
            cursor.execute(script.replace(":'job_id'", str(int(job_id))))
            while cursor.description is None:
                assert cursor.nextset()
            row = dict(zip((column.name for column in cursor.description), cursor.fetchone()))
            assert cursor.nextset() and cursor.statusmessage == 'COMMIT'
            return row

        missing = read(98765)
        assert missing['requested_job_id'] == 98765 and missing['job_id'] is None
        assert missing['queue'] is None and missing['aws_restore_evidence'] is None
        listed_batch(listing, 'rollback-inspection', page('approved/one'))
        job_id = db.scalar(select(incremental_pipeline.batches.c.job_id))
        wave = db.scalars(select(main.Wave)).one()
        obj = db.scalars(select(main.ObjectRecord).where(main.ObjectRecord.wave_id == wave.id)).one()
        obj.multipart_upload_id = 'not-in-output'
        db.add(main.TransferQueueItem(source_id=obj.source_id, wave_id=wave.id, object_id=obj.id,
                                      size_bytes=obj.size_bytes, state='MULTIPART_RESUME', attempts=1))
        db.commit()
        row = read(job_id)
        assert not row['truncated'] and row['waves'] == 1 and row['non_p0_waves'] == 0
        assert row['aws_restore_evidence'] is False
        assert row['queue']['MULTIPART_RESUME'] == dict(
            items=1, bytes=obj.size_bytes, attempts=1, checkpoints=1, transfer_stamps=0)
        assert 'not-in-output' not in repr(row) and 'approved/one' not in repr(row)
        db.add(main.RestoreAttempt(wave_id=wave.id, aws_region='us-east-1'))
        db.commit()
        assert read(job_id)['aws_restore_evidence'] is True
        db.execute(incremental_pipeline.batch_runs.insert(), [
            dict(job_id=job_id, run_id=offset, priority=0) for offset in range(10000, 10513)
        ])
        db.commit()
        limited = read(job_id)
        assert limited['truncated']
        assert limited['queue'] is limited['waves'] is limited['aws_restore_evidence'] is None
