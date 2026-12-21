"""Recovery of a rejected CreateJob after pause/resume changed the wave status."""
import json

import pytest
from fastapi import HTTPException
from sqlalchemy import create_engine, select

from app import main as m, restore_submission_state as store
from test_wave_reprocess_bounded import seed
from test_cost_pricing_reads_postgres import pricing_postgres


def prepare(engine, count=2):
    factory, wid, rid = seed(engine, count)
    with factory.begin() as s:
        wave = s.get(m.Wave, wid)
        wave.status = 'TRANSFER_DRAINING'
        wave.planner_mode = 'DYNAMIC'
        wave.planned_restore_at = m.utcnow()
        s.get(m.DynamicPipelineRun, rid).scheduled_restores = True
        s.get(m.DynamicPipelineRun, rid).status = 'SCHEDULED'
        task = m.Task(wave_id=wid, kind='SUBMIT_BATCH_RESTORE', state='FAILED', attempts=1,
            error='Restore submission failed at S3 Batch job creation: ClientError (HTTP 403 AccessDenied CreateJob): iam:PassRole')
        attempt = m.RestoreAttempt(wave_id=wid, aws_region='us-east-1', expected_objects=count,
                                   manifest_key='manifest', manifest_etag='etag')
        s.add_all([task, attempt])
        s.flush()
        for obj in s.scalars(select(m.ObjectRecord).where(m.ObjectRecord.state != 'TRANSFERRED')):
            obj.state = 'WAVE_ASSIGNED'
            s.add(m.RestoreObjectResult(attempt_id=attempt.id, object_id=obj.id))
        family = dict(phase='MANIFEST_READY', applied_cursor=0, attempt_id=attempt.id, objects=count)
        s.execute(store.preparations.insert().values(task_id=task.id, wave_id=wid, protocol=1,
            context_json='{}', progress_json=json.dumps(dict(phase='SUBMIT', families={'INTELLIGENT_TIERING': family})),
            updated_at=m.utcnow()))
    return factory, wid, attempt.id


@pytest.mark.parametrize('backend', ['sqlite', 'pricing_postgres'])
def test_recovery_after_resume(request, backend):
    engine = create_engine('sqlite://') if backend == 'sqlite' else request.getfixturevalue(backend)
    factory, wid, aid = prepare(engine, 693)
    with factory() as s:
        preview = m.reprocess_preview(wid, s)
        assert preview['requires_approval'] and preview['rejected_attempt_id'] == aid
        assert (preview['affected_objects'], preview['affected_bytes']) == (693, 6930)
        for payload in (None, m.WaveReprocessRequest(approve_new_restore=True),
                        m.WaveReprocessRequest(rejected_attempt_id=aid)):
            with pytest.raises(HTTPException) as exc:
                m.reprocess_wave(wid, payload, s)
            assert exc.value.status_code == 409
        approved = m.WaveReprocessRequest(approve_new_restore=True, rejected_attempt_id=aid)
        assert m.reprocess_wave(wid, approved, s)['affected_objects'] == 693
        assert s.get(m.Wave, wid).status == 'RESTORE_SCHEDULED'
        assert s.scalar(select(m.ObjectRecord.state).where(m.ObjectRecord.object_key == 'completed')) == 'TRANSFERRED'
        assert s.get(m.RestoreAttempt, aid).job_id is None
        assert s.scalars(select(m.Task.state)).all() == ['FAILED']
        with pytest.raises(HTTPException) as exc:
            m.reprocess_wave(wid, approved, s)
        assert exc.value.status_code == 409
        settings = m.runtime_settings(s)
        # SQLite round-trips the schedule without timezone information.
        now = m.utcnow().replace(tzinfo=None) if backend == 'sqlite' else m.utcnow()
        assert m.release_dynamic_restore_horizon(s, settings, now=now) == 1
        assert m.release_dynamic_restore_horizon(s, settings, now=now) == 0
        queued = s.scalars(select(m.Task).where(m.Task.state == 'READY')).one()
        assert queued.wave_id == wid and queued.kind == 'SUBMIT_BATCH_RESTORE'


@pytest.mark.parametrize('case', ['accepted','timeout','poll','changed','missing','import','newer','running','lease'])
def test_reject_stale_or_ambiguous_attempt(case):
    factory, wid, aid = prepare(create_engine('sqlite://'))
    with factory.begin() as s:
        assert m.reprocess_preview(wid, s)['rejected_attempt_id'] == aid
        if case == 'accepted':
            s.get(m.RestoreAttempt, aid).job_id = 'already-paid'
        elif case == 'timeout':
            s.scalar(select(m.Task)).error = 'CreateJob timeout'
        elif case == 'poll':
            s.add(m.Task(wave_id=wid, kind='POLL_RESTORE', state='READY'))
        elif case == 'changed':
            s.scalar(select(m.RestoreObjectResult)).object_id = s.scalar(select(m.ObjectRecord.id)
                .where(m.ObjectRecord.state == 'TRANSFERRED'))
        elif case == 'missing':
            s.execute(store.preparations.delete())
        elif case == 'import':
            s.scalar(select(m.DynamicPipelineRun)).planner_version = m.IMPORT_PIPELINE_PLANNER_VERSION
        elif case == 'newer':
            s.add(m.Task(wave_id=wid, kind='SUBMIT_BATCH_RESTORE', state='CANCELLED'))
        elif case == 'lease':
            obj = s.scalar(select(m.ObjectRecord).where(m.ObjectRecord.state == 'WAVE_ASSIGNED'))
            s.add(m.TransferQueueItem(wave_id=wid, source_id=obj.source_id, object_id=obj.id,
                size_bytes=obj.size_bytes, state='LEASED', lease_token='busy'))
        else:
            s.add(m.Task(wave_id=wid, kind='TRANSFER_CONTINUOUS', state='RUNNING'))
    with factory() as s:
        with pytest.raises(HTTPException) as exc:
            m.reprocess_wave(wid, m.WaveReprocessRequest(approve_new_restore=True, rejected_attempt_id=aid), s)
        assert exc.value.status_code == 409
        assert s.get(m.Wave, wid).status == 'TRANSFER_DRAINING'
