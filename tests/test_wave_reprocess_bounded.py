"""Large reprocess and failure evidence, with no AWS or OCI calls."""
import json
import os
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from sqlalchemy import event, func, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

from app import main, console_read_models as rm
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models_integration import fixture
from test_console_read_models import settle
from test_operational_contract import _align_test_source


def seed(engine, number):
    main.Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory.begin() as session:
        source = main.Source(name='large-reprocess', s3_bucket='local', aws_region='us-east-1', destination_bucket='local')
        _align_test_source(source)
        source.aws_connection.id = 2  # pricing_postgres owns connection 1.
        session.add(source); session.flush()
        run = main.DynamicPipelineRun(source_id=source.id, status='NEEDS_ATTENTION')
        session.add(run); session.flush()
        wave = main.Wave(source_id=source.id, pipeline_run_id=run.id, name='bounded', status='FAILED',
            max_bytes=100, restore_days=3, restore_tier='BULK')
        session.add(wave); session.flush()
        sid, wid, rid = source.id, wave.id, run.id
        for offset in range(0, number, 1000):
            session.execute(main.ObjectRecord.__table__.insert(), [dict(source_id=sid, wave_id=wid,
                object_key=f'object-{i}', size_bytes=10,
                state=main.ObjectState.FAILED if i == 0 else main.ObjectState.WAVE_ASSIGNED)
                for i in range(offset, min(offset+1000, number))])
        session.execute(main.ObjectRecord.__table__.insert(), dict(source_id=sid, wave_id=wid,
            object_key='completed', size_bytes=77, state=main.ObjectState.TRANSFERRED))
    return factory, wid, rid


def test_postgres_more_than_65535_objects_uses_bounded_parameters(pricing_postgres, capfd):
    engine = pricing_postgres
    count = int(os.getenv('RAIJIN_TEST_REPROCESS_OBJECTS', '66000'))
    assert 65536 <= count <= 300000
    factory, wid, rid = seed(engine, count)
    maximum = 0
    pages = 0
    def track(_c, _cursor, sql, params, _context, many):
        nonlocal maximum, pages
        if sql.lstrip().lower().startswith('update objects '):
            pages += 1
            maximum = max(maximum, len(params))
    event.listen(engine, 'before_cursor_execute', track)
    try:
        with factory() as session:
            result = main.reprocess_wave(wid, None, session)
            assert result['affected_objects'] == count
            assert result['affected_bytes'] == count * 10
            assert session.get(main.DynamicPipelineRun, rid).status == 'SCHEDULED'
            assert session.scalar(select(func.count()).select_from(main.ObjectRecord).where(
                main.ObjectRecord.wave_id == wid, main.ObjectRecord.state == 'TRANSFERRED')) == 1
    finally:
        event.remove(engine, 'before_cursor_execute', track)
    assert pages == (count + 499) // 500
    assert maximum < 600
    output = capfd.readouterr().out
    records = [json.loads(line.split(' ', 1)[1]) for line in output.splitlines()
               if line.startswith('WAVE_REPROCESS_DIAGNOSTIC ')]
    assert len(records) == 1
    assert records[0]['outcome'] == 'COMMITTED' and records[0]['objects'] == count
    assert records[0]['pages'] == pages


def test_failure_after_first_page_rolls_back_and_does_not_log_sql(pricing_postgres, capfd):
    engine = pricing_postgres
    factory, wid, rid = seed(engine, 1200)
    count = 0
    def fail(_c, _cursor, sql, params, _context, many):
        nonlocal count
        if sql.lstrip().lower().startswith('update objects '):
            count += 1
            if count == 2:
                raise OperationalError('secret sql', {'secret': 'sensitive'}, Exception('sensitive'))
    event.listen(engine, 'before_cursor_execute', fail)
    try:
        with factory() as session:
            with pytest.raises(HTTPException) as error:
                main.reprocess_wave(wid, None, session,
                    SimpleNamespace(state=SimpleNamespace(raijin_request_id='a'*32)))
            assert error.value.status_code == 503
            assert 'sensitive' not in str(error.value.detail)
    finally:
        event.remove(engine, 'before_cursor_execute', fail)
    output = capfd.readouterr().out
    records = [json.loads(line.split(' ', 1)[1]) for line in output.splitlines()
               if line.startswith('WAVE_REPROCESS_DIAGNOSTIC ')]
    assert records[-1]['outcome'] == 'ROLLED_BACK' and records[-1]['pages'] == 1
    assert records[-1]['request_id'] == 'a'*32
    assert 'sensitive' not in output and 'secret sql' not in output
    with factory() as session:
        assert session.get(main.Wave, wid).status == 'FAILED'
        assert session.get(main.DynamicPipelineRun, rid).status == 'NEEDS_ATTENTION'
        assert session.scalar(select(main.ObjectRecord.state).where(main.ObjectRecord.wave_id == wid,
            main.ObjectRecord.object_key == 'object-0')) == main.ObjectState.FAILED
        assert session.scalar(select(func.count()).select_from(main.Event).where(
            main.Event.wave_id == wid, main.Event.kind == 'WAVE_REPROCESS_APPROVED')) == 0


def test_bounded_bulk_updates_remain_visible_to_capture_triggers(fixture):
    engine, factory, _project, source = fixture
    with factory.begin() as session:
        _align_test_source(session.get(main.Source, source))
        wave = main.Wave(source_id=source, name='capture-bounded', status='FAILED',
            max_bytes=100, restore_days=3, restore_tier='BULK')
        session.add(wave); session.flush()
        obj = main.ObjectRecord(source_id=source, wave_id=wave.id, object_key='capture-target',
            size_bytes=5, state=main.ObjectState.FAILED)
        session.add(obj); session.flush()
        wid, oid = wave.id, obj.id
    settle(engine)
    with factory() as session:
        assert main.reprocess_wave(wid, None, session)['affected_objects'] == 1
    with engine.connect() as connection:
        assert connection.execute(select(rm.changes.c.entity_id).where(
            rm.changes.c.entity_type == 'objects', rm.changes.c.entity_id == oid)).first()


def test_unknown_commit_outcome_requires_state_check(fixture, monkeypatch, capfd):
    engine, factory, _project, source = fixture
    with factory.begin() as session:
        _align_test_source(session.get(main.Source, source))
        wave = main.Wave(source_id=source, name='unknown-commit', status='FAILED',
            max_bytes=100, restore_days=3, restore_tier='BULK')
        session.add(wave); session.flush()
        session.add(main.ObjectRecord(source_id=source, wave_id=wave.id, object_key='unknown-commit-object',
            size_bytes=5, state=main.ObjectState.FAILED))
        wid = wave.id
    with factory() as session:
        commit = session.commit
        def lost_acknowledgement():
            commit()
            raise OperationalError('private SQL', {}, Exception('connection lost'))
        monkeypatch.setattr(session, 'commit', lost_acknowledgement)
        with pytest.raises(HTTPException) as error:
            main.reprocess_wave(wid, None, session)
        assert error.value.status_code == 503
        assert 'não foi possível confirmar' in error.value.detail['message'].lower()
        assert 'private SQL' not in str(error.value.detail)
    assert '"outcome":"COMMIT_UNKNOWN"' in capfd.readouterr().out
    with factory() as session:
        assert session.get(main.Wave, wid).status == 'READY_FOR_RESTORE'
