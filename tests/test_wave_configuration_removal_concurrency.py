"""Each retry is a fresh locked validation; only NOWAIT has a retryable code."""
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from sqlalchemy import func, select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session

from app import main as m, wave_configurations as config
from test_wave_configurations import inventory, dynamic, imported
from test_restored_transfer_priority import session


@pytest.mark.parametrize('change', ['unlock', 'activated', 'revision', 'wave', 'archived'])
def test_retry_after_real_source_contention_revalidates_all_deletion_guards(inventory, change):
    current, source, objects = inventory
    if current.bind.dialect.name != 'postgresql':
        pytest.skip('Real row-lock contract is PostgreSQL only')
    imported(current, source, objects[:5])
    run, item = dynamic(current, source)
    source_id, config_id, run_id = source.id, item.id, run.id
    current.commit()
    tasks_before = current.scalar(select(func.count(m.Task.id)))
    current.commit()
    with Session(current.bind) as requester:
        # Deliberately cache an eligible row before the contending transaction.
        stale = requester.get(m.WaveCreationConfiguration, config_id)
        assert stale.activated_at is None and stale.revision == 1
        config.lock_source(current, source_id)
        with pytest.raises(HTTPException) as error:
            config.remove(requester, source_id, config_id, 1)
        assert error.value.status_code == 409
        assert error.value.headers['X-Raijin-Error-Code'] == config.SOURCE_BUSY_CODE
        requester.rollback()  # The rejected HTTP request ends before any wait.
        assert current.scalar(select(func.count(m.Event.id)).where(m.Event.kind == 'WAVE_CONFIGURATION_REMOVED')) == 0
        if change == 'activated': item.activated_at = m.utcnow()
        elif change == 'revision': item.revision += 1
        elif change == 'wave':
            current.add(m.Wave(source_id=source_id, name='appeared-before-retry', pipeline_run_id=run_id,
                creation_configuration_id=config_id, max_bytes=10, restore_days=7, restore_tier='BULK', status='RESTORE_SCHEDULED'))
        elif change == 'archived': source.archived_at = m.utcnow()
        current.commit()
        if change == 'unlock':
            config.remove(requester, source_id, config_id, 1)
            requester.commit()
            assert requester.get(m.WaveCreationConfiguration, config_id) is None
            assert requester.scalar(select(func.count(m.Event.id)).where(m.Event.kind == 'WAVE_CONFIGURATION_REMOVED')) == 1
        else:
            with pytest.raises(HTTPException) as retry_error:
                config.remove(requester, source_id, config_id, 1)
            assert retry_error.value.status_code == 409
            assert not retry_error.value.headers or 'X-Raijin-Error-Code' not in retry_error.value.headers
            requester.rollback()
            assert requester.get(m.WaveCreationConfiguration, config_id) is not None
            assert requester.get(m.DynamicPipelineRun, run_id) is not None
            assert requester.scalar(select(func.count(m.Event.id)).where(m.Event.kind == 'WAVE_CONFIGURATION_REMOVED')) == 0
        assert requester.scalar(select(func.count(m.Task.id))) == tasks_before


@pytest.mark.parametrize('sqlstate', ['55P03', '40P01', '57014'])
def test_only_known_lock_not_available_sqlstate_is_marked_retryable(sqlstate):
    error = DBAPIError('test query', {}, Exception('test failure'))
    error.orig = SimpleNamespace(sqlstate=sqlstate)
    class BrokenSession:
        def scalar(self, _query): raise error
    if sqlstate == '55P03':
        with pytest.raises(HTTPException) as caught: config.lock_source(BrokenSession(), 34, nowait=True)
        assert caught.value.status_code == 409
        assert caught.value.headers == {'X-Raijin-Error-Code': config.SOURCE_BUSY_CODE}
    else:
        with pytest.raises(DBAPIError): config.lock_source(BrokenSession(), 34, nowait=True)
