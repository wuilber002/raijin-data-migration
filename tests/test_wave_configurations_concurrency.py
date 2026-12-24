"""Real row-lock races on local PostgreSQL, never cloud/production."""
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest
from fastapi import HTTPException
from sqlalchemy.orm import Session

from app import main as m, wave_configurations as config
from test_wave_configurations import inventory, dynamic, imported, edit_payload
from test_restored_transfer_priority import session


def test_materialization_waits_for_edit_and_uses_new_revision(inventory):
    current,source,_=inventory
    if current.bind.dialect.name!='postgresql':pytest.skip('Row-lock contract requires PostgreSQL')
    run,item=dynamic(current,source)
    ids=source.id,run.id,item.id
    current.commit()
    started=Event()
    def materialize():
        with Session(current.bind) as other:
            stale_run=other.get(m.DynamicPipelineRun,ids[1]);assert stale_run.target_max_bytes==10
            stale_config=config.configuration_for_run(other,stale_run)
            assert config.custom_wave_name(stale_config)==''
            started.set()
            waves=m.materialize_dynamic_pipeline_horizon(other,m.runtime_settings(other),stale_run)
            result=[(wave.max_bytes,wave.restore_days,wave.restore_tier,wave.transfer_release_policy,wave.name) for wave in waves]
            other.commit();return result
    config.edit(current,ids[0],ids[2],edit_payload(item,wave_name='Genesys'))
    with ThreadPoolExecutor(max_workers=1) as pool:
        future=pool.submit(materialize)
        try:
            assert started.wait(10)
            assert not future.done()
        finally:current.commit()
        waves=future.result(timeout=30)
    assert waves and all(values[:4]==(20,6,'STANDARD','AFTER_ALL_RESTORED') and '-genesys-' in values[4] for values in waves)


def test_deleted_queued_run_cannot_materialize_after_waiting_for_source_lock(inventory):
    current,source,objects=inventory
    if current.bind.dialect.name!='postgresql':pytest.skip('Row-lock contract requires PostgreSQL')
    first,a=imported(current,source,objects[:5]);run,item=dynamic(current,source)
    ids=source.id,run.id,item.id
    current.commit()
    started=Event();go=Event()
    def materialize():
        with Session(current.bind) as other:
            stale_run=other.get(m.DynamicPipelineRun,ids[1]);started.set()
            assert go.wait(10)
            result=m.materialize_dynamic_pipeline_horizon(other,m.runtime_settings(other),stale_run)
            other.commit();return result
    with ThreadPoolExecutor(max_workers=1) as pool:
        future=pool.submit(materialize)
        try:
            assert started.wait(10)
            config.remove(current,ids[0],ids[2],item.revision)
            go.set()
        finally:current.commit();go.set()
        assert future.result(timeout=30)==[]


def test_api_edit_rejects_busy_source_instead_of_waiting_for_large_materialization(inventory):
    current,source,_=inventory
    if current.bind.dialect.name!='postgresql':pytest.skip('Row-lock contract requires PostgreSQL')
    run,item=dynamic(current,source)
    config.lock_source(current,source.id)
    with Session(current.bind) as other:
        with pytest.raises(HTTPException) as error:config.edit(other,source.id,item.id,edit_payload(item))
        assert error.value.status_code==409 and 'try again' in error.value.detail
        other.rollback()
    current.rollback()
