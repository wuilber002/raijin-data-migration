"""Native inputs cannot be changed after seal or erased before job fencing."""
import pytest
from sqlalchemy import delete, select, text
from sqlalchemy.exc import DBAPIError

from app import console_export_report_integrity as integrity, console_export_report_snapshot as frozen
from app import console_export_jobs as jobs, console_export_resources as resources, console_export_lifecycle as lifecycle
from test_console_export_report_snapshot import captured, native, pricing_postgres, start, finish, frame, unit, IDENTITY


@pytest.fixture
def protected(captured):
    for module in (jobs, resources, lifecycle):
        module.metadata.create_all(captured.engine)
    with captured.engine.begin() as connection:
        assert integrity.install(connection)
        assert integrity.ready(connection)
    return captured


def test_guards_allow_cow_pipeline_but_protect_sealed_metadata_rows_and_retained_inputs(protected):
    start(protected)
    finish(protected)
    before = frame(protected)
    with protected.engine.begin() as connection:
        for operation in (
            frozen.frames.update().values(source_json='{}'),
            frozen.frames.update().values(state='CAPTURING'),
            frozen.frames.update().values(state='RETIRING'),
            frozen.rows.update().values(body='[]'),
            delete(frozen.rows), delete(frozen.waves), delete(frozen.frames), delete(frozen.control),
        ):
            with pytest.raises(DBAPIError):
                with connection.begin_nested(): connection.execute(operation)
        assert integrity.ready(connection)
    assert frame(protected) == before


def test_control_cannot_abandon_an_active_capture(protected):
    start(protected)
    with protected.engine.begin() as connection:
        with pytest.raises(DBAPIError):
            with connection.begin_nested():
                connection.execute(frozen.control.update().values(input_id=None))
    with unit(protected) as (connection, current, budget):
        assert frozen.abort(connection, current, IDENTITY, budget, reason='EXPORT_REPORT_JOB_CANCELLED')['state'] == 'ABORTED'


@pytest.mark.parametrize('change', ['disabled', 'custom'])
def test_readiness_and_reinstall_preserve_disabled_custom_or_partial_guards(protected, change):
    table = frozen.rows
    name = table.name+'_update_guard'
    with protected.engine.begin() as connection:
        if protected.backend == 'postgresql':
            if change == 'disabled':
                connection.execute(text(f'ALTER TABLE {table.name} DISABLE TRIGGER {name}'))
            else:
                connection.execute(text(f"CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $fn$BEGIN RETURN NEW; END$fn$"))
        else:
            connection.execute(text(f'DROP TRIGGER {name}'))
            if change == 'custom':
                connection.execute(text(f'CREATE TRIGGER {name} BEFORE UPDATE ON {table.name} BEGIN SELECT 1; END'))
        original = integrity._existing(connection)
        assert not integrity.ready(connection)
        assert not integrity.install(connection)
        assert integrity._existing(connection) == original


def test_empty_schema_install_never_starts_capture_or_creates_job(protected):
    with protected.engine.begin() as connection:
        assert integrity.install(connection)
        assert list(connection.execute(select(frozen.control))) == []
        assert list(connection.execute(select(frozen.frames))) == []
        assert list(connection.execute(select(jobs.jobs))) == []
        assert list(connection.execute(select(resources.control))) == []
