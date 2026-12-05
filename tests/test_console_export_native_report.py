"""Real signed jobs/artifacts from COW rows, not a JSON report or HTTP mock."""
import csv
import io
import json
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import delete, select

from app import console_export_native_report as adapter, console_export_report_snapshot as frozen
from app import console_export_jobs as jobs, console_export_inputs as inputs, console_export_store as files
from app import console_read_models as rm
from test_console_export_report_snapshot import captured, native, pricing_postgres, unit, AT

KEY = 'a'*64
GENERATION = 'd'*32


@pytest.fixture
def export(captured, tmp_path, monkeypatch):
    jobs.metadata.create_all(captured.engine)
    monkeypatch.setattr(jobs, 'now', lambda: AT)
    with captured.engine.begin() as connection:
        row = jobs.request(connection, tenant='logical-owner', owner=7, kind='source-report', scope=11,
            request_key=uuid4().hex, byte_limit=4*1024**2, retention_seconds=3600)
        lease = jobs.claim(connection, row['job_id'])
    with unit(captured) as (connection, current, budget):
        frozen.start(connection, current, row['job_id'], 11, budget, input_limit=16*1024**2, tenant_id='logical-owner')
    for _ in range(100):
        with unit(captured) as (connection, current, budget):
            frame = frozen.advance(connection, current, row['job_id'], budget, limit=1)
            if frame['state'] == 'SEALED':
                break
    else:
        pytest.fail('COW inputs did not seal')
    with captured.engine.begin() as connection:
        lease = adapter.bind(connection, lease)
        rows = [json.loads(raw) for raw in connection.scalars(select(frozen.rows.c.body)
            .where(frozen.rows.c.input_id == row['job_id']).order_by(frozen.rows.c.ordinal))]
    output = io.StringIO(newline='')
    writer = csv.writer(output)
    writer.writerow(('source', 'wave_id', 'wave_name', 'status', 'objects', 'bytes', 'transferred_objects',
        'transferred_bytes', 'failed_objects', 'restore_requested_at', 'first_available_at', 'all_available_at',
        'restore_elapsed_seconds', 'predicted_transfer_service_seconds', 'transfer_calendar_elapsed_seconds', 'transfer_forecast_basis'))
    writer.writerows(rows)
    store = files.Store(tmp_path/'native-artifacts')
    store.initialize()
    store.create_job(row['job_id'])
    return SimpleNamespace(engine=captured.engine, backend=captured.backend, lease=lease, job=row,
        expected=output.getvalue().encode('utf-8'), store=store)


def state(export):
    with export.engine.connect() as connection:
        return jobs.get(connection, export.job['job_id'], tenant='logical-owner', owner=7)


def complete(export, *, entities=100):
    for _ in range(30):
        row = state(export)
        with unit(export) as (connection, _current, budget):
            if adapter.verifier(row['job_id'])(connection, row['point'], row['checkpoint'], complete=True):
                ready = jobs.finish(connection, export.lease, verifier=adapter.verifier(row['job_id']),
                    signing_key=KEY, signing_generation=GENERATION)
                break
        with unit(export, entities=entities) as (connection, _current, budget):
            export.lease = adapter.plan(connection, export.lease, budget)
        with unit(export, entities=entities) as (connection, _current, budget):
            export.lease = adapter.commit(connection, export.lease, export.store, budget)
    else:
        pytest.fail('Signed native report did not converge')
    result = b''.join(jobs.output(export.engine, export.store, ready, signing_key=KEY, signing_generation=GENERATION))
    return ready, result


@pytest.mark.parametrize('entities', [1, 100])
def test_real_manifest_and_csv_equal_legacy_format_with_small_or_large_units(export, entities):
    ready, output = complete(export, entities=entities)
    assert output == export.expected and output.endswith(b'\r\n')
    assert ready['point']['rows'] == 2 and ready['point']['root_version'] == 17
    assert ready['point']['tenant_id'] == 'logical-owner'
    assert ready['checkpoint']['v'] == 2 and ready['size_bytes'] == len(output)
    assert ready['next_part'] == (3 if entities == 1 else 1)


def test_planned_range_replays_exactly_even_with_larger_later_budget(export):
    with unit(export, entities=1) as (connection, _current, budget):
        export.lease = adapter.plan(connection, export.lease, budget)
        intent = jobs._intent(connection, export.job['job_id'], 0)
        assert json.loads(intent['checkpoint_json'])['row'] == 0
    with unit(export, entities=100) as (connection, _current, budget):
        export.lease = adapter.commit(connection, export.lease, export.store, budget)
    assert state(export)['checkpoint']['row'] == 0
    assert complete(export)[1] == export.expected


def test_smaller_replay_budget_cannot_publish_a_partial_planned_part(export):
    with unit(export, entities=100) as (connection, _current, budget):
        export.lease = adapter.plan(connection, export.lease, budget)
    before = state(export)
    with unit(export, entities=1) as (connection, _current, budget):
        with pytest.raises(inputs.Deferred):
            adapter.commit(connection, export.lease, export.store, budget)
    assert state(export) == before
    assert complete(export)[1] == export.expected


def test_native_artifact_does_not_revisit_domain_or_whole_report_after_root_switch(export, monkeypatch):
    with export.engine.begin() as connection:
        connection.execute(rm.control.update().values(tenant_id='replacement', generation='f'*32))
        connection.execute(delete(rm.ledger))
        connection.execute(delete(rm.cells))
        connection.execute(delete(rm.facts.facts))
    def forbidden(*_args, **_kwargs):
        pytest.fail('Native artifact revisited the whole JSON input')
    for name in ('capture_source_report', 'advance', 'point', '_frame'):
        monkeypatch.setattr(inputs, name, forbidden)
    assert complete(export, entities=1)[1] == export.expected


def test_declared_end_counter_without_native_chain_cannot_certify_completion(export):
    with export.engine.connect() as connection:
        row = jobs._get(connection, export.job['job_id'])
        forged = dict(v=2, row=2, header=True, last_wave_id=47, input_chain='a'*64)
        assert not adapter.verifier(row['job_id'])(connection, row['point'], forged, complete=True)


def test_mismatched_point_is_rejected_before_building_bytes(export):
    with export.engine.connect() as connection:
        row = jobs._get(connection, export.job['job_id'])
        bad = dict(row['point'], root_version=18)
        assert not adapter.verifier(row['job_id'])(connection, bad, {}, complete=False)
