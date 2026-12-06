"""Native published-Root inputs, not a synthetic verifier accepting any bytes."""
import asyncio
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import csv
import hashlib
import io
import json
import time
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi.encoders import jsonable_encoder
from sqlalchemy import create_engine, delete, event, select, text, update
from sqlalchemy.exc import IntegrityError, DBAPIError

from app import (console_export_inputs as inputs, console_export_jobs as jobs,
    console_export_source_report as report, console_export_store as files,
    console_read_models as rm)
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models_integration import fixture
from test_console_read_models import settle

AT = datetime(2026, 12, 5, 18, tzinfo=timezone.utc)
KEY = 'b'*64
KEY_GENERATION = 'c'*32


def payload(rows=3):
    return dict(source=dict(id=11, name='Fonte,"ação"\r\n測試😀'), generated_at=AT.isoformat(), waves=[dict(
        wave_id=index+31, wave_name=f'wave-{index},"test"\n', status='TRANSFERRING', objects=9007199254740993,
        bytes=2**63-1, transferred_objects=index, transferred_bytes=10000, failed_objects=0,
        restore=dict(requested_at='2026-12-01T11:30:00-03:00', first_available_at=None,
            last_available_at='2026-12-02T15:30:00.123456Z', restore_elapsed_seconds=None if index%2 else 50),
        predicted_transfer_service_seconds=100, transfer_calendar_elapsed_seconds=None if index%2 else 17,
        transfer_forecast_basis='EXCLUSIVE_LANE_SERVICE', unused_extra='escaped \\ " 😀') for index in range(rows)])


def legacy_csv(value):
    output = io.StringIO(newline='')
    writer = csv.writer(output)
    writer.writerow(report.HEADER)
    for wave in value['waves']:
        timing = wave['restore']
        dates = [str(report.timestamp(timing[key])) if timing[key] else '' for key in report.TIMES]
        writer.writerow([value['source']['name'], wave['wave_id'], wave['wave_name'], wave['status'],
            wave['objects'], wave['bytes'], wave['transferred_objects'], wave['transferred_bytes'], wave['failed_objects'],
            *dates, timing['restore_elapsed_seconds'], wave['predicted_transfer_service_seconds'],
            wave['transfer_calendar_elapsed_seconds'], wave['transfer_forecast_basis']])
    return output.getvalue().encode('utf-8')


@pytest.fixture(params=['sqlite', 'postgresql'])
def native(request, tmp_path, monkeypatch):
    engine = create_engine('sqlite+pysqlite:///:memory:') if request.param == 'sqlite' else request.getfixturevalue('pricing_postgres')
    jobs.metadata.create_all(engine)
    rm.metadata.create_all(engine)
    monkeypatch.setattr(jobs, 'now', lambda: AT)
    store = files.Store(tmp_path/'exports'); store.initialize()
    with engine.begin() as connection:
        assert inputs.install(connection)
        connection.execute(rm.control.insert().values(id=1, tenant_id='root-namespace', capture_enabled=True,
            baseline_complete=True, generation='d'*32, version=17, state='SHADOW', updated_at=AT, consecutive_failures=0))
        current = rm.state(connection)
        value = payload()
        rm._store(connection, current, 'ui/source-report', 11, 17, value, computed_at=AT-timedelta(hours=1))
        job = jobs.request(connection, tenant='installation', owner=7, kind='source-report', scope=11,
            request_key=uuid4().hex, byte_limit=2**24, retention_seconds=3600)
        lease = jobs.claim(connection, job['job_id'])
    store.create_job(job['job_id'])
    yield SimpleNamespace(engine=engine, store=store, job=job, lease=lease, current=current, payload=value, backend=request.param)
    if request.param == 'sqlite':
        engine.dispose()


@contextmanager
def unit(native, *, entities=200, size=inputs.MAX_UNIT_BYTES):
    with rm.projection_transaction(native.engine) as connection:
        deadline = time.monotonic()+10
        connection.info['console_projection_budget'] = (connection.get_transaction(), deadline)
        budget = inputs.Budget(entities, size, deadline)
        yield connection, budget
        assert budget.used_entities <= budget.entities and budget.used_bytes <= budget.bytes


def capture(native):
    with unit(native) as (connection, budget):
        return inputs.capture_source_report(connection, native.lease, native.current, budget)


def sealed(native, *, entities=100):
    capture(native)
    for _ in range(10000):
        with unit(native, entities=entities) as (connection, budget):
            result = inputs.advance(connection, native.lease, budget)
            if result['state'] == 'READY':
                return inputs.point(connection, native.job['job_id'])
    pytest.fail('Native input did not converge')


def bind(native, **kwargs):
    point = sealed(native, **kwargs)
    with native.engine.begin() as connection:
        native.lease = jobs.bind_point(connection, native.lease, point, verifier=report.verifier(native.job['job_id']))
    return point


def downloaded(native, *, entities=200):
    for _ in range(10000):
        with unit(native, entities=entities) as (connection, budget):
            row = jobs.get(connection, native.job['job_id'], tenant='installation', owner=7)
            if report.verifier(native.job['job_id'])(connection, row['point'], row['checkpoint'], complete=True):
                ready = jobs.finish(connection, native.lease, verifier=report.verifier(native.job['job_id']),
                    signing_key=KEY, signing_generation=KEY_GENERATION)
                break
            native.lease = report.plan(connection, native.lease, budget)
        with unit(native) as (connection, budget):
            native.lease = report.commit(connection, native.lease, native.store, budget)
    else:
        pytest.fail('Native report did not converge')
    return b''.join(jobs.output(native.engine, native.store, ready, signing_key=KEY, signing_generation=KEY_GENERATION))


def test_native_point_freezes_root_not_later_publication_or_job_request_time(native):
    before = capture(native)
    with native.engine.begin() as connection:
        newer = payload(1); newer['source']['name'] = 'changed later'
        rm._store(connection, native.current, 'ui/source-report', 11, 17, newer, computed_at=AT)
    assert capture(native) == before
    with native.engine.begin() as connection:
        connection.execute(delete(rm.snapshots))
        connection.execute(update(rm.control).values(tenant_id='rebuilt-namespace', generation='e'*32, version=1))
    point = bind(native)
    assert point['tenant_id'] == 'installation' and point['root_namespace'] == 'root-namespace'
    assert point['root_generation'] == 'd'*32 and point['root_version'] == 17
    assert point['sampled_at'] == (AT-timedelta(hours=1)).isoformat()
    assert downloaded(native) == legacy_csv(native.payload)


def test_native_adapter_is_domain_free_and_matches_minimal_crlf_and_integer_precision(native):
    queries = []
    def record(_c, _cur, statement, *_args):
        queries.append(' '.join(statement.lower().split()))
    event.listen(native.engine, 'before_cursor_execute', record)
    try:
        bind(native)
        body = downloaded(native, entities=2)
    finally:
        event.remove(native.engine, 'before_cursor_execute', record)
    assert body == legacy_csv(native.payload)
    assert b'9007199254740993' in body and b'9223372036854775807' in body
    assert b'2026-12-01 14:30:00+00:00' in body
    assert not any(__import__('re').search(r'\b(?:from|join) (?:objects|sources|waves|tasks|events|transfer_queue_items)\b', sql) for sql in queries)
    copies = [sql for sql in queries if sql.startswith('insert into console_export_inputs ') and 'select' in sql]
    assert len(copies) == 1


def test_one_entity_units_resume_normalization_indexing_and_seal_without_skips(native):
    with native.engine.begin() as connection:
        value = payload(2)
        # The normalizer preserves Unicode rather than expanding it as ASCII
        # escapes. Keep the intended >10-part fixture large in that encoding.
        value['unused_large_text'] = 'α😀"\n'*20000
        rm._store(connection, native.current, 'ui/source-report', 11, 17, value, computed_at=AT)
    point = bind(native, entities=1)
    assert point['rows'] == 2
    with native.engine.connect() as connection:
        frame = inputs._frame(connection, native.job['job_id'])
        assert frame['verified_parts'] > 10
        assert connection.scalar(select(inputs.frames.c.raw_body)) is None
        assert frame['verified_chain'] == frame['chain']
        assert frame['node_count'] == connection.scalar(select(__import__('sqlalchemy').func.count()).select_from(inputs.nodes))
    assert downloaded(native, entities=1) == legacy_csv(value)


def test_zero_waves_still_requires_and_emits_exact_header(native):
    with native.engine.begin() as connection:
        rm._store(connection, native.current, 'ui/source-report', 11, 17, payload(0), computed_at=AT)
    bind(native)
    assert downloaded(native) == legacy_csv(payload(0))


@pytest.mark.parametrize('mutation', ['wrong-owner', 'missing-field', 'duplicate-field', 'trailing-json', 'truncated'])
def test_bad_native_input_never_turns_into_zero_or_a_complete_point(native, mutation):
    value = payload()
    if mutation == 'wrong-owner':
        value['source']['id'] = 12
    if mutation == 'missing-field':
        del value['source']['name']
    raw = rm.dumps(value)
    if mutation == 'duplicate-field':
        raw = raw.replace('"id":11', '"id":11,"id":11')
        # rm.dumps includes spaces only if its canonical contract changes.
        assert raw != rm.dumps(value)
    if mutation == 'trailing-json':
        raw += '{}'
    if mutation == 'truncated':
        raw = raw[:-1]
    with native.engine.begin() as connection:
        connection.execute(update(rm.snapshots).values(payload_json=raw))
    with pytest.raises((jobs.Unavailable, inputs.parser.InvalidArchiveJSON, IntegrityError)):
        sealed(native)
    with native.engine.connect() as connection:
        with pytest.raises(inputs.Deferred, match='NOT_READY'):
            inputs.point(connection, native.job['job_id'])


def test_root_unit_is_mandatory_and_over_budget_capture_copies_no_body(native):
    with native.engine.begin() as connection:
        with pytest.raises(jobs.Unavailable, match='ROOT_UNIT_REQUIRED'):
            inputs.capture_source_report(connection, native.lease, native.current,
                inputs.Budget(10, inputs.MAX_UNIT_BYTES, time.monotonic()+10))
    with unit(native, size=100) as (connection, budget):
        with pytest.raises(inputs.Deferred, match='EXHAUSTED'):
            inputs.capture_source_report(connection, native.lease, native.current, budget)
    with native.engine.connect() as connection:
        assert connection.execute(select(inputs.frames.c.input_id)).first() is None


@pytest.mark.parametrize('state', ['OFF', 'SUSPENDED', 'BUILDING'])
def test_nonready_root_is_not_a_new_input_source(native, state):
    with native.engine.begin() as connection:
        connection.execute(update(rm.control).values(state=state))
        native.current = rm.state(connection)
    with pytest.raises(inputs.Deferred, match='ROOT_POINT_NOT_READY'):
        capture(native)


def test_capture_rechecks_root_policy_after_lock_acquisition(native, monkeypatch):
    """Inject the preceding writer's policy change at the lock boundary."""
    original = rm._lock
    observed = []
    def acquired(connection):
        result = original(connection)
        if result:
            connection.execute(update(rm.control).values(state='SUSPENDED'))
            observed.append(True)
        return result
    monkeypatch.setattr(rm, '_lock', acquired)
    with pytest.raises(inputs.Deferred, match='ROOT_POINT_NOT_READY'):
        capture(native)
    assert observed
    with native.engine.connect() as connection:
        assert connection.execute(select(inputs.frames.c.input_id)).first() is None


def test_part_intent_replays_exact_cursor_with_larger_later_unit_and_after_sql_rollback(native):
    bind(native)
    with unit(native, entities=2) as (connection, budget):
        native.lease = report.plan(connection, native.lease, budget)
        intent = jobs._intent(connection, native.lease.job_id, 0)
        assert json.loads(intent['checkpoint_json'])['row'] == 1
    lease = native.lease
    with pytest.raises(RuntimeError, match='rollback after fsync'):
        with unit(native) as (connection, budget):
            report.commit(connection, lease, native.store, budget)
            raise RuntimeError('rollback after fsync')
    with unit(native) as (connection, budget):
        native.lease = report.commit(connection, lease, native.store, budget)
        row = jobs.get(connection, lease.job_id, tenant='installation', owner=7)
        assert row['checkpoint']['row'] == 1 and row['next_part'] == 1
    assert downloaded(native) == legacy_csv(native.payload)


def test_wrong_job_cannot_adopt_another_jobs_native_input(native):
    point = sealed(native)
    with native.engine.begin() as connection:
        other = jobs.request(connection, tenant='installation', owner=7, kind='source-report', scope=11,
            request_key=uuid4().hex, byte_limit=2**24, retention_seconds=3600)
        lease = jobs.claim(connection, other['job_id'])
        with pytest.raises(inputs.Deferred, match='NOT_READY'):
            jobs.bind_point(connection, lease, point, verifier=report.verifier(lease.job_id))


@pytest.mark.parametrize('table,operation', [('frames','header'), ('frames','progress'), ('frames','delete'),
    ('fragments','update'), ('fragments','delete'), ('fragments','insert'), ('nodes','update'), ('nodes','delete'), ('nodes','insert')])
def test_sealed_native_rows_are_database_immutable(native, table, operation):
    sealed(native)
    target = getattr(inputs, table)
    with pytest.raises(DBAPIError):
        with native.engine.begin() as connection:
            if operation == 'header':
                connection.execute(update(target).values(root_version=99))
            elif operation == 'progress':
                connection.execute(update(target).values(row_count=0))
            elif operation == 'delete':
                connection.execute(delete(target))
            elif operation == 'update':
                key = 'body' if table == 'fragments' else 'kind'
                connection.execute(update(target).values(**{key:'corrupted'}))
            else:
                original = dict(connection.execute(select(target)).mappings().first())
                original['ordinal' if table == 'fragments' else 'node_id'] = 999999
                connection.execute(target.insert().values(**original))


def test_cancel_fences_native_preparation_without_destroying_frozen_inputs(native):
    frame = capture(native)
    with native.engine.begin() as connection:
        jobs.cancel(connection, native.job['job_id'], tenant='installation', owner=7)
    with unit(native) as (connection, budget), pytest.raises(jobs.Unavailable, match='LEASE_STALE'):
        inputs.advance(connection, native.lease, budget)
    with native.engine.connect() as connection:
        assert inputs._frame(connection, native.job['job_id']) == frame


def test_disabled_guard_is_not_repaired_or_accepted_by_reader(native):
    sealed(native)
    name = inputs.fragments.name+'_update_guard'
    with native.engine.begin() as connection:
        if native.backend == 'postgresql':
            connection.execute(text(f'ALTER TABLE {inputs.fragments.name} DISABLE TRIGGER {name}'))
        else:
            connection.execute(text(f'DROP TRIGGER {name}'))
        with pytest.raises(jobs.Unavailable, match='GUARD_UNAVAILABLE'):
            inputs.point(connection, native.job['job_id'])


def test_copy_refuses_a_larger_publication_racing_the_size_probe(native):
    fired = []
    def race(connection, _cursor, statement, *_args):
        normalized = ' '.join(statement.lower().split())
        if not fired and normalized.startswith('insert into console_export_inputs '):
            fired.append(True)
            value = deepcopy(native.payload); value['bigger'] = 'x'*10000
            connection.execute(update(rm.snapshots).values(payload_json=rm.dumps(value)))
    event.listen(native.engine, 'before_cursor_execute', race)
    try:
        with pytest.raises(inputs.Deferred, match='PUBLICATION_CHANGED'):
            capture(native)
    finally:
        event.remove(native.engine, 'before_cursor_execute', race)
    assert fired
    with native.engine.connect() as connection:
        assert connection.execute(select(inputs.frames.c.input_id)).first() is None


def test_whitespace_after_root_closure_is_verified_to_physical_eof(native):
    with native.engine.begin() as connection:
        connection.execute(update(rm.snapshots).values(payload_json=rm.dumps(native.payload)+' '*20000))
    bind(native, entities=1)
    assert downloaded(native) == legacy_csv(native.payload)


def test_exact_totals_larger_than_bigint_are_not_rejected_or_rounded(native):
    value = payload(1); value['waves'][0]['bytes'] = 2**80+1
    with native.engine.begin() as connection:
        rm._store(connection, native.current, 'ui/source-report', 11, 17, value, computed_at=AT)
    bind(native)
    assert downloaded(native) == legacy_csv(value)


def test_lease_expiry_and_new_worker_preserve_preparation_cursor(native, monkeypatch):
    capture(native)
    with unit(native, entities=1) as (connection, budget):
        before = inputs.advance(connection, native.lease, budget)
    old = native.lease
    monkeypatch.setattr(jobs, 'now', lambda: AT+timedelta(seconds=31))
    with native.engine.begin() as connection:
        native.lease = jobs.claim(connection, native.job['job_id'])
    with unit(native) as (connection, budget):
        with pytest.raises(jobs.Unavailable, match='LEASE_STALE'):
            inputs.advance(connection, old, budget)
        assert inputs._frame(connection, native.job['job_id']) == before
    bind(native, entities=1)
    assert downloaded(native) == legacy_csv(native.payload)


def test_oversized_input_is_rejected_before_body_crosses_driver_or_any_frame_is_copied(native):
    with native.engine.begin() as connection:
        connection.execute(update(rm.snapshots).values(payload_json=' '*(inputs.MAX_RAW_BYTES+1)))
    with pytest.raises(jobs.Unavailable, match='INPUT_BYTE_ADMISSION_EXCEEDED'):
        capture(native)
    with native.engine.connect() as connection:
        assert connection.execute(select(inputs.frames.c.input_id)).first() is None


def test_no_whole_growing_input_or_wave_array_is_json_decoded(native, monkeypatch):
    value = payload(2); value['unused_large_text'] = 'x'*300000
    with native.engine.begin() as connection:
        rm._store(connection, native.current, 'ui/source-report', 11, 17, value, computed_at=AT)
    original = json.loads
    sizes = []
    def bounded(raw, *args, **kwargs):
        sizes.append(len(raw))
        assert len(raw) <= inputs.parser.MAX_CHECKPOINT
        return original(raw, *args, **kwargs)
    monkeypatch.setattr(json, 'loads', bounded)
    bind(native)
    assert downloaded(native) == legacy_csv(value)
    assert sizes


def test_corrupt_part_checksum_is_bounded_before_driver_and_fails_closed(native):
    frame = capture(native)
    body = rm.dumps(native.payload)
    assert len(body) <= inputs.PART_CHARS
    digest = hashlib.sha256(body.encode()).hexdigest()
    # SQLite does not enforce VARCHAR widths. Even corrupt/future values must
    # be capped in SQL, not admitted by their declared SQLAlchemy type.
    checksum = 'z'*(200000 if native.backend == 'sqlite' else 64)
    with native.engine.begin() as connection:
        connection.execute(inputs.fragments.insert().values(input_id=frame['input_id'], ordinal=0,
            body=body, sha256=checksum))
        connection.execute(update(inputs.frames).where(inputs.frames.c.input_id == frame['input_id']).values(
            state='INDEXING', raw_body=None, next_fragment=1, chain=inputs._chain(inputs.INITIAL_CHAIN, 0, body, digest)))
    statements = []
    def record(_c, _cur, statement, *_args):
        statements.append(' '.join(statement.lower().split()))
    event.listen(native.engine, 'before_cursor_execute', record)
    try:
        with unit(native) as (connection, budget), pytest.raises(jobs.Unavailable, match='PART_INTEGRITY'):
            inputs.advance(connection, native.lease, budget)
    finally:
        event.remove(native.engine, 'before_cursor_execute', record)
    assert any('substr(console_export_input_parts.sha256' in statement for statement in statements)


def test_native_input_from_real_root_producer_matches_actual_existing_csv(fixture, tmp_path, monkeypatch):
    """A retained pre100 JSON input remains readable after the panel upgrade.

    New exports use the COW coordinator (covered in native_root), not this
    retired whole-JSON producer. Archive the actual native legacy DTO only in
    this compatibility fixture before freezing it into the old input journal.
    """
    from app import main, console_read_panels as panels
    engine, factory, _project_id, source_id = fixture
    monkeypatch.setattr(jobs, 'now', lambda: AT)
    with factory() as session:
        origin = session.get(main.Source, source_id)
        origin.name = 'Root real,"ação"😀'
        wave = main.Wave(source_id=source_id, name='Root wave,"one"\n', max_bytes=100000,
            restore_days=3, restore_tier='BULK', status='TRANSFERRING')
        session.add(wave); session.flush()
        obj = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == 'copied'))
        obj.wave_id = wave.id
        obj.restore_requested_at = AT-timedelta(hours=3)
        obj.restored_at = AT-timedelta(hours=2)
        session.commit()
    settle(engine)
    panels.configure_reader(engine, 'source-report', source_id, promote=True)
    async def content(response):
        return b''.join([part.encode() if isinstance(part, str) else part async for part in response.body_iterator])
    with factory() as session:
        session.info['console_projection_validation'] = True
        expected = asyncio.run(content(main.source_report_csv(source_id, session)))
        archived = jsonable_encoder(main.source_report(source_id,session))
    with engine.begin() as connection:
        jobs.metadata.create_all(connection)
        job = jobs.request(connection, tenant='installation', owner=7, kind='source-report', scope=source_id,
            request_key=uuid4().hex, byte_limit=2**24, retention_seconds=3600)
        lease = jobs.claim(connection, job['job_id'])
        current = rm.state(connection)
        header = rm.published_payload(connection,'ui/source-report',source_id)
        header.pop('read_model')
        rm._store(connection,current,'ui/source-report',source_id,current['version'],archived,computed_at=AT)
    store = files.Store(tmp_path/'native-real-root'); store.initialize(); store.create_job(job['job_id'])
    native = SimpleNamespace(engine=engine, job=job, lease=lease, current=current, store=store)
    bind(native)
    with engine.begin() as connection:
        rm._store(connection,current,'ui/source-report',source_id,current['version'],header,computed_at=AT)
    assert downloaded(native) == expected
