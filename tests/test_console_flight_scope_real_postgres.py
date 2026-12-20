"""Real PostgreSQL rollout gate for one populated private flight scope."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from collections import Counter
import asyncio
import httpx
import os
from statistics import median, quantiles
from datetime import timedelta
from threading import Barrier, Event
from time import monotonic
import json

import pytest
from sqlalchemy import event, select, update

from app import main
from app.web_auth import load_web_auth_settings
from app import console_flight_backlog_totals as backlog
from app import console_flight_board_attempt_epoch as attempt_epoch
from app import console_flight_board_attempt_jobs as attempts
from app import console_flight_board_attempt_verify as attempt_verify
from app import console_flight_board_composition as composition
from app import console_flight_board_epoch as board_epoch
from app import console_flight_board_reference_jobs as objects
from app import console_flight_board_requests as board_requests
from app import console_flight_board_task_epoch as task_epoch
from app import console_flight_board_task_jobs as tasks
from app import console_flight_board_task_verify as task_verify
from app import console_flight_dto_inputs as dto_inputs
from app import console_flight_private_comparisons as comparisons
from app import console_flight_private_dto_builds as dto_builds
from app import console_flight_private_dto_verifications as dto_verify
from app import console_flight_private_publications as publications
from app import console_flight_private_public as private_public
from app import console_flight_private_reader as private_reader
from app import console_flight_run_waves as run_waves
from app import console_flight_scope_builds as scopes
from app import console_flight_scope_labels as labels
from app import console_flight_scope_waves as scope_waves
from app import console_read_models as rm
from app import console_read_worker as worker
from app import console_source_raw_closure as closure
from app import console_source_raw_epochs as raw
from app import console_source_raw_preparation as preparation
from test_console_flight_board_inputs import seed
from test_console_pipeline_statistics import pipeline_postgres
from test_console_read_models import settle
from test_console_source_raw_closure import ack
from test_console_source_raw_preparation import root
from test_cost_pricing_reads_postgres import pricing_postgres


def _install_reference_storage(connection):
    for owner in (objects.metadata, attempts.metadata, attempt_verify.metadata,
                  tasks.metadata, task_verify.metadata,
                  board_requests.metadata):
        owner.create_all(connection)
    composition.install(connection)


def _prepare_raw_hooks(engine, sources):
    preparation.request(engine)
    for _ in range(160):
        with root(engine) as (connection, current):
            preparation.advance(connection, current, limit=100)
        with engine.connect() as connection:
            if preparation.ready(connection, rm.state(connection)):
                break
    else:
        pytest.fail('Raw PostgreSQL preparation did not finish')
    with root(engine) as (connection, _current):
        raw.prime_groups(connection, [('wave-objects', wave_id)
            for wave_ids in sources.values() for wave_id in wave_ids])
        board_epoch.install(connection)
        board_epoch.prepare_anchor_storage(connection)
        attempt_epoch.install(connection)
        task_epoch.install(connection)
    ack(engine)


def _seal_closures(engine, sources):
    for source_id in sources:
        closure.request(engine, source_id, max_members=10_000)
    for _ in range(1000):
        with root(engine) as (connection, current):
            result = closure.advance(connection, current, limit=40)
            if result['used']:
                connection.execute(update(rm.control).where(
                    rm.control.c.id == 1).values(
                        version=current['version'] + 1))
        ack(engine)
        with engine.connect() as connection:
            statuses = {source_id: closure.status(connection,
                rm.state(connection), source_id) for source_id in sources}
        if all(status['closure_complete'] for status in statuses.values()):
            return
    pytest.fail(f'Raw PostgreSQL closures did not finish: {statuses}')


def _install_scope_storage(connection, current):
    dto_builds.install(connection)
    dto_verify.install(connection)
    backlog.install(connection)
    run_waves.install(connection)
    scope_waves.install(connection)
    labels.install(connection)
    scopes.install(connection)
    comparisons.install(connection)
    publications.install(connection)
    backlog.request(connection, current)
    run_waves.request(connection, current)
    scope_waves.request(connection, current)
    dto_inputs.prepare_upgrade(connection)
    dto_builds.prepare_governance_upgrade(connection)
    applied = {(kind, identity): json.loads(payload)
        for kind, identity, payload in connection.execute(select(
            rm.ledger.c.entity_type, rm.ledger.c.entity_id,
            rm.ledger.c.payload_json).where(
                rm.ledger.c.entity_type.in_(('sources', 'waves'))))}
    scope_waves.sync(connection, current, applied)
    run_waves.sync(connection, current, applied)


def _settle_scope_inputs(engine, source_id, wave_ids):
    for _ in range(500):
        rm.consume(engine, batch_size=40, budget_seconds=30)
        with engine.connect() as connection:
            current = rm.state(connection)
            if (scope_waves.ready(connection, current)
                    and run_waves.ready(connection, current)
                    and not backlog.work_pending(connection, current)
                    and set(scope_waves.page(connection, current,
                        source_id=source_id)['wave_ids']) == set(wave_ids)):
                return
    pytest.fail('Private PostgreSQL scope inputs did not settle')


def _prepare_idle_inputs(engine):
    from app import console_completion_geometry as geometry
    from app import console_completion_queue_links as links

    for _ in range(500):
        with root(engine) as (connection, current):
            if not geometry.ready(connection, current, links.KIND):
                geometry.request_replay(connection, current, links.KIND,
                                        limit=40)
            elif not links.ready(connection, current):
                links.request(connection, current)
            else:
                return
        rm.consume(engine, batch_size=40, budget_seconds=10)
    pytest.fail('Private PostgreSQL idle inputs did not settle')


def _retry_boundary(stop, failures):
    def boundary(outcome):
        if outcome == 'READY':
            return
        if (outcome == 'RETRYING' and len(failures) == 1
                and rm.safe_error_code(failures[0]) in {
                    'RAW_EPOCH_TIME_BUDGET', 'STATEMENT_CANCELED'}):
            return
        stop.set()
    return boundary


def _recover_inputs(engine, sources, generation, monkeypatch, transfers):
    """Start from a completed stale generation, without manual closure requests."""
    _prepare_idle_inputs(engine)
    stop = Event()
    private, shared = [], []
    consume = rm.consume
    pressure = []
    # Reserve one additional pair for the interval immediately after
    # the worker sees an idle turn and before it tries to replace the head.
    actions = iter(transfers[:-2])
    raced = False
    failures = []

    def write(action):
        started = monotonic()
        action()
        pressure.append((len(shared), monotonic() - started))

    def observe(engine, **options):
        nonlocal raced
        if options.get('_flight_refresh') and not raced:
            raced = True
            write(transfers[-2])
        try:
            result = consume(engine, **options)
        except Exception as error:
            failures.append(error)
            raise
        if options.get('_flight_handoff'):
            shared.append(result)
            action = next(actions, None)
            if action:
                write(action)
            elif raced and len(pressure) == len(transfers) - 1:
                write(transfers[-1])
        else:
            private.append(result.get('flight_scope', {}))
            if private[-1].get('phase') not in ('STALE', 'COVERAGE_REQUESTED', 'ROOT_PENDING'):
                stop.set()
        return result

    with monkeypatch.context() as run:
        run.setattr(worker.automation.Admission, 'allowed', lambda self: True)
        run.setattr(worker.automation, 'prepare', lambda engine: False)
        run.setattr(rm, 'consume', observe)
        run.setattr(rm, 'consume_if_enabled', lambda *a, **kw: stop.set() or dict(processed=0))
        worker.start(engine, mode='producer', blocking=True, stop=stop,
            budget=worker.Budget(batch_size=40),
            boundary=_retry_boundary(stop, failures),
            _flight_scope=generation)
    print('recovery', len(shared), 'shared turns', private, flush=True)
    if failures and (len(failures) > 1 or not private or private[-1]['phase'] != 'READMITTED'):
        raise failures[-1]
    assert raced and len(pressure) == len(transfers)
    applied = [shared[index] for index, _ in pressure]
    assert all(s['processed'] >= 3 and not s.get('flight_progress_owner') for s in applied)
    print('material writes:', len(pressure), 'max writer seconds:', max(w for _, w in pressure),
          'shared processing seconds:', sum(s['processing_seconds'] for s in applied), flush=True)
    # A final unapplied transfer notification takes precedence over the
    # stale-head check. Neither path may start a lane before coverage.
    assert private[0]['phase'] in ('ROOT_PENDING', 'STALE')
    assert [p['phase'] for p in private[1:]] == ['ROOT_PENDING', 'COVERAGE_REQUESTED', 'READMITTED']
    assert len(shared) <= 257
    # Empty even turns can now do real work instead of reporting a wait.
    assert any(t.get('flight_coverage_advanced') and not t['scan_only']
               and t['inventory_processed'] > 0 for t in shared)
    assert all(not t.get('flight_coverage_advanced') or not t['scan_only'] for t in shared)
    with engine.connect() as connection:
        current = rm.state(connection)
        for source in sources:
            status = closure.status(connection, current, source)
            assert status['closure_complete'] and status['max_members'] == 10_000
    return private[-1]['generation']


def _build_scope(engine, source_id, monkeypatch, queue_object_id, ready_id, task_id,
                 *, inject=True):
    with root(engine) as (connection, current):
        owner = scopes.begin(connection, current, source_id=source_id)
        generation = owner['generation']
    with root(engine) as (connection, current):
        busy = rm.consume(engine, batch_size=40, budget_seconds=10,
                          _flight_scope=generation)
        assert busy['state'] == 'BUSY' and 'flight_scope' not in busy
        assert scopes.current(connection, current, source_id=source_id) == owner
    turns, shared, progress = [], [], []
    profiles = {}
    statements = Counter()
    def count_sql(_connection, _cursor, statement, _params, _context, _many):
        # Group by relation, not parameterized SQL text or application data.
        tokens = statement.lower().split()
        name = tokens[0] if tokens else 'empty'
        if 'from' in tokens:
            pos = tokens.index('from') + 1
            if pos < len(tokens):
                name = tokens[pos]
        statements[name if name.isidentifier() or name.startswith('pg_catalog.') else 'other'] += 1
    stop = Event()
    consume = rm.consume

    failures = []

    def observe(engine, **options):
        if options.get('_flight_scope'):
            statements.clear()
            event.listen(engine, 'before_cursor_execute', count_sql)
            try:
                turn = consume(engine, **options)
            finally:
                event.remove(engine, 'before_cursor_execute', count_sql)
            unit = turn.get('flight_scope', {})
            phase = unit.get('owner_phase', unit.get('phase', 'UNKNOWN'))
            profile = profiles.setdefault(phase, Counter())
            profile.update(statements)
        else:
            try:
                turn = consume(engine, **options)
            except Exception as error:
                failures.append(error)
                raise
        if options.get('_flight_handoff'):
            shared.append(turn)
            if turn.get('version') != owner['source_version'] + sum(
                    s.get('flight_progress_owner') == generation for s in shared):
                print('unexpected handoff', {k:v for k,v in turn.items()
                    if k.endswith(('_processed', '_seconds')) and v
                    or k in ('processed', 'published', 'version', 'source_raw_held',
                             'source_raw_state', 'flight_progress_owner')}, flush=True)
                stop.set()
            return turn
        turns.append(turn)
        if turn.get('flight_scope', {}).get('phase') == 'UNAVAILABLE':
            stop.set()
        if (inject and turn.get('flight_scope', {}).get('owner_phase') == 'CAPACITY'
                and len(progress) < 3):
            progress.append(len(turns))
            with engine.begin() as writer:
                if len(progress) == 1:
                    assert writer.execute(update(main.ConsoleSession).where(
                        main.ConsoleSession.token_hash == main.hash_opaque_token('timeline-viewer')
                    ).values(last_seen_at=rm.now())).rowcount == 1
                assert writer.execute(update(main.ObjectRecord)
                    .where(main.ObjectRecord.id == queue_object_id)
                    .values(transfer_progress_bytes=len(progress) * 10,
                            transfer_elapsed_seconds=len(progress) * 1.5,
                            transfer_progress_at=rm.now(), transfer_rate_mbps=2.)).rowcount == 1
                deadline = rm.now()+timedelta(minutes=5+len(progress))
                assert writer.execute(update(main.Task).where(main.Task.id == task_id)
                    .values(lease_expires_at=deadline)).rowcount == 1
                assert writer.execute(update(main.TransferQueueItem)
                    .where(main.TransferQueueItem.object_id == queue_object_id)
                    .values(lease_expires_at=deadline)).rowcount == 1
        if inject and turn.get('flight_scope', {}).get('phase') != 'ROOT_PENDING':
            with engine.begin() as writer:
                assert writer.execute(update(main.TransferQueueItem)
                    .where(main.TransferQueueItem.object_id == ready_id)
                    .values(decision_reason=f'Raiju refresh {len(turns)}')).rowcount == 1
        if not turn.get('flight_scope') or turn['flight_scope']['done']:
            stop.set()
        return turn

    with monkeypatch.context() as run:
        # Force the last window near the end of recovery without relying on
        # machine speed. The real producer must yield and re-enter admission.
        follow = scopes.follow_copy_progress

        def trace_progress(connection, current, generation, selected, batch):
            accepted = follow(connection, current, generation, selected, batch)
            print('progress check', current['version'], len(selected),
                  len(batch['ledger']), accepted, flush=True)
            return accepted

        run.setattr(scopes, 'follow_copy_progress', trace_progress)
        readmissions = []
        if not inject:
            advance = worker.FlightWindow.advance
            def expire_once(window, result):
                unit = result.get('flight_scope', {})
                if (not readmissions and window.resume_available
                        and unit.get('owner_phase') == 'DTO' and unit.get('used')):
                    window.windows = 1
                    window.deadline = 0.
                    readmissions.append((window.remaining, len(shared)))
                resumed = advance(window, result)
                if len(readmissions) == 1 and not window.resume_available:
                    readmissions.append((window.remaining, len(shared)))
                return resumed
            run.setattr(worker.FlightWindow, 'advance', expire_once)
        run.setattr(worker.automation.Admission, 'allowed', lambda self: True)
        run.setattr(worker.automation, 'prepare', lambda engine: False)
        run.setattr(rm, 'consume', observe)
        worker.start(engine, mode='producer', blocking=True, stop=stop,
            budget=worker.Budget(batch_size=40),
            boundary=_retry_boundary(stop, failures),
            _flight_scope=generation)
    if failures and (len(failures) > 1 or not turns or not turns[-1].get('flight_scope', {}).get('done')):
        raise failures[-1]
    phases = set()
    if not inject:
        assert len(readmissions) == 2, readmissions
        remaining, before = readmissions[0]
        assert readmissions[1] == (remaining, before + 1)
    assert len(turns) <= 128
    print('shared turns', len(shared), 'at version', owner['source_version'])
    assert all('flight_scope' in t for t in turns), (
        [t.get('flight_scope', {}).get('phase') for t in turns[-10:]],
        [(s.get('processed'), s.get('version'), s.get('flight_unchanged_queue'))
         for s in shared[-10:]])
    expected_events = 3 if inject else 0
    if inject:
        assert any(t.get('flight_scope', {}).get('equivalent_pending') == 1
                   for t in turns)
        assert sum(s.get('flight_unchanged_queue', 0) for s in shared) > 3
        assert {t['flight_scope'].get('owner_phase') for t in turns
                if t['flight_scope'].get('equivalent_pending')} >= {'REFERENCES', 'LANE', 'DTO', 'VERIFY'}
    else:
        assert not any(s.get('flight_unchanged_queue') for s in shared)
    advanced = [s for s in shared if s.get('flight_progress_owner') == generation]
    assert len(progress) == expected_events
    assert sum(s['processed'] - s.get('flight_unchanged_queue', 0)
               for s in advanced) == 4 * expected_events + int(inject)
    assert all(s['scan_only'] or s.get('flight_unchanged_queue') == 1
               or s.get('flight_progress_owner') == generation for s in shared)
    for turn in turns:
        result = turn.get('flight_scope')
        assert result, [(t.get('flight_scope') or {}).get('phase') for t in turns[-5:]]
        assert turn['preparation_timing']['sql_calls']['flight_scope'] > 0
        assert result['phase'] not in ('STALE', 'INACTIVE', 'UNAVAILABLE'), result.get('error_code', result)
        assert owner['source_version'] <= turn['version'] <= owner['source_version'] + len(advanced)
        assert turn['processed'] == turn['inventory_processed'] == turn['published'] == 0
        assert 0 <= result['used'] <= 40
        if result['phase'] == 'ROOT_PENDING':
            continue
        phases.add(result['owner_phase'])
        if result['done']:
            elapsed = sum(t['processing_seconds'] for t in turns)
            calls = sum(t['preparation_timing']['sql_calls']['flight_scope'] for t in turns)
            print(f'{len(turns)} scheduled timeline units, {elapsed:.3f}s processing, {calls} scope statements')
            for phase, counts in profiles.items():
                samples = [t for t in turns if t['flight_scope'].get('owner_phase', t['flight_scope']['phase']) == phase]
                print(phase, len(samples), sum(t['preparation_timing']['sql_calls']['flight_scope'] for t in samples),
                      round(sum(t['processing_seconds'] for t in samples), 3), counts.most_common(8), flush=True)
            assert {'ADMITTED', 'CAPACITY', 'LANE', 'DTO', 'VERIFY'} <= phases
            with root(engine) as (connection, current):
                assert current['version'] == owner['source_version'] + len(advanced)
                owner = scopes.current(connection, current, source_id=source_id)
                assert owner['generation'] == generation and owner['source_version'] == current['version']
                assert owner['phase'] == owner['state'] == 'DONE'
                return owner
    pytest.fail(f'Private PostgreSQL populated owner did not settle: {phases}, '
                f'last unit: {turns[-1].get("flight_scope") if turns else None}')


@pytest.mark.parametrize('multi_wave', [False, True], ids=['single-wave', 'multi-wave'])
def test_populated_scope_repeatedly_matches_real_legacy_before_promotion(
        pipeline_postgres, monkeypatch, multi_wave, request):
    engine, factory, project_id, source_id = pipeline_postgres
    wave_ids, _object_ids, observed_at = seed(factory, source_id)
    primary_waves = wave_ids[:] if multi_wave else wave_ids[:1]
    eligible_wave_ids = primary_waves.copy()
    with factory.begin() as session:
        if not multi_wave:
            session.get(main.Wave, wave_ids[1]).planner_mode = 'MANUAL'
        ready_ids = []
        sizes = (7, 13, 20)
        for size in sizes:
            queue_object = main.ObjectRecord(source_id=source_id,
                wave_id=wave_ids[0], object_key=f'ready-for-private-gate-{size}',
                size_bytes=size, state='RESTORED', is_current_revision=True)
            session.add(queue_object)
            session.flush()
            ready_ids.append(queue_object.id)
            session.add(main.TransferQueueItem(source_id=source_id,
                wave_id=wave_ids[0], object_id=queue_object.id, size_bytes=size,
                state='READY', priority_score=10, available_at=observed_at))
        ready_id = ready_ids[0]
        session.add_all([
            main.Task(wave_id=wave_ids[0], kind='TRANSFER_CONTINUOUS',
                state=state, created_at=observed_at-timedelta(days=index))
            for index, state in enumerate(('FAILED', 'READY', 'RUNNING'))
        ] + [
            main.RestoreAttempt(wave_id=wave_ids[0], aws_region='us-east-1',
                created_at=stamp) for stamp in (
                    observed_at, observed_at+timedelta(hours=1),
                    observed_at+timedelta(hours=1),
                    observed_at-timedelta(hours=1))
        ])
        second_source = main.Source(name='pipeline-source-two',
            s3_bucket='dummy-two', aws_region='us-east-1',
            destination_bucket='dummy-two', migration_project_id=project_id,
            status='DISCOVERED')
        session.add(second_source)
        session.flush()
        second_wave = main.Wave(source_id=second_source.id,
            name='board-second-source', status='RESTORING',
            planner_mode='DYNAMIC', max_bytes=100, restore_days=3,
            restore_tier='BULK')
        session.add(second_wave)
        session.flush()
        task = main.Task(wave_id=second_wave.id, kind='TRANSFER_CONTINUOUS',
            state='RUNNING', lease_expires_at=rm.now()+timedelta(minutes=5),
            worker_id='test-raiju')
        session.add(task)
        second_object = main.ObjectRecord(source_id=second_source.id,
            wave_id=second_wave.id, object_key='ready-second-source',
            size_bytes=80, state='TRANSFERRING', is_current_revision=True,
            restored_at=observed_at, transfer_started_at=observed_at)
        session.add(second_object)
        session.flush()
        session.add(main.TransferQueueItem(source_id=second_source.id,
            wave_id=second_wave.id, object_id=second_object.id,
            size_bytes=80, state='LEASED', priority_score=9, attempts=1,
            lease_expires_at=rm.now()+timedelta(minutes=5), lease_owner='test-raiju',
            available_at=observed_at))
        second_source_id, second_wave_id = second_source.id, second_wave.id
        queue_object_id = second_object.id
        task_id = task.id
        eligible_wave_ids.append(second_wave_id)
        # Consolidate the viewer with the fixture before freezing the point.
        viewer = main.ConsoleUser(username='timeline-viewer', role='VIEWER',
                                  password_hash='unused', must_change_password=False)
        session.add(viewer)
        session.flush()
        seen = main.utcnow().replace(microsecond=0)
        expires = seen + timedelta(hours=1)
        session.add(main.ConsoleSession(user_id=viewer.id,
            token_hash=main.hash_opaque_token('timeline-viewer'),
            csrf_hash=main.hash_opaque_token('csrf'),
            issued_at=seen - timedelta(minutes=2), last_seen_at=seen,
            idle_expires_at=expires, expires_at=expires))
    settle(engine, max_turns=500)
    with engine.begin() as connection:
        _install_reference_storage(connection)
        _install_scope_storage(connection, rm.state(connection))
    sources = {source_id: wave_ids,
               second_source_id: [second_wave_id]}
    _prepare_raw_hooks(engine, sources)
    _settle_scope_inputs(engine, None, eligible_wave_ids)
    _prepare_idle_inputs(engine)
    _seal_closures(engine, sources)
    owner = _build_scope(engine, None, monkeypatch, queue_object_id, ready_id, task_id)
    with root(engine) as (connection, current):
        with pytest.raises(raw.Unavailable, match='PUBLICATION_ROOT_PENDING'):
            publications.promote(connection, current)
    drained = rm.consume(engine, batch_size=40, _flight_handoff=owner['generation'])
    assert drained.get('flight_unchanged_queue') == 1
    assert drained['version'] == owner['source_version']
    with root(engine) as (connection, current):
        assert backlog.source_total(connection, current, second_source_id)['remaining_bytes'] == 50
    assert {item['wave_id'] for item in owner['membership']} == set(
        eligible_wave_ids)

    # Keep HTTP reads inside the renewed session's first minute so the
    # later promotion test starts with an empty capture inbox.
    with factory() as session:
        renewed = session.scalar(select(main.ConsoleSession.last_seen_at))
    assert renewed > seen
    # The last comparison must already exist at database publication time.
    base = renewed.replace(microsecond=0) - timedelta(seconds=60)
    expected = None
    for seconds in (0, 30, 60):
        observed_at = base + timedelta(seconds=seconds)
        monkeypatch.setattr(main, 'utcnow', lambda value=observed_at: value)
        with factory() as session:
            legacy = main.flight_board(source_id=None, run_id=None,
                                       project_id=None, session=session)
        assert not any(phase.get('time_basis') ==
            'DISPATCHED_VIRTUAL_OCCUPANCY'
            for phase in legacy['transfer_lane']['phases'])
        with root(engine) as (connection, current):
            receipt = comparisons.compare(connection, current, legacy=legacy,
                now=observed_at, source_id=None)
            assert receipt['state'] == 'MATCH', receipt
            connection.execute(comparisons.receipts.update().where(
                comparisons.receipts.c.tenant_id == current['tenant_id'],
                comparisons.receipts.c.receipt_id == receipt['receipt_id'])
                .values(compared_at=observed_at))
        expected = legacy

    statements = []

    def capture(_connection, _cursor, statement, _params, _context, _many):
        statements.append(' '.join(statement.lower().split()))

    with root(engine) as (connection, current):
        pointer = publications.promote(connection, current,
                                       source_id=None)
        assert not private_reader.enabled(connection, current)
        rollout = private_reader.configure(connection, current, promote=True)
        assert rollout['enabled'] and rollout['family'] == 'flight-global'

    def read_only_session():
        with factory() as session:
            session.connection().exec_driver_sql('SET TRANSACTION READ ONLY')
            yield session

    async def check_http():
        from pydantic import TypeAdapter
        path = '/api/flight-board?managed_read=true'
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app),
                                     base_url='http://test') as client:
            assert (await client.get(path)).status_code == 401
            client.cookies.set(main.CONSOLE_SESSION_COOKIE, 'timeline-viewer')
            for healthy in (False, True):
                # No background consolidator in this fixture. Exercise both
                # heartbeat outcomes without changing the published version.
                with engine.begin() as writer:
                    writer.execute(update(rm.control).where(rm.control.c.id == 1)
                        .values(updated_at=rm.now() - timedelta(seconds=0 if healthy else 90)))
                response = await client.get(path)
                if not healthy:
                    assert response.status_code == 503, response.text[:200]
                    assert response.headers['Retry-After'] == '5'
                    continue
                assert response.status_code == 200, response.text[:200]
                assert response.json() == TypeAdapter(dict).dump_python(expected, mode='json')
                assert response.headers['X-Raijin-Read-Version'] == str(pointer['source_version'])
                assert response.headers['X-Raijin-Read-State'] == 'AVAILABLE'
                assert response.headers['Cache-Control'] == 'no-store'
            with engine.begin() as holder:
                assert rm._lock(holder)
                responses = await asyncio.gather(*(client.get(path) for _ in range(8)))
                for result in responses:
                    assert result.status_code == 200
                    assert result.json() == response.json()
                    assert result.headers['X-Raijin-Read-Version'] == str(pointer['source_version'])

    def setup_http(http):
        http.setattr(main, 'SessionLocal', factory)
        http.setattr(main, 'web_auth_settings', load_web_auth_settings({
            'RAIJIN_WEB_AUTH_MODE': 'local', 'RAIJIN_WEB_BIND_HOST': '127.0.0.1',
            'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED': 'false'}))
        http.setitem(main.app.dependency_overrides, main.get_session, read_only_session)
        http.setattr(main.console_read_admission, 'try_admit',
                     lambda *_: pytest.fail('Legacy admission after promotion'))
    with monkeypatch.context() as http:
        setup_http(http)
        asyncio.run(check_http())

    readers = 8
    start = Barrier(readers, timeout=15)

    def read(_):
        with engine.begin() as connection:
            connection.exec_driver_sql('SET TRANSACTION READ ONLY')
            connection.exec_driver_sql("SET LOCAL statement_timeout='5s'")
            state = rm.state(connection)
            start.wait()
            began = monotonic()
            assert private_reader.payload(connection, state,
                now=base + timedelta(seconds=60)) == expected
            return monotonic() - began

    event.listen(engine, 'before_cursor_execute', capture)
    try:
        with ThreadPoolExecutor(max_workers=readers) as pool:
            durations = list(pool.map(read, range(readers * 3)))
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
    assert pointer['match_count'] == 3
    print(f'{len(durations)} reads, max={max(durations):.3f}s, '
          f'{len(statements)} SQL statements')
    assert not any(f' {verb} {table} ' in statement
                   for statement in statements for verb in ('from', 'join')
                   for table in ('waves', 'objects', 'transfer_queue_items',
                       'tasks', 'restore_attempts', 'transfer_lane_segments'))
    for table, reads in (('console_flight_private_publications', 2),
                         ('console_flight_scope_builds', 2),
                         ('console_flight_dto_builds', 1),
                         ('console_flight_lane_builds', 1)):
        assert sum(f' from {table} ' in sql for sql in statements) == reads * len(durations)
    assert len(statements) <= 30 * len(durations)

    if os.getenv('RAIJIN_TEST_FLIGHT_PRESSURE') == '1':
        # Hold the consolidator's advisory lock throughout. Readers must
        # continue independently, with a fresh transaction per request.
        def pressure(_):
            samples = []
            start.wait()
            deadline = monotonic() + 60
            while monotonic() < deadline:
                began = monotonic()
                with engine.begin() as connection:
                    connection.exec_driver_sql('SET TRANSACTION READ ONLY')
                    connection.exec_driver_sql("SET LOCAL statement_timeout='5s'")
                    assert private_reader.payload(connection, rm.state(connection),
                        now=base + timedelta(seconds=60)) == expected
                samples.append(monotonic() - began)
            return samples

        with engine.begin() as holder, ThreadPoolExecutor(max_workers=readers) as pool:
            assert rm._lock(holder)
            began = monotonic()
            batches = list(pool.map(pressure, range(readers)))
            elapsed = monotonic() - began
            assert min(map(len, batches)) >= 3
            samples = [sample for batch in batches for sample in batch]
            print(f'{len(samples)} reads in {elapsed:.2f}s, '
                  f'p50={median(samples):.3f}s, '
                  f'p95={quantiles(samples, n=100, method="inclusive")[94]:.3f}s, '
                  f'max={max(samples):.3f}s', flush=True)

    original = publications.authorized

    def invalidate(*args, **kwargs):
        proof = original(*args, **kwargs)
        with engine.begin() as writer:
            writer.exec_driver_sql("SET LOCAL lock_timeout='1s'")
            writer.execute(update(publications.pointers).where(
                publications.pointers.c.scope_type == 'GLOBAL')
                .values(match_count=4))
        return proof

    with monkeypatch.context() as changes:
        changes.setattr(publications, 'authorized', invalidate)
        with engine.begin() as connection:
            connection.exec_driver_sql('SET TRANSACTION READ ONLY')
            with pytest.raises(raw.Unavailable, match='PUBLICATION_CHANGED'):
                private_reader.payload(connection, rm.state(connection),
                                       now=base + timedelta(seconds=60))
    load = publications.load

    def revoke(*args, **kwargs):
        result = load(*args, **kwargs)
        with root(engine) as (writer, current):
            writer.exec_driver_sql("SET LOCAL lock_timeout='1s'")
            assert not private_reader.configure(writer, current, demote=True)['enabled']
        return result

    with monkeypatch.context() as changes:
        changes.setattr(publications, 'load', revoke)
        with engine.begin() as connection:
            connection.exec_driver_sql('SET TRANSACTION READ ONLY')
            with pytest.raises(rm.ProjectionUnavailable, match='READER_CHANGED'):
                private_reader.payload(connection, rm.state(connection),
                                       now=base + timedelta(seconds=60))
    with engine.connect() as connection:
        assert not private_reader.enabled(connection, rm.state(connection))

    # Re-enable this proven point only in the disposable schema. A real
    # dispatch commits between loading the material and its final fence.
    with root(engine) as (connection, current):
        assert private_reader.configure(connection, current, promote=True)['enabled']
        initial = backlog.source_total(connection, current, source_id)
        assert initial['remaining_bytes'] == 40
    check_replacement = None
    if os.getenv('RAIJIN_TEST_BROWSER') == '1' and multi_wave:
        from test_ui_async_sse_authenticated import promoted_timeline
        stack = ExitStack()
        request.addfinalizer(stack.close)
        http = stack.enter_context(monkeypatch.context())
        setup_http(http)
        with engine.begin() as writer:
            writer.execute(update(rm.control).where(rm.control.c.id == 1).values(updated_at=rm.now()))
        check_replacement = stack.enter_context(promoted_timeline(
            engine, http, pointer['source_version'], eligible_wave_ids))
    load_material = private_public._load_owner
    segment_ids = {}

    def claim(object_id, slot):
        with factory.begin() as writer:
            writer.connection().exec_driver_sql("SET LOCAL lock_timeout='1s'")
            item = writer.scalar(select(main.TransferQueueItem).where(
                main.TransferQueueItem.object_id == object_id))
            assert item.state == 'READY'
            stamp = rm.now()
            item.state, item.lease_owner, item.attempts = 'LEASED', 'test-raiju', 1
            item.lease_expires_at = stamp + timedelta(minutes=5)
            item.last_dispatched_at = stamp
            obj = writer.get(main.ObjectRecord, object_id)
            obj.state, obj.transfer_started_at = 'TRANSFERRING', stamp
            segment = main.TransferLaneSegment(source_id=source_id, wave_id=item.wave_id,
                queue_item_id=item.id, worker_slot=slot, started_at=stamp)
            writer.add(segment)
            writer.flush()
            segment_ids[object_id] = segment.id

    def claim_during_read(*args, **kwargs):
        result = load_material(*args, **kwargs)
        claim(ready_id, 1)
        return result

    with monkeypatch.context() as changes:
        changes.setattr(private_public, '_load_owner', claim_during_read)
        with engine.begin() as connection:
            connection.exec_driver_sql('SET TRANSACTION READ ONLY')
            with pytest.raises(raw.Unavailable, match='PUBLICATION_ROOT_PENDING'):
                private_reader.payload(connection, rm.state(connection), now=base+timedelta(seconds=60))
    assert len(segment_ids) == 1
    def apply_transfer():
        result = rm.consume(engine, batch_size=40, _flight_handoff=owner['generation'])
        assert result['processed'] >= 3 and not result.get('flight_progress_owner')
        with root(engine) as (connection, current):
            with pytest.raises(raw.Unavailable, match='PUBLICATION_STALE'):
                private_reader.payload(connection, current, now=rm.now())
            return backlog.source_total(connection, current, source_id)

    def complete(object_id):
        with factory.begin() as writer:
            segment = writer.get(main.TransferLaneSegment, segment_ids[object_id])
            item = writer.get(main.TransferQueueItem, segment.queue_item_id)
            obj = writer.get(main.ObjectRecord, object_id)
            stamp = rm.now()
            segment.completed_at, segment.bytes_transferred = stamp, obj.size_bytes
            segment.exit_reason = 'OCI delivery accepted with cryptographic evidence'
            item.state, item.transferred_at = 'TRANSFERRED', stamp
            item.lease_expires_at = item.lease_owner = None
            obj.state, obj.transferred_at = 'TRANSFERRED', stamp
            obj.transfer_progress_bytes = obj.size_bytes
            obj.delivery_integrity_status = 'OCI_ACCEPTED'

    assert apply_transfer() == initial
    claim(ready_ids[1], 2)
    assert apply_transfer() == initial
    # A shorter-lived second slot finishes first and is immediately reused.
    complete(ready_ids[1])
    claim(ready_ids[2], 2)
    partial = apply_transfer()
    assert partial['object_count'] == 2 and partial['remaining_bytes'] == 27
    complete(ready_id)
    partial = apply_transfer()
    assert partial['object_count'] == 1 and partial['remaining_bytes'] == 20
    complete(ready_ids[2])
    assert apply_transfer() == dict(object_count=0, size_bytes=0,
                                    progress_bytes=0, remaining_bytes=0)
    with root(engine) as (connection, current):
        assert not private_reader.configure(connection, current, demote=True)['enabled']

    # Commit a real reservation or completion from a separate connection
    # between every two shared turns. Never re-open completed objects.
    pressure_ids = []
    with factory.begin() as session:
        for i in range(7):
            size = 1024 if i % 2 == 0 else 128 * 1024**2
            wave_id = primary_waves[i % len(primary_waves)]
            obj = main.ObjectRecord(source_id=source_id, wave_id=wave_id,
                object_key=f'continuous-claims-{i}', size_bytes=size, state='RESTORED',
                is_current_revision=True, restored_at=rm.now())
            session.add(obj)
            session.flush()
            pressure_ids.append(obj.id)
            session.add(main.TransferQueueItem(source_id=source_id, wave_id=wave_id,
                object_id=obj.id, size_bytes=size, state='READY', priority_score=10,
                available_at=rm.now()))
    actions = []
    for first, second in zip(pressure_ids[::2], pressure_ids[1::2]):
        actions.extend([lambda oid=first: claim(oid, 1), lambda oid=second: claim(oid, 2),
                        lambda oid=first: complete(oid), lambda oid=second: complete(oid)])
    actions.extend([lambda: claim(pressure_ids[-1], 1), lambda: complete(pressure_ids[-1])])
    refreshed = _recover_inputs(engine, sources, owner['generation'], monkeypatch, actions)
    with root(engine) as (connection, current):
        assert backlog.source_total(connection, current, source_id)['object_count'] == 0
    assert rm.consume(engine, batch_size=40, _flight_scope=owner['generation'],
                      _flight_refresh=True)['flight_scope']['phase'] == 'INACTIVE'
    recovered = _build_scope(engine, None, monkeypatch, queue_object_id, ready_id,
                             task_id, inject=False)
    assert recovered['generation'] == refreshed
    assert recovered['generation'] != owner['generation']
    assert recovered['source_version'] > owner['source_version']
    end = rm.now().replace(microsecond=0)
    for offset in ((60, 30, 0) if check_replacement else (0,)):
        now = end - timedelta(seconds=offset)
        monkeypatch.setattr(main, 'utcnow', lambda value=now: value)
        with factory() as session:
            legacy = main.flight_board(source_id=None, run_id=None, project_id=None,
                                       session=session)
        with root(engine) as (connection, current):
            receipt = comparisons.compare(connection, current, legacy=legacy,
                                          now=now, source_id=None)
            assert receipt['state'] == 'MATCH', receipt
            assert not private_reader.enabled(connection, current)
            if check_replacement:
                connection.execute(comparisons.receipts.update().where(
                    comparisons.receipts.c.tenant_id == current['tenant_id'],
                    comparisons.receipts.c.receipt_id == receipt['receipt_id']).values(compared_at=now))
    if check_replacement:
        assert sum(w['total_files'] for w in legacy['waves']) > sum(w['total_files'] for w in expected['waves'])
        with root(engine) as (connection, current):
            connection.execute(update(rm.control).where(rm.control.c.id == 1).values(updated_at=rm.now()))
            replacement = publications.promote(connection, current)
            assert private_reader.configure(connection, current, promote=True)['enabled']
        check_replacement(replacement['source_version'], legacy)
        stack.close()
        with root(engine) as (connection, current):
            assert not private_reader.configure(connection, current, demote=True)['enabled']

    # A shared turn that actually applies a source change must invalidate the
    # point even though empty directory rotations preserved it earlier.
    with factory.begin() as session:
        session.get(main.Source, second_source_id).name = 'changed-during-handoff'
    shared_turn = rm.consume(engine, batch_size=40, _flight_handoff=True)
    assert shared_turn['processed'] and not shared_turn['scan_only']
    assert shared_turn['version'] > owner['source_version']
    with root(engine) as (connection, current):
        with pytest.raises(raw.Unavailable, match='OWNER_NOT_READY'):
            publications.promote(connection, current)

    # Same owner and state, but priority is part of the projected packet.
    with engine.begin() as writer:
        assert writer.execute(update(main.TransferQueueItem)
            .where(main.TransferQueueItem.object_id == queue_object_id)
            .values(priority_score=33)).rowcount == 1
    changed = rm.consume(engine, batch_size=40, _flight_handoff=True)
    assert changed['processed'] and not changed.get('flight_unchanged_queue')
    assert changed['version'] > shared_turn['version']

    # Revocation is itself a captured change and must bypass the reader.
    with factory.begin() as writer:
        writer.execute(update(main.ConsoleSession).where(
            main.ConsoleSession.token_hash == main.hash_opaque_token('timeline-viewer')
        ).values(revoked_at=rm.now()))
    with engine.connect() as connection:
        assert rm.capture_namespace.pending(connection, rm.state(connection)['tenant_id'],
                                            entity_type='console_sessions')
    with monkeypatch.context() as http:
        http.setattr(main, 'SessionLocal', factory)
        http.setattr(main, 'web_auth_settings', load_web_auth_settings({
            'RAIJIN_WEB_AUTH_MODE': 'local', 'RAIJIN_WEB_BIND_HOST': '127.0.0.1',
            'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED': 'false'}))
        from fastapi.testclient import TestClient
        client = TestClient(main.app)
        client.cookies.set(main.CONSOLE_SESSION_COOKIE, 'timeline-viewer')
        assert client.get('/api/flight-board?managed_read=true').status_code == 401
