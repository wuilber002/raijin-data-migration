import json
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import event, select, update

from app import console_flight_scope_builds as builds
from app import console_flight_scope_labels as labels
from app import console_flight_scope_waves as scope
from app import console_source_raw_epochs as raw
from test_console_flight_scope_waves import CURRENT, setup


def install(engine):
    from app import console_read_facts as facts
    with engine.begin() as connection:
        facts.panel_jobs.create(connection, checkfirst=True)
        labels.install(connection)
        builds.install(connection)


def test_only_exact_lease_extensions_can_follow_capacity():
    from datetime import timedelta
    from app import console_read_models as rm
    at = rm.now()
    row = dict(id=15, source_id=1, wave_id=2, object_id=7, state='LEASED',
               size_bytes=128, available_at=at, attempts=1, priority_score=45,
               retry_at=None, restore_expires_at=None, lease_expires_at=at+timedelta(minutes=5))
    def encode(**changes):
        return rm._encode_payload('transfer_queue_items', {**row, **changes})

    before = encode()
    later = encode(lease_expires_at=at+timedelta(minutes=6))
    assert builds._lease_extension(before, later, 15)
    assert not builds._lease_extension(before, later, 16)
    assert not builds._lease_extension(later, before, 15)
    for change in (dict(state='READY'), dict(state='TRANSFERRED'), dict(attempts=2),
                   dict(priority_score=46), dict(restore_expires_at=at), dict(source_id=2),
                   dict(wave_id=3), dict(object_id=8), dict(lease_expires_at=None)):
        assert not builds._lease_extension(encode(**change), later, 15)
    for change in (dict(board_queue_input=None), dict(completion_input=None),
                   dict(queue_owner_mismatch=True), dict(lease_expires_at='invalid')):
        assert not builds._lease_extension({**before, **change}, {**later, **change}, 15)


def test_copy_progress_rejects_state_identity_and_timing_changes():
    from app import console_panel_routing as routing
    from app import console_read_models as rm
    row = dict.fromkeys(rm.OBJECT_FIELDS)
    row.update(id=10, source_id=1, wave_id=2, state='TRANSFERRING',
               is_current_revision=True, size_bytes=80, transfer_elapsed_seconds=0.,
               transfer_progress_bytes=0, transfer_rate_mbps=0.)
    before = rm._encode_payload('objects', row)
    row.update(transfer_progress_bytes=10, transfer_elapsed_seconds=1.5,
               transfer_progress_at=rm.now(), transfer_rate_mbps=2.)
    after = rm._encode_payload('objects', row)
    assert routing.copy_checkpoint(before, after)
    assert routing.progress_mode('objects', before, after) == 'copy_checkpoint'
    assert not routing.copy_checkpoint(after, before)
    restarted = rm._encode_payload('objects', {**row, 'transfer_progress_bytes': 20,
                                              'transfer_elapsed_seconds': 0.5})
    assert not routing.copy_checkpoint(after, restarted)
    assert routing.progress_mode('objects', after, restarted) is None
    for change in (dict(state='TRANSFERRED'), dict(source_id=2), dict(wave_id=1),
                   dict(transfer_progress_bytes=81), dict(size_bytes=81),
                   dict(transfer_started_at=rm.now()), dict(restore_expires_at=rm.now())):
        assert not routing.copy_checkpoint(before, rm._encode_payload('objects', {**row, **change}))
    for change in (dict(completion_input=None), dict(e=42), dict(unknown=True)):
        assert not routing.copy_checkpoint(before, {**after, **change})


@pytest.mark.parametrize(('arguments', 'expected'), [
    ({}, ('GLOBAL', 0, [1, 2, 3])),
    ({'source_id': 10}, ('SOURCE', 10, [1, 2])),
    ({'run_id': 100}, ('RUN', 100, [1])),
    ({'project_id': 7}, ('PROJECT', 7, [1, 2])),
])
def test_admits_exact_applied_scope_without_public_approval(arguments, expected):
    engine = setup(); install(engine)
    statements = []
    event.listen(engine, 'before_cursor_execute',
                 lambda _c, _cursor, statement, _params, _context, _many:
                 statements.append(statement.lower()))
    with engine.begin() as connection:
        value = builds.begin(connection, CURRENT, **arguments)

    kind, identity, wave_ids = expected
    assert (value['scope_type'], value['scope_id']) == (kind, identity)
    assert [item['wave_id'] for item in value['membership']] == wave_ids
    assert value['phase'] == 'ADMITTED'
    assert value['state'] == 'BUILDING'
    assert value['source_version'] == CURRENT['version']
    assert value['truncated'] is False
    assert not any((' from waves ' in statement
                    or ' from objects ' in statement
                    or ' from transfer_queue_items ' in statement)
                   for statement in statements)


def test_session_renewal_follows_only_unsealed_progress_and_never_masks_material_work():
    from app import console_read_models as rm
    engine = setup(); install(engine)
    now = rm.now()
    fields = dict(issued_at=now - timedelta(hours=1), last_seen_at=now - timedelta(minutes=2),
                  expires_at=now + timedelta(hours=1), idle_expires_at=now + timedelta(minutes=5),
                  revoked_at=None, projection_tenant=CURRENT['tenant_id'])
    key = ('console_sessions', 7)
    signal = dict(entity_type=key[0], entity_id=7, source_id=None,
                  previous_source_id=None, bootstrap=False)
    before = rm._encode_payload(key[0], fields)
    after = rm._encode_payload(key[0], dict(fields, last_seen_at=now,
                                           idle_expires_at=now + timedelta(minutes=15)))
    with engine.begin() as connection:
        generation = builds.begin(connection, CURRENT, source_id=10)['generation']

        def follow(value=after, prior=before, item=signal, mixed=False):
            ledger = {key: value}
            selected = [item]
            if mixed:
                ledger['waves', 2] = {'s': 10}
                selected.append(dict(signal, entity_type='waves', entity_id=2, source_id=10))
            return builds.follow_copy_progress(connection, CURRENT, generation, selected,
                dict(ledger=ledger, previous={key: rm.dumps(prior)}))

        connection.execute(update(builds.builds).values(phase='LANE', lane_state='BUILDING'))
        assert not follow()
        connection.execute(update(builds.builds).values(phase='CAPACITY', lane_state='PENDING'))
        assert not follow(mixed=True)
        assert not follow(prior=None)
        assert not follow(item=dict(signal, bootstrap=True))
        assert not follow(item=dict(signal, previous_source_id=10))
        assert not follow(rm._encode_payload(key[0], dict(fields, revoked_at=now)))
        for diff in (dict(session_seen_at='bad'), dict(session_seen_at=before['session_seen_at']),
                     dict(session_issued_at=now.isoformat()), dict(session_active=False),
                     dict(auth_expires_at=now.isoformat()), dict(extra=True)):
            assert not follow(dict(after, **diff))
        assert follow()
        assert not follow()


@pytest.mark.parametrize('phase', ['REFERENCES', 'CAPACITY'])
def test_mixed_ready_and_copy_progress_must_be_exact_and_unsealed(phase):
    from app import console_read_models as rm
    engine = setup(); install(engine)
    queue = ('transfer_queue_items', 7)
    obj = ('objects', 10)
    signals = [dict(entity_type=k, entity_id=i, source_id=10, previous_source_id=10,
                    bootstrap=False) for k, i in (obj, queue)]
    ready = dict(id=7, source_id=10, object_id=9, wave_id=1, size_bytes=10,
                 state='READY', priority_score=25, available_at=rm.now(),
                 retry_at=None, restore_expires_at=None)
    copying = dict.fromkeys(rm.OBJECT_FIELDS)
    copying.update(id=10, source_id=10, wave_id=1, state='TRANSFERRING',
                   is_current_revision=True, size_bytes=80, transfer_elapsed_seconds=0.,
                   transfer_progress_bytes=0, transfer_rate_mbps=0.)
    previous = {key: rm.dumps(rm._encode_payload(key[0], row))
                for key, row in ((queue, ready), (obj, copying))}
    copying.update(transfer_progress_bytes=10, transfer_elapsed_seconds=1.5,
                   transfer_progress_at=rm.now(), transfer_rate_mbps=2.)
    with engine.begin() as connection:
        owner = builds.begin(connection, CURRENT, source_id=10)
        def advance(**changes):
            ledger = {obj: rm._encode_payload(obj[0], copying),
                      queue: rm._encode_payload(queue[0], {**ready, **changes})}
            return builds.follow_copy_progress(connection, CURRENT, owner['generation'],
                                               signals, dict(ledger=ledger, previous=previous))

        assert not advance()
        connection.execute(update(builds.builds).values(phase='LANE', lane_state='BUILDING'))
        assert not advance()
        connection.execute(update(builds.builds).values(phase=phase, lane_state='PENDING'))
        for delta in (dict(priority_score=26), dict(state='LEASED'), dict(state='TRANSFERRED'),
                      dict(restore_expires_at=rm.now()), dict(retry_at=rm.now()), dict(object_id=8)):
            assert not advance(**delta)
        signals[-1]['previous_source_id'] = 11
        assert not advance()
        signals[-1]['previous_source_id'] = 10
        assert advance()
        assert not advance()


def test_panel_handoff_follows_only_current_unsealed_owner_and_rolls_back():
    engine = setup(); install(engine)
    with engine.begin() as connection:
        job = builds.begin(connection, CURRENT, source_id=10)
        generation = job['generation']
        def advance():
            return builds.follow_copy_progress(connection, CURRENT, generation, [], {'ledger': {}})

        assert not advance()  # scope not yet started
        connection.execute(update(builds.builds).values(phase='LANE', lane_state='BUILDING'))
        assert not advance()
        connection.execute(update(builds.builds).values(phase='CAPACITY', lane_state='PENDING'))
        point = connection.begin_nested()
        assert advance()
        assert not advance()  # same revision cannot be advanced twice
        for table in (builds.builds, labels.labels):
            assert connection.scalar(select(table.c.source_version)) == CURRENT['version'] + 1
        point.rollback()
        for table in (builds.builds, labels.labels):
            assert connection.scalar(select(table.c.source_version)) == CURRENT['version']
        connection.execute(builds.heads.delete())
        assert not advance()


def test_reuses_identical_point_and_preserves_prior_build_on_new_version():
    engine = setup(); install(engine)
    with engine.begin() as connection:
        first = builds.begin(connection, CURRENT, source_id=10)
        same = builds.begin(connection, CURRENT, source_id=10)
        assert same['generation'] == first['generation']

        newer = dict(CURRENT, version=2)
        second = builds.begin(connection, newer, source_id=10)
        assert second['generation'] != first['generation']
        assert connection.scalar(select(builds.builds.c.generation).where(
            builds.builds.c.generation == first['generation'])) == first['generation']
        assert builds.current(connection, newer,
                              source_id=10)['generation'] == second['generation']


def test_worker_step_skips_superseded_head_and_stops_at_scope_done():
    engine = setup(); install(engine)
    with engine.begin() as connection:
        connection.execute(scope.waves.delete())
        first = builds.begin(connection, CURRENT)
        newer = dict(CURRENT, version=2)
        assert builds.worker_turn(connection, newer, first['generation'], 2) == {
            'used': 0, 'phase': 'STALE', 'done': False}
        active = builds.begin(connection, newer)
        assert builds.worker_turn(connection, newer, first['generation'], 2) == {
            'used': 0, 'phase': 'INACTIVE', 'done': False}
        with pytest.raises(ValueError):
            builds.worker_turn(connection, newer, active['generation'], 1)
        for phase in ('ADMITTED', 'CAPACITY', 'LANE', 'DTO', 'VERIFY'):
            result = builds.worker_turn(connection, newer, active['generation'], 2)
            assert result['owner_phase'] == phase
            assert result['done'] == (phase == 'VERIFY')
            assert result['used'] == 1
        assert builds.worker_turn(connection, newer, active['generation'], 2)['used'] == 0


@pytest.mark.parametrize('args', [{}, {'source_id': 10}, {'run_id': 100}, {'project_id': 7}])
def test_refresh_keeps_scope_and_checks_membership_budget_and_coverage(monkeypatch, args):
    from app import console_source_raw_closure as closure
    engine = setup(); install(engine)
    with engine.begin() as connection:
        first = builds.begin(connection, CURRENT, **args)
        newer = dict(CURRENT, version=2)
        def refresh(limit=40):
            return builds.worker_turn(connection, newer, first['generation'], limit, refresh=True)

        assert refresh(2)['phase'] == 'DEFERRED'
        monkeypatch.setattr(closure, 'ready', lambda *_: False)
        assert refresh()['phase'] == 'CLOSURE_CHANGED'
        monkeypatch.setattr(closure, 'ready', lambda *_: True)
        with connection.begin_nested() as rollback:
            connection.execute(scope.waves.delete())
            assert refresh()['phase'] == 'MEMBERSHIP_CHANGED'
            rollback.rollback()
        assert builds.current(connection, newer, **args)['generation'] == first['generation']
        result = refresh()
        assert result['phase'] == 'READMITTED'
        assert refresh()['phase'] == 'INACTIVE'
        active = builds.current(connection, newer, **args)
        assert active['generation'] == result['generation'] != first['generation']
        assert active['membership'] == first['membership']
        assert active['source_version'] == newer['version']


def test_finished_scope_signals_staleness_without_pending_queue_notification():
    engine = setup(); install(engine)
    with engine.begin() as connection:
        connection.execute(scope.waves.delete())
        generation = builds.begin(connection, CURRENT)['generation']
        for _ in range(5):
            builds.worker_turn(connection, CURRENT, generation, 2)
        assert builds.worker_turn(connection, CURRENT, generation, 2)['phase'] == 'INACTIVE'
        newer = dict(CURRENT, version=2)
        assert builds.worker_turn(connection, newer, generation, 2)['phase'] == 'STALE'
        assert builds.current(connection, newer)['generation'] == generation
        result = builds.worker_turn(connection, newer, generation, 2, refresh=True, renew=True)
        assert result['phase'] == 'READMITTED'
        assert result['generation'] != generation
        assert builds.worker_turn(connection, newer, generation, 2)['phase'] == 'INACTIVE'


def test_only_producer_yields_to_due_panels_before_lane():
    from app import console_read_facts as facts
    engine = setup(); install(engine)
    with engine.begin() as connection:
        connection.execute(scope.waves.delete())
        generation = builds.begin(connection, CURRENT)['generation']
        assert builds.worker_turn(connection, CURRENT, generation, 2)['phase'] == 'CAPACITY'
        due = datetime(2020, 1, 1, tzinfo=timezone.utc)
        connection.execute(facts.panel_jobs.insert().values(tenant_id=CURRENT['tenant_id'],
            family='transfer-queue', scope_id=0, queued_at=due, due_at=due,
            attempts=0, requested_version=CURRENT['version']))
        assert builds.worker_turn(connection, CURRENT, generation, 2)['phase'] == 'PANEL_PENDING'
        assert builds.capacity_turn(connection, CURRENT, generation, 2)['phase'] == 'LANE'
        assert connection.scalar(select(facts.panel_jobs.c.family)) == 'transfer-queue'


def test_reuse_backfills_missing_frozen_label():
    engine = setup(); install(engine)
    with engine.begin() as connection:
        first = builds.begin(connection, CURRENT, source_id=10)
        connection.execute(labels.labels.delete().where(
            labels.labels.c.generation == first['generation']))
        reused = builds.begin(connection, CURRENT, source_id=10)
        saved = labels.get(connection, CURRENT,
            generation=first['generation'])
    assert reused['generation'] == first['generation']
    assert saved['source_name'] == 'source'


def test_membership_order_and_owner_are_frozen_independently_from_scope_rows():
    engine = setup(); install(engine)
    with engine.begin() as connection:
        value = builds.begin(connection, CURRENT)
        connection.execute(scope.waves.update().where(
            scope.waves.c.wave_id == 1).values(source_id=99))
        stored = builds.current(connection, CURRENT)
    assert stored['membership'] == value['membership']
    assert stored['membership'][0] == {'wave_id': 1, 'source_id': 10}


def test_corrupt_or_partial_storage_fails_closed():
    engine = setup()
    with engine.begin() as connection:
        builds.heads.create(connection)
        with pytest.raises(raw.Unavailable, match='STORAGE_INCOMPATIBLE'):
            builds.preflight(connection)

    engine = setup(); install(engine)
    with engine.begin() as connection:
        value = builds.begin(connection, CURRENT)
        connection.execute(builds.builds.update().where(
            builds.builds.c.generation == value['generation']).values(
                membership_json=json.dumps([{'wave_id': 1,
                                             'source_id': 10},
                                            {'wave_id': 1,
                                             'source_id': 10}])))
        with pytest.raises(raw.Unavailable, match='MEMBERSHIP_INCOMPATIBLE'):
            builds.current(connection, CURRENT)


def test_invalid_scope_is_rejected_before_enrollment():
    engine = setup(); install(engine)
    with engine.begin() as connection:
        with pytest.raises(ValueError, match='Invalid private'):
            builds.begin(connection, CURRENT, source_id=10, project_id=7)


def test_reference_turn_stops_before_capacity_and_advances_one_member(monkeypatch):
    engine = setup(); install(engine)
    execution = 'b' * 32
    from app import console_source_raw_closure as closure
    from app import console_flight_board_reference_jobs as references
    monkeypatch.setattr(closure, 'receipt',
        lambda _connection, _current, _source: {'execution_id': execution})

    def residual(_connection, _current, target, _remaining, *, _scope_receipt):
        assert _scope_receipt['execution_id'] == execution
        phase = ('OBJECTS_COMPARED' if len(target) == 2 else
                 'ATTEMPTS_COMPARED' if target[2] == 'attempts' else
                 'TASKS_COMPARED')
        return {'phase': phase, 'used': 2,
                'coverage_verified': False, 'reader_approved': False}
    monkeypatch.setattr(references, 'residual_turn', residual)
    monkeypatch.setattr(builds, '_recheck',
        lambda *_args: {'phase': 'REFERENCES_DONE', 'used': 3})

    with engine.begin() as connection:
        job = builds.begin(connection, CURRENT, run_id=100)
        phases = []
        state = dict(CURRENT)
        for step in range(6):
            if step in (1, 3, 4):
                assert builds.follow_copy_progress(connection, state, job['generation'], [], {'ledger': {}})
                state['version'] += 1
            result = builds.reference_turn(connection, state,
                                           job['generation'], 8)
            phases.append(result['phase'])

        stored = builds.current(connection, state, run_id=100)
        assert stored['source_version'] == CURRENT['version'] + 3
        assert stored['generation'] == job['generation']
        child = connection.execute(select(builds.member_rows).where(
            builds.member_rows.c.generation == job['generation'])).mappings().one()

    assert phases == ['OBJECTS', 'OBJECTS_COMPARED', 'ATTEMPTS_COMPARED',
                      'TASKS_COMPARED', 'REFERENCES_DONE', 'CAPACITY']
    assert stored['phase'] == 'CAPACITY'
    assert child['state'] == 'READY' and child['phase'] == 'DONE'
    assert child['execution_id'] == execution


def test_reference_turn_refuses_changed_source_closure(monkeypatch):
    engine = setup(); install(engine)
    from app import console_source_raw_closure as closure
    receipts = iter(({'execution_id': 'b' * 32},
                     {'execution_id': 'c' * 32}))
    monkeypatch.setattr(closure, 'receipt',
                        lambda *_args: next(receipts))
    with engine.begin() as connection:
        job = builds.begin(connection, CURRENT, run_id=100)
        builds.reference_turn(connection, CURRENT, job['generation'], 8)
        with pytest.raises(raw.Unavailable, match='CLOSURE_CHANGED'):
            builds.reference_turn(connection, CURRENT, job['generation'], 8)


def test_capacity_turn_calibrates_each_source_once_and_stops_before_lane(
        monkeypatch):
    engine = setup(); install(engine)
    execution = 'b' * 32
    capacity_generation = 'c' * 32
    from app import console_source_raw_closure as closure
    from app import console_flight_board_reference_jobs as references
    from app import console_source_series_inputs as capture
    from app import console_flight_source_capacity as capacity

    monkeypatch.setattr(closure, 'receipt',
                        lambda *_args: {'execution_id': execution})
    monkeypatch.setattr(references, 'residual_turn', lambda *_args, **_kwargs: {
        'phase': ('OBJECTS_COMPARED' if len(_args[2]) == 2 else
                  'ATTEMPTS_COMPARED' if _args[2][2] == 'attempts' else
                  'TASKS_COMPARED'), 'used': 2})
    monkeypatch.setattr(builds, '_recheck',
                        lambda *_args: {'phase': 'REFERENCES_DONE', 'used': 3})

    capture_sealed = {'value': False}
    capacity_done = {'value': False}
    starts = []
    monkeypatch.setattr(capture, '_head', lambda *_args: None)
    monkeypatch.setattr(capture, 'begin', lambda _c, _s, source_id: (
        starts.append(source_id) or {'generation': capacity_generation}))
    monkeypatch.setattr(capture, '_get', lambda *_args: {
        'source_id': 10, 'source_version': 1,
        'state': 'SEALED' if capture_sealed['value'] else 'CAPTURING'})
    monkeypatch.setattr(capture, 'advance', lambda *_args, **_kwargs: (
        capture_sealed.__setitem__('value', True) or 2))
    monkeypatch.setattr(capacity, 'begin_from_capture', lambda *_args,
                        **_kwargs: capacity_generation)
    monkeypatch.setattr(capacity, '_get', lambda *_args: {
        'source_id': 10, 'source_version': 1,
        'state': 'DONE' if capacity_done['value'] else 'BUILDING',
        'data': {'configured': 100.0}})
    monkeypatch.setattr(capacity, 'advance_generation',
        lambda *_args: (capacity_done.__setitem__('value', True) or 2, True))
    monkeypatch.setattr(capacity, 'result', lambda *_args: {
        'source_id': 10, 'source_version': 1,
        'sampled_at': datetime(2026, 12, 19, tzinfo=timezone.utc),
        'profile': {'effective_mbps': 80.0,
                    'basis': 'DURABLE_LANE_HISTORY'}})

    with engine.begin() as connection:
        job = builds.begin(connection, CURRENT, source_id=10)
        while builds.current(connection, CURRENT,
                             source_id=10)['phase'] != 'CAPACITY':
            builds.reference_turn(connection, CURRENT, job['generation'], 8)
        phases = [builds.capacity_turn(
            connection, CURRENT, job['generation'], 8)['phase']
            for _ in range(6)]
        stored = builds.current(connection, CURRENT, source_id=10)
        sources = list(connection.execute(select(builds.source_rows).where(
            builds.source_rows.c.generation == job['generation'])).mappings())

    assert starts == [10]
    assert phases == ['CAPTURE_STARTED', 'CAPTURE_READY', 'CAPACITY_STARTED',
                      'CAPACITY', 'CAPACITY_READY', 'LANE']
    assert stored['phase'] == 'LANE'
    assert len(sources) == 1
    assert sources[0]['state'] == 'READY'
    assert sources[0]['configured_mbps'] == 100.0
    assert sources[0]['effective_mbps'] == 80.0


def test_lane_turn_starts_one_exact_cohort_and_waits_for_idle(monkeypatch):
    engine = setup(); install(engine)
    lane_generation = 'd' * 32
    from app import console_flight_lane_builds as lane
    from app import console_flight_queue_frames as frames
    from app import console_flight_idle_builds as idle
    from app import console_completion_geometry as geometry
    from app import console_completion_queue_links as links
    from app import console_flight_board_requests as requests
    from app import console_read_facts as facts

    with engine.begin() as connection:
        job = builds.begin(connection, CURRENT, source_id=10)
        connection.execute(update(builds.member_rows).where(
            builds.member_rows.c.generation == job['generation']).values(
                execution_id='b' * 32, state='READY', phase='DONE'))
        connection.execute(update(builds.source_rows).where(
            builds.source_rows.c.generation == job['generation']).values(
                capacity_generation='c' * 32, state='READY', phase='DONE',
                configured_mbps=100., effective_mbps=80.,
                basis='DURABLE_LANE_HISTORY', sampled_at=datetime(
                    2026, 12, 19, tzinfo=timezone.utc)))
        connection.execute(update(builds.builds).where(
            builds.builds.c.generation == job['generation']).values(
                phase='LANE'))

    monkeypatch.setattr(geometry, 'ready', lambda *_args: True)
    monkeypatch.setattr(links, 'ready', lambda *_args: True)
    monkeypatch.setattr(idle, 'attached_admission_available',
                        lambda *_args: True)
    monkeypatch.setattr(requests, '_wave_name',
                        lambda _c, _s, _source, wave_id: f'wave-{wave_id}')
    started = []

    def begin_lane(connection, _state, wave_ids, _basis):
        started.append(list(wave_ids))
        now = datetime.now(timezone.utc)
        connection.execute(facts.panel_jobs.insert().values(
            tenant_id='tenant-a', family=lane.FAMILY, scope_id=0,
            queued_at=now, due_at=now, attempts=0, error_code=None,
            requested_version=1, first_requested_version=None))
        return lane_generation

    def begin_idle(connection, _state, _generation):
        now = datetime.now(timezone.utc)
        connection.execute(facts.panel_jobs.insert().values(
            tenant_id='tenant-a', family=idle.FAMILY, scope_id=0,
            queued_at=now, due_at=now, attempts=0, error_code=None,
            requested_version=1, first_requested_version=None))

    monkeypatch.setattr(frames, 'begin', begin_lane)
    monkeypatch.setattr(idle, 'begin_attached', begin_idle)
    monkeypatch.setattr(lane, '_get', lambda *_args: {'state': 'DONE'})
    monkeypatch.setattr(idle, 'advance', lambda *_args: (1, True))
    monkeypatch.setattr(idle, 'attached_results', lambda *_args: [{}])

    with engine.begin() as connection:
        first = builds.lane_turn(connection, CURRENT, job['generation'], 8)
        second = builds.lane_turn(connection, CURRENT, job['generation'], 8)
        stored = builds.current(connection, CURRENT, source_id=10)

    assert started == [[1, 2]]
    assert first['phase'] == 'LANE_STARTED'
    assert second['phase'] == 'DTO'
    assert stored['phase'] == 'DTO'
    assert stored['lane_state'] == 'DONE'
    assert stored['lane_generation'] == lane_generation


def test_lane_turn_restarts_only_expired_active_capacity(monkeypatch):
    engine = setup(); install(engine)
    from app import console_read_models as rm
    old = datetime(2026, 12, 19, 0, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(rm, 'now', lambda: old.replace(minute=1))
    with engine.begin() as connection:
        job = builds.begin(connection, CURRENT, run_id=100)
        connection.execute(update(builds.member_rows).where(
            builds.member_rows.c.generation == job['generation']).values(
                execution_id='b' * 32, state='READY', phase='DONE'))
        connection.execute(update(builds.source_rows).where(
            builds.source_rows.c.generation == job['generation']).values(
                capacity_generation='c' * 32, state='READY', phase='DONE',
                configured_mbps=100., effective_mbps=80.,
                basis='ACTIVE_SNAPSHOT', sampled_at=old))
        connection.execute(update(builds.builds).where(
            builds.builds.c.generation == job['generation']).values(
                phase='LANE'))
        result = builds.lane_turn(connection, CURRENT, job['generation'], 8)
        stored = builds.current(connection, CURRENT, run_id=100)
        source = connection.execute(select(builds.source_rows).where(
            builds.source_rows.c.generation == job['generation'])).mappings().one()

    assert result['phase'] == 'CAPACITY_REFRESH_REQUIRED'
    assert stored['phase'] == 'CAPACITY'
    assert stored['lane_state'] == 'PENDING'
    assert source['state'] == 'WAITING' and source['phase'] == 'PENDING'
    assert source['capacity_generation'] is None


def test_dto_turn_uses_owned_execution_and_advances_one_unit(monkeypatch):
    engine = setup(); install(engine)
    lane_generation = 'd' * 32
    execution = 'b' * 32
    from app import console_flight_private_dto_builds as dto_builds
    with engine.begin() as connection:
        dto_builds.install(connection)
    basis = json.dumps({
        'tenant': 'tenant-a', 'generation': CURRENT['generation'],
        'version': 1, 'configured_mbps': 0.,
        'rates': [[10, 80., 'DURABLE_LANE_HISTORY']],
        'waves': [[1, 10, 'wave-1']]}, sort_keys=True,
        separators=(',', ':'))
    with engine.begin() as connection:
        job = builds.begin(connection, CURRENT, run_id=100)
        connection.execute(update(builds.member_rows).where(
            builds.member_rows.c.generation == job['generation']).values(
                execution_id=execution, state='READY', phase='DONE'))
        connection.execute(update(builds.source_rows).where(
            builds.source_rows.c.generation == job['generation']).values(
                capacity_generation='c' * 32, state='READY', phase='DONE',
                configured_mbps=100., effective_mbps=80.,
                basis='DURABLE_LANE_HISTORY', sampled_at=datetime(
                    2026, 12, 19, tzinfo=timezone.utc)))
        connection.execute(update(builds.builds).where(
            builds.builds.c.generation == job['generation']).values(
                phase='DTO', lane_generation=lane_generation,
                lane_state='DONE', basis_json=basis))
        assert builds.execution(connection, CURRENT, lane_generation,
                                10, 1) == execution

    calls = []
    def begin_dto(connection, _state, lane_id, owner_id):
        calls.append(('begin', lane_id, owner_id))
        connection.execute(dto_builds.builds.insert().values(
            tenant_id='tenant-a', generation=lane_id,
            protocol=dto_builds.PROTOCOL,
            root_generation=CURRENT['generation'], source_version=1,
            sampled_at=datetime(2026, 12, 19, tzinfo=timezone.utc),
            state='BUILDING', phase='WAVES', wave_after=0,
            observed_after=0, forecast_after=0, wave_count=0,
            observed_pages=0, forecast_pages=0,
            materials_digest=dto_builds.INITIAL_DIGEST,
            manifest_json=None, error_code=None))
        return {'phase': 'WAVES'}
    monkeypatch.setattr(dto_builds, 'begin_scope', begin_dto)
    monkeypatch.setattr(dto_builds, 'advance',
        lambda _c, _s, lane_id: (calls.append(('advance', lane_id)) or
            {'used': 1, 'done': True, 'phase': 'DONE'}))
    with engine.begin() as connection:
        first = builds.dto_turn(connection, CURRENT, job['generation'])
        result = builds.dto_turn(connection, CURRENT, job['generation'])
        stored = builds.current(connection, CURRENT, run_id=100)

    assert calls == [('begin', lane_generation, job['generation']),
                     ('advance', lane_generation)]
    assert first['phase'] == 'WAVES'
    assert result['phase'] == 'VERIFY'
    assert stored['phase'] == 'VERIFY'


def test_verify_turn_admits_then_completes_independent_check(monkeypatch):
    engine = setup(); install(engine)
    lane_generation = 'd' * 32
    from app import console_flight_private_dto_verifications as verification
    with engine.begin() as connection:
        verification.install(connection)
        job = builds.begin(connection, CURRENT, run_id=100)
        connection.execute(update(builds.member_rows).where(
            builds.member_rows.c.generation == job['generation']).values(
                execution_id='b' * 32, state='READY', phase='DONE'))
        connection.execute(update(builds.source_rows).where(
            builds.source_rows.c.generation == job['generation']).values(
                capacity_generation='c' * 32, state='READY', phase='DONE',
                configured_mbps=100., effective_mbps=80.,
                basis='DURABLE_LANE_HISTORY', sampled_at=datetime(
                    2026, 12, 19, tzinfo=timezone.utc)))
        basis = json.dumps({
            'tenant': 'tenant-a', 'generation': CURRENT['generation'],
            'version': 1, 'configured_mbps': 0.,
            'rates': [[10, 80., 'DURABLE_LANE_HISTORY']],
            'waves': [[1, 10, 'wave-1']]}, sort_keys=True,
            separators=(',', ':'))
        connection.execute(update(builds.builds).where(
            builds.builds.c.generation == job['generation']).values(
                phase='VERIFY', lane_generation=lane_generation,
                lane_state='DONE', basis_json=basis))

    calls = []
    def begin_verification(connection, _state, lane_id):
        calls.append(('begin', lane_id))
        connection.execute(verification.verifications.insert().values(
            tenant_id='tenant-a', generation=lane_id,
            protocol=verification.PROTOCOL,
            root_generation=CURRENT['generation'], state='VERIFYING',
            phase='WAVES', wave_after=0, observed_after=0,
            forecast_after=0, wave_count=0, observed_pages=0,
            forecast_pages=0,
            materials_digest='0' * 64, manifest_sha256='1' * 64,
            error_code=None))
        return {'phase': 'WAVES'}
    monkeypatch.setattr(verification, 'begin', begin_verification)
    monkeypatch.setattr(verification, 'advance',
        lambda _c, _s, lane_id: (calls.append(('advance', lane_id)) or
            {'used': 1, 'done': True, 'phase': 'DONE'}))
    with engine.begin() as connection:
        first = builds.verify_turn(connection, CURRENT, job['generation'])
        second = builds.verify_turn(connection, CURRENT, job['generation'])
        stored = builds.current(connection, CURRENT, run_id=100)

    assert calls == [('begin', lane_generation), ('advance', lane_generation)]
    assert first['phase'] == 'WAVES'
    assert second['phase'] == 'DONE' and second['done'] is True
    assert stored['state'] == 'DONE' and stored['phase'] == 'DONE'
