"""Real Root admission, frozen sparse inputs, resume, budgets and same-point P25."""
import json
import time

import pytest
from sqlalchemy import event, select, update

from app import console_read_models as rm, console_flight_capacity_builds as builds
from app import console_flight_capacity_inputs as inputs
from test_console_flight_lane_builds import coherent_model, unit
from test_console_flight_capacity_inputs import sample, owner
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_console_read_models import settle
from test_console_flight_lane_inputs import AT
from app import main


@pytest.fixture
def model(coherent_model):
    with coherent_model.begin() as c:
        rm.bootstrap.create(c); rm.changes.create(c)
        inputs.install(c); builds.install(c)
        c.execute(rm.bootstrap.insert().values(tenant_id='coherent', entity_type=inputs.RUNTIME, cursor_id=0, enumerated=True))
        inputs.prepare(c, rm.state(c), fresh=True)
        inputs.sync(c, rm.state(c), {('sources', 1): owner(1, 7), ('sources', 2): owner(2, 7),
            ('sources', 3): owner(3, 8), ('sources', 9): owner(9, None),
            (inputs.SOURCE, 1): sample(1, 10, 1), (inputs.SOURCE, 3): sample(3, 30, 1),
            (inputs.SOURCE, 7): sample(7, 70, 2), (inputs.SOURCE, 9): sample(9, 900, 3),
            (inputs.RUNTIME, 1): sample(1, 10), (inputs.RUNTIME, 3): sample(3, 30), (inputs.RUNTIME, 7): sample(7, 70)})
    return coherent_model


def start(engine, scope='PROJECT', **changes):
    # Keep exercising retained protocol1 checkpoints; new openings default to2.
    params = dict(scope=scope, project_id=7 if scope == 'PROJECT' else None, configured_mbps=0, prefix=False)
    params.update(changes)
    return unit(engine, lambda c, s: builds.begin(c, s, [2, 3], **params))


def replace(engine, changes):
    def run(c, s):
        builds.observe(c, s, changes)
        inputs.sync(c, s, changes)
        c.execute(update(rm.control).values(version=s['version']+1))
    unit(engine, run)


def finish(engine, generation, limit=2):
    phases = set()
    for _ in range(2000):
        def step(c, s):
            job = builds._get(c, s, generation); phases.add(job['phase'])
            if job['state'] == 'DONE':
                return builds.result(c, s, generation)
            used, done = builds.advance(c, s, limit)
            assert 1 <= used <= limit and not done
        result = unit(engine, step)
        if result is not None:
            return result, phases
    raise AssertionError('Capacity companion did not finish')


@pytest.mark.parametrize('scope', ['RUNTIME', 'PROJECT'])
@pytest.mark.parametrize('limit', [1, 8])
def test_cow_keeps_opening_membership_measurements_and_absent_holes(model, scope, limit):
    generation = start(model, scope)
    with pytest.raises(rm.ProjectionUnavailable):
        unit(model, lambda c, s: builds.result(c, s, generation))
    # Move OUT, move IN, delete, backfill holes and add above the frontier.
    changes = {('sources', 1): owner(1, 8), ('sources', 3): owner(3, 7), ('sources', 2): None,
        ('sources', 5): owner(5, 7), ('sources', 100): owner(100, 7),
        (inputs.SOURCE, 1): sample(1, 9999, 3, at=1000), (inputs.SOURCE, 3): None,
        (inputs.SOURCE, 2): sample(2, 9999, 1), (inputs.SOURCE, 100): sample(100, 9999, 1),
        (inputs.RUNTIME, 1): sample(1, 9999, at=1000), (inputs.RUNTIME, 3): None,
        (inputs.RUNTIME, 2): sample(2, 9999), (inputs.RUNTIME, 100): sample(100, 9999)}
    replace(model, changes)
    replace(model, {('sources', 1): owner(1, 9), (inputs.SOURCE, 1): None, (inputs.RUNTIME, 1): None})
    value, phases = finish(model, generation, limit)
    assert value['profile'] == dict(samples=3, p25_mbps=10., effective_mbps=10., scope=scope, basis=scope+'_LANE_MEASUREMENTS')
    assert value['source_version'] == 10 and value['point'] == generation
    assert phases == ({'CAPTURE', 'SAMPLES', 'DONE'} if scope == 'RUNTIME' else {'CAPTURE', 'MEMBER', 'SAMPLES', 'DONE'})
    # Once sealed, later traffic cannot change the immutable profile.
    replace(model, {(inputs.RUNTIME, 7): None, (inputs.SOURCE, 7): None})
    assert unit(model, lambda c, s: builds.result(c, s, generation)) == value


def test_capture_interleaved_with_updates_to_already_copied_and_pending_rows(model):
    generation = start(model)
    for _ in range(3):
        unit(model, lambda c, s: builds.advance(c, s, 1))
    replace(model, {('sources', 1): None, ('sources', 2): owner(2, 9), (inputs.SOURCE, 7): sample(7, 999, 3)})
    value, _ = finish(model, generation, 1)
    assert value['profile']['p25_mbps'] == 10 and value['profile']['samples'] == 3


def test_empty_and_positive_tiers_do_not_fabricate_fallback_or_zero(model):
    replace(model, {(inputs.RUNTIME, i): None for i in (1, 3, 7)})
    generation = start(model, 'RUNTIME')
    value, _ = finish(model, generation)
    assert value['profile'] is None


@pytest.mark.parametrize('count', [0, 1, 8, 360, 361])
def test_frozen_runtime_prefix_exact_boundary_and_configured_cap(model, count):
    replace(model, {(inputs.RUNTIME, i): None for i in (1, 3, 7)})
    replace(model, {(inputs.RUNTIME, i): sample(i, i) for i in range(1, count+1)})
    generation = start(model, 'RUNTIME', configured_mbps=50)
    value, _ = finish(model, generation, 8)
    if not count:
        assert value['profile'] is None
    else:
        expected = builds.sampling.percentile_25(list(range(max(1, count-359), count+1)))
        assert value['profile']['samples'] == min(count, 360)
        assert value['profile']['p25_mbps'] == expected
        assert value['profile']['effective_mbps'] == min(expected, 50)


def test_project_merges_global_samples_not_per_source_percentiles(model):
    replace(model, {(inputs.SOURCE, i): None for i in (1, 3, 7, 9)})
    replace(model, {(inputs.SOURCE, i): sample(i, i, 1 if i <= 361 else 2, at=i) for i in range(1, 401)})
    generation = start(model)
    value, _ = finish(model, generation, 8)
    assert value['profile']['samples'] == 360
    assert value['profile']['p25_mbps'] == builds.sampling.percentile_25(list(range(41, 401)))


@pytest.mark.parametrize('scope', ['RUNTIME', 'PROJECT'])
def test_invalid_opening_inputs_fail_closed_but_new_invalid_inputs_do_not_poison_frozen_point(model, scope):
    kind = inputs.RUNTIME if scope == 'RUNTIME' else inputs.SOURCE
    generation = start(model, scope)
    replace(model, {(kind, 1): {}, ('sources', 1): {}})
    value, _ = finish(model, generation)
    assert value['profile']['samples'] == 3


def test_existing_unknown_input_is_not_silently_counted_as_empty(model):
    replace(model, {(inputs.RUNTIME, 1): {}})
    generation = start(model, 'RUNTIME')
    before = unit(model, lambda c, s: list(c.execute(select(builds.jobs))))
    with pytest.raises(ValueError, match='Unknown applied'):
        unit(model, lambda c, s: builds.advance(c, s, 8))
    assert unit(model, lambda c, s: list(c.execute(select(builds.jobs)))) == before


def test_admission_is_atomic_and_requires_complete_global_same_project_metadata(model):
    for params in (dict(scope='PROJECT', project_id=8), dict(scope='FUTURE'), dict(configured_mbps=-1)):
        with pytest.raises((ValueError, rm.ProjectionUnavailable)):
            start(model, **params)
        with model.connect() as c:
            assert not list(c.execute(select(builds.jobs)))
            assert not list(c.execute(select(builds.lane.jobs)))
            assert not list(c.execute(select(rm.facts.panel_jobs)))
    with model.begin() as c:
        c.execute(update(inputs.replays).where(inputs.replays.c.entity_type == inputs.SOURCE).values(done=False))
    with pytest.raises(rm.ProjectionUnavailable): start(model)


def test_root_pause_and_deadline_rollback_complete_page(model):
    generation = start(model)
    before = unit(model, lambda c, s: list(c.execute(select(builds.jobs))))
    with pytest.raises(rm.ProjectionUnavailable):
        unit(model, lambda c, s: builds.advance(c, s, 1), seconds=-1)
    assert unit(model, lambda c, s: list(c.execute(select(builds.jobs)))) == before
    with model.begin() as c: c.execute(update(rm.control).values(state='PAUSED'))
    with pytest.raises(rm.ProjectionUnavailable):
        unit(model, lambda c, s: builds.advance(c, s, 1))
    with model.begin() as c: c.execute(update(rm.control).values(state='SHADOW'))
    assert finish(model, generation)[0]['profile']['samples'] == 3


def test_delayed_page_rolls_back_both_journal_and_checkpoint(model, monkeypatch):
    generation = start(model)
    original = builds._store
    def slow(c, s, job, kind, ids):
        original(c, s, job, kind, ids)
        c.info['console_projection_budget'] = (c.get_transaction(), time.monotonic()-1)
    monkeypatch.setattr(builds, '_store', slow)
    with pytest.raises(rm.ProjectionUnavailable): unit(model, lambda c, s: builds.advance(c, s, 1))
    with model.connect() as c:
        assert c.execute(select(builds.copies)).first() is None
        assert json.loads(c.scalar(select(builds.jobs.c.control_json)))['rows'] == 0


def test_lost_first_image_aborts_only_private_capacity_build(model):
    generation = start(model)
    def apply(c, s):
        c.info['console_projection_budget'] = (c.get_transaction(), time.monotonic()-1)
        builds.observe(c, s, {(inputs.SOURCE, 1): None})
        inputs.sync(c, s, {(inputs.SOURCE, 1): None})
    unit(model, apply)
    with model.connect() as c:
        assert c.scalar(select(builds.jobs.c.state)) == 'ABORTED'
        assert c.scalar(select(builds.lane.jobs.c.state)) == 'BUILDING'
        assert c.execute(select(inputs.observations).where(inputs.observations.c.entity_type == inputs.SOURCE, inputs.observations.c.entity_id == 1)).first() is None
    with pytest.raises(rm.ProjectionUnavailable): unit(model, lambda c, s: builds.result(c, s, generation))


def test_journal_quota_aborts_after_rollback_without_retaining_a_poison_queue_page(model, monkeypatch):
    generation = start(model)
    monkeypatch.setattr(builds, 'MAX_ROWS', 1)
    assert unit(model, lambda c, s: builds.advance(c, s, 8)) == (1, False)
    with model.connect() as c:
        assert c.execute(select(builds.copies)).first() is None
        assert c.scalar(select(builds.jobs.c.state)) == 'ABORTED'
        assert c.scalar(select(builds.jobs.c.error_code)) == 'CapacityQuotaExceeded'
        assert json.loads(c.scalar(select(builds.jobs.c.control_json)))['rows'] == 0
    assert unit(model, lambda c, s: builds.advance(c, s, 8)) == (1, True)
    with pytest.raises(rm.ProjectionUnavailable): unit(model, lambda c, s: builds.result(c, s, generation))
    replace(model, {('sources', 1): None})
    with model.connect() as c: assert c.execute(select(builds.copies)).first() is None


def test_cow_quota_still_aborts_before_ordinary_apply_overtakes_first_image(model, monkeypatch):
    start(model)
    monkeypatch.setattr(builds, 'MAX_ROWS', 1)
    replace(model, {('sources', 1): None, ('sources', 2): None})
    with model.connect() as c:
        assert c.scalar(select(builds.jobs.c.state)) == 'ABORTED'
        assert c.scalar(select(builds.jobs.c.error_code)) == 'CapacityQuotaExceeded'


def test_unit_budget_quota_preserves_the_last_committed_page(model, monkeypatch):
    start(model)
    monkeypatch.setattr(builds, 'MAX_ROWS', 1)
    assert unit(model, lambda c, s: builds.advance(c, s, 1)) == (1, False)
    with model.connect() as c:
        before = list(c.execute(select(builds.copies)))
        assert len(before) == 1 and c.scalar(select(builds.jobs.c.state)) == 'CAPTURING'
    assert unit(model, lambda c, s: builds.advance(c, s, 1)) == (1, False)
    with model.connect() as c:
        assert list(c.execute(select(builds.copies))) == before
        assert json.loads(c.scalar(select(builds.jobs.c.control_json)))['rows'] == 1
        assert c.scalar(select(builds.jobs.c.state)) == 'ABORTED'
    assert unit(model, lambda c, s: builds.advance(c, s, 1)) == (1, True)


def test_quota_mark_cannot_commit_partial_journal_or_selection(model, monkeypatch):
    generation = start(model)
    original = builds._store
    def after_write(*args):
        original(*args)
        raise builds.CapacityQuotaExceeded('private injected quota after partial page')
    monkeypatch.setattr(builds, '_store', after_write)
    before = unit(model, lambda c, s: c.scalar(select(builds.jobs.c.selection_json)))
    assert unit(model, lambda c, s: builds.advance(c, s, 8)) == (1, False)
    with model.connect() as c:
        assert c.execute(select(builds.copies)).first() is None
        assert c.scalar(select(builds.jobs.c.selection_json)) == before
        assert json.loads(c.scalar(select(builds.jobs.c.control_json)))['rows'] == 0
        assert c.scalar(select(builds.jobs.c.state)) == 'ABORTED'
    with pytest.raises(rm.ProjectionUnavailable): unit(model, lambda c, s: builds.result(c, s, generation))


def test_quota_mark_respects_root_deadline_instead_of_committing_after_it(model, monkeypatch):
    start(model)
    before = unit(model, lambda c, s: list(c.execute(select(builds.jobs))))
    def expired(c, *_args):
        c.info['console_projection_budget'] = (c.get_transaction(), time.monotonic()-1)
        raise builds.CapacityQuotaExceeded('quota and deadline')
    monkeypatch.setattr(builds, '_store', expired)
    with pytest.raises(rm.ProjectionUnavailable): unit(model, lambda c, s: builds.advance(c, s, 8))
    with model.connect() as c:
        assert list(c.execute(select(builds.jobs))) == before
        assert c.execute(select(builds.copies)).first() is None


def test_late_quota_marker_rolls_back_even_if_the_outer_caller_catches_deadline(model, monkeypatch):
    # Exercise a deadline discovered AFTER the ABORTED UPDATE, not just one
    # caught before it. The caller deliberately commits its outer transaction.
    start(model)
    monkeypatch.setattr(builds, 'MAX_ROWS', 1)
    check = builds.lane._check
    def late(c, s):
        if c.scalar(select(builds.jobs.c.state)) == 'ABORTED':
            c.info['console_projection_budget'] = (c.get_transaction(), time.monotonic()-1)
        check(c, s)
    monkeypatch.setattr(builds.lane, '_check', late)
    def caught(c, s):
        with pytest.raises(rm.ProjectionUnavailable): builds.advance(c, s, 8)
        # Retained unrelated metadata can still be committed by an owner that
        # handles the exception; the aborted page/marker must not leak with it.
        c.execute(update(rm.control).values(version=s['version']+1))
    unit(model, caught)
    with model.connect() as c:
        assert c.scalar(select(builds.jobs.c.state)) == 'CAPTURING'
        assert c.execute(select(builds.copies)).first() is None
        assert c.scalar(select(rm.control.c.version)) == 11


@pytest.mark.parametrize('retained_state', ['DONE', 'ABORTED'])
def test_retained_points_consume_namespace_quota_before_new_lane_is_enrolled(model, monkeypatch, retained_state):
    generation = start(model)
    # Minimal retained header is enough for admission accounting. No old body
    # is parsed/adopted or repaired in order to open a new lane.
    with model.begin() as c:
        c.execute(update(builds.jobs).values(state=retained_state))
        before = {t.name: list(c.execute(select(t))) for t in (builds.jobs, builds.lane.jobs, builds.lane.heads, rm.facts.panel_jobs)}
    monkeypatch.setattr(builds, 'MAX_RETAINED_BUILDS', 1)
    with pytest.raises(builds.CapacityQuotaExceeded, match='namespace'):
        start(model)
    with model.connect() as c:
        assert {t.name: list(c.execute(select(t))) for t in (builds.jobs, builds.lane.jobs, builds.lane.heads, rm.facts.panel_jobs)} == before
        assert c.scalar(select(builds.jobs.c.generation)) == generation


@pytest.mark.parametrize('damage', ['protocol', 'duplicate', 'state'])
def test_ambiguous_capture_fences_root_update(model, damage):
    start(model)
    with model.begin() as c:
        row = dict(c.execute(select(builds.jobs)).mappings().one())
        if damage == 'duplicate':
            row['generation'] = 'f' * 32
            c.execute(builds.jobs.insert().values(**row))
        else:
            c.execute(update(builds.jobs).values(**{damage: 999 if damage=='protocol' else 'UNKNOWN'}))
        before = list(c.execute(select(inputs.observations).order_by(inputs.observations.c.entity_id)))
    with pytest.raises(rm.ProjectionUnavailable, match='Ambiguous'):
        unit(model, lambda c,s: builds.observe(c,s,{(inputs.SOURCE,1):None}))
    with model.connect() as c:
        assert list(c.execute(select(inputs.observations).order_by(inputs.observations.c.entity_id))) == before
        assert c.execute(select(builds.copies)).first() is None


def test_unknown_retained_protocol_is_preserved_instead_of_adopted_for_new_capacity(model):
    start(model)
    with model.begin() as c:
        c.execute(update(builds.jobs).values(state='DONE', protocol=99))
        before = list(c.execute(select(builds.jobs)))
    with pytest.raises(rm.ProjectionUnavailable, match='futura'):
        start(model)
    with model.connect() as c:
        assert list(c.execute(select(builds.jobs))) == before


def test_full_namespace_preserves_the_previous_real_complete_profile_and_journals(model, monkeypatch):
    from test_console_flight_lane_builds import complete
    generation = start(model)
    expected, _ = finish(model, generation, 8)
    complete(model, limit=8)
    tables = (*builds.metadata.sorted_tables, *builds.lane.metadata.sorted_tables, rm.facts.panel_jobs)
    with model.connect() as c:
        before = {t.name: list(c.execute(select(t).order_by(*t.primary_key.columns))) for t in tables}
    monkeypatch.setattr(builds, 'MAX_RETAINED_BUILDS', 1)
    with pytest.raises(builds.CapacityQuotaExceeded, match='namespace'):
        start(model)
    assert unit(model, lambda c, s: builds.result(c, s, generation)) == expected
    with model.connect() as c:
        assert {t.name: list(c.execute(select(t).order_by(*t.primary_key.columns))) for t in tables} == before


def test_namespace_admission_uses_bounded_headers_not_bodies_counts_or_foreign_tenants(model, monkeypatch):
    start(model)
    with model.begin() as c:
        c.execute(update(builds.jobs).values(tenant_id='foreign', state='DONE', protocol=99))
    monkeypatch.setattr(builds, 'MAX_RETAINED_BUILDS', 1)
    statements = []
    def trace(_c, _cursor, sql, *_args): statements.append(' '.join(sql.lower().split()))
    event.listen(model, 'before_cursor_execute', trace)
    try:
        unit(model, lambda c, s: builds._namespace_quota(c, s))
    finally: event.remove(model, 'before_cursor_execute', trace)
    queries = [sql for sql in statements if 'from console_flight_capacity_builds' in sql]
    assert len(queries) == 1 and 'limit' in queries[0]
    assert not any(word in queries[0] for word in ('count(', 'selection_json', 'control_json'))


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_actual_root_quota_drops_only_exhausted_companion_and_keeps_other_work_progressing(request, backend, monkeypatch):
    engine, factory, _project, source_id = request.getfixturevalue(backend)
    with factory() as session:
        wave = main.Wave(source_id=source_id, name='capacity-quota', planner_mode='DYNAMIC', status='RESTORING',
            max_bytes=100, restore_days=3, restore_tier='BULK')
        session.add(wave)
        session.add_all(main.RuntimeLaneMeasurement(observed_at=AT, aggregate_mbps=float(n)) for n in (10, 30, 70))
        session.commit(); wave_id = wave.id
    settle(engine)
    generation = unit(engine, lambda c, s: builds.begin(c, s, [wave_id], scope='RUNTIME', project_id=None, configured_mbps=0.))
    monkeypatch.setattr(builds, 'MAX_ROWS', 1)
    for _ in range(100):
        rm.consume(engine, batch_size=100)
        with engine.connect() as c:
            exhausted = c.scalar(select(builds.jobs.c.state).where(builds.jobs.c.generation == generation)) == 'ABORTED'
            parent_done = c.scalar(select(builds.lane.jobs.c.state).where(builds.lane.jobs.c.generation == generation)) == 'DONE'
            pending = c.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.family == builds.FAMILY)).first()
            if exhausted and parent_done and not pending:
                assert rm.state(c)['consecutive_failures'] == 0
                assert rm.state(c)['state'] == 'SHADOW'
                break
    else: pytest.fail('Exhausted private capacity kept blocking Root work')
    with pytest.raises(rm.ProjectionUnavailable): unit(engine, lambda c, s: builds.result(c, s, generation))
    with factory() as session:
        assert session.get(main.Wave, wave_id).status == 'RESTORING'
        assert len(list(session.scalars(select(main.RuntimeLaneMeasurement)))) == 3


def test_work_is_paid_and_never_reads_original_inventory_or_measurement_history(model):
    statements = []
    def record(_c, _cursor, sql, *_args):
        sql = ' '.join(sql.lower().split()); statements.append(sql)
        assert not any('from '+t+' ' in sql or 'join '+t+' ' in sql for t in (
            'objects', 'sources', inputs.RUNTIME, inputs.SOURCE, 'transfer_queue_items', 'transfer_lane_segments'))
    event.listen(model, 'before_cursor_execute', record)
    try:
        generation = start(model)
        finish(model, generation, 1)
    finally: event.remove(model, 'before_cursor_execute', record)
    assert any('console_flight_capacity_copies' in q for q in statements)
    with rm.projection_transaction(model) as c:
        with pytest.raises(RuntimeError, match='admitted'): builds.advance(c, rm.state(c), 1)


def test_completed_result_is_readonly_with_bounded_bodies(model):
    generation = start(model); expected, _ = finish(model, generation)
    def read(c, s):
        if c.dialect.name == 'postgresql': c.exec_driver_sql('SET TRANSACTION READ ONLY')
        return builds.result(c, s, generation)
    assert unit(model, read) == expected


def test_retired_journal_gc_is_paged_by_full_key_and_preserves_active_result(model):
    from app import console_generation_cleanup as gc
    generation = start(model); expected, _ = finish(model, generation)
    for table in builds.metadata.sorted_tables:
        with model.begin() as c:
            active = list(c.execute(select(table)).mappings())
            c.execute(table.insert(), [dict(r, tenant_id='retired') for r in active])
        cursor = []; removed = 0
        for _ in range(25):
            with model.begin() as c: rows, cursor = gc._page(c, gc._table(table.name), 'retired', cursor, 1)
            removed += len(rows)
            if not rows: break
        else: raise AssertionError('Frozen capacity GC did not reach EOF')
        with model.connect() as c: assert list(c.execute(select(table)).mappings()) == active
        assert removed == len(active)
    assert unit(model, lambda c, s: builds.result(c, s, generation)) == expected


@pytest.mark.parametrize('damage', ['generation', 'body', 'protocol', 'scope', 'future-version'])
def test_damaged_or_foreign_checkpoint_is_preserved_and_not_published(model, damage):
    generation = start(model)
    values = {'generation': dict(root_generation='b'*32), 'body': dict(selection_json='x'*(builds.sampling.MAX_STATE+1)),
        'protocol': dict(protocol=99), 'scope': dict(scope='FUTURE'), 'future-version': dict(source_version=999)}[damage]
    with model.begin() as c: c.execute(update(builds.jobs).values(**values))
    with pytest.raises(rm.ProjectionUnavailable): unit(model, lambda c, s: builds.result(c, s, generation))


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
@pytest.mark.parametrize('scope', ['RUNTIME', 'PROJECT'])
def test_actual_root_preserves_opening_capacity_and_membership_before_sparse_replacement(request, backend, scope):
    engine, factory, project, source_id = request.getfixturevalue(backend)
    with factory() as session:
        wave = main.Wave(source_id=source_id, name='frozen-capacity', planner_mode='DYNAMIC', status='RESTORING',
            max_bytes=100, restore_days=3, restore_tier='BULK')
        other_project = main.MigrationProject(name='capacity foreign')
        session.add_all([wave, other_project]); session.flush()
        measurements = [main.TransferLaneMeasurement(source_id=source_id, observed_at=AT, aggregate_mbps=float(n)) for n in (10, 30, 70)]
        runtime = [main.RuntimeLaneMeasurement(observed_at=AT, aggregate_mbps=float(n)) for n in (10, 30, 70)] if scope == 'RUNTIME' else []
        session.add_all(measurements+runtime); session.commit()
        wave_id, new_project = wave.id, other_project.id
        sample_id = measurements[0].id if scope == 'PROJECT' else runtime[0].id
    settle(engine)
    with factory() as session:
        expected = main.hierarchical_lane_capacity_profile(session, source_id, 25.)
        assert expected['p25_mbps'] == 10
    generation = unit(engine, lambda c, s: builds.begin(c, s, [wave_id], scope=scope,
        project_id=project if scope == 'PROJECT' else None, configured_mbps=25.))
    with factory() as session:
        session.get(main.Source, source_id).migration_project_id = new_project
        model = main.TransferLaneMeasurement if scope == 'PROJECT' else main.RuntimeLaneMeasurement
        session.delete(session.get(model, sample_id))
        session.add(model(**dict(observed_at=AT, aggregate_mbps=9999., **({'source_id': source_id} if scope == 'PROJECT' else {}))))
        session.commit()
    settle(engine)
    answer = unit(engine, lambda c, s: builds.result(c, s, generation))
    assert answer['profile'] == dict(samples=3, p25_mbps=10., effective_mbps=10., basis=scope+'_LANE_MEASUREMENTS', scope=scope)
    assert answer['profile'] == expected
    with engine.connect() as c:
        assert c.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.family == builds.FAMILY)).first() is None
        assert c.scalar(select(builds.jobs.c.state).where(builds.jobs.c.generation == generation)) == 'DONE'
        assert c.scalar(select(builds.lane.jobs.c.state).where(builds.lane.jobs.c.generation == generation)) == 'DONE'
