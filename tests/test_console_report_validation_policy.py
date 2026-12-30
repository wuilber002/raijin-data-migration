"""Durable finite policy reset and complete-parent coordinator acknowledgements."""
import time
from uuid import uuid4

import pytest
from sqlalchemy import delete, event, select, text, update

from app import console_read_models as rm, console_generation_validation as validation
from app import console_report_validation_policy as policy, console_report_validation_tracking as tracking
from app import console_generation_rebuild as rebuild, console_report_page_tokens as tokens
from test_console_report_validation_tracking import model, session, statuses
from test_console_batch_driver import isolated_database_advisory_key


def point(value):
    with value.engine.connect() as connection:
        return dict(connection.execute(select(validation.control).where(
            validation.control.c.execution_id == value.execution)).mappings().one())


def step(value, limit=1):
    with value.engine.begin() as connection:
        assert rm._lock(connection)
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()+30)
        return policy.advance(connection, rebuild.current(connection), limit)


def finish(value):
    for _ in range(30):
        if step(value, 2) == 0:
            return
    pytest.fail('Policy reset did not terminate')


def test_reset_is_finite_paged_and_does_not_rewrite_other_scope_proofs(model):
    with model.engine.connect() as connection:
        assert policy.fence(connection, rebuild.current(connection)) == 'REPORT_POLICY_PENDING'
    assert step(model) == 1
    state = point(model)
    assert state['report_reset_ceiling'] == 2 and state['report_reset_cursor'] == 0
    assert state['report_reset_hash'] and state['ready_at'] is None
    assert step(model) == 1 and point(model)['report_reset_cursor'] == 1
    with model.engine.begin() as connection:
        # Inserts beyond the frozen ceiling start PENDING, not reusable MATCH.
        validation._enroll(connection, model.execution, [('ui/wave-report', 100)])
        assert statuses(connection, model) == {('ui/wave-report', 1): 'PENDING',
            ('ui/wave-report', 2): 'MATCH', ('ui/wave-report', 100): 'PENDING', ('source', 1): 'MATCH'}
    assert step(model) == 1 and point(model)['report_reset_cursor'] == 2
    assert step(model) == 1 and point(model)['report_reset_hash'] is None
    assert step(model) == 0
    with model.engine.connect() as connection:
        assert policy.fence(connection, rebuild.current(connection)) is None
        assert statuses(connection, model)[('source', 1)] == 'MATCH'


def test_rotation_during_reset_finishes_old_frontier_before_starting_new_one(model):
    assert step(model) == 1 and step(model) == 1
    old = point(model)['report_reset_hash']
    with model.engine.begin() as connection:
        connection.execute(update(tokens.control).where(tokens.control.c.id == 1)
            .values(signing_key=uuid4().hex+uuid4().hex))
    assert step(model) == 1 and point(model)['report_reset_cursor'] == 2
    assert step(model) == 1 and point(model)['report_policy_hash'] == old
    with model.engine.connect() as connection:
        assert policy.fence(connection, rebuild.current(connection)) == 'REPORT_POLICY_PENDING'
    assert step(model) == 1
    assert point(model)['report_reset_cursor'] == 0 and point(model)['report_reset_hash'] != old
    finish(model)


def test_reset_progress_and_pending_keys_rollback_together_and_resume(model):
    step(model)
    with pytest.raises(RuntimeError, match='crash'):
        with model.engine.begin() as connection:
            assert rm._lock(connection)
            connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()+30)
            assert policy.advance(connection, rebuild.current(connection), 1) == 1
            raise RuntimeError('crash')
    assert point(model)['report_reset_cursor'] == 0
    with model.engine.connect() as connection:
        assert statuses(connection, model)[('ui/wave-report', 1)] == 'MATCH'
    assert step(model) == 1 and point(model)['report_reset_cursor'] == 1


def test_base_trigger_repair_rotates_witness_before_reusing_report_match(model):
    finish(model)
    with model.engine.begin() as connection:
        before = tracking.fingerprint(connection)
        name = ('console_validation_dirty' if connection.dialect.name == 'postgresql'
                else 'console_validation_snapshot_update')
        connection.execute(text('DROP TRIGGER '+name+(' ON console_read_snapshots'
            if connection.dialect.name == 'postgresql' else '')))
        assert not tracking.ready(connection)
        validation.install(connection)
        assert tracking.ready(connection) and tracking.fingerprint(connection) != before
        assert policy.fence(connection, rebuild.current(connection)) == 'REPORT_POLICY_PENDING'


def test_off_without_parent_or_intent_needs_no_policy_and_creates_no_work(model):
    with model.engine.begin() as connection:
        connection.execute(delete(validation.checks).where(validation.checks.c.scope_type == policy.SCOPE))
        assert not policy.configured(connection, rebuild.current(connection))
        assert policy.fence(connection, rebuild.current(connection)) is None
    assert step(model) == 0
    assert point(model)['report_policy_hash'] is None and point(model)['report_reset_hash'] is None


def test_future_comparison_policy_is_preserved_and_cannot_be_acknowledged(model):
    with model.engine.begin() as connection:
        connection.execute(update(validation.control).values(policy_version=validation.POLICY_VERSION+1))
    with pytest.raises(rm.ProjectionUnavailable, match='desconhecido'):
        step(model)
    assert point(model)['policy_version'] == validation.POLICY_VERSION+1
    assert point(model)['report_reset_hash'] is None


def test_changed_root_identity_cannot_reset_some_other_generations_proofs(model):
    with model.engine.begin() as connection:
        connection.execute(update(rebuild.jobs).values(active_generation=uuid4().hex))
    with pytest.raises(rm.ProjectionUnavailable, match='Identidade'):
        step(model)
    assert point(model)['report_reset_hash'] is None


def test_report_fence_is_read_only_even_when_policy_changed(model):
    statements = []
    def record(_c, _cu, sql, *_): statements.append(' '.join(sql.lower().split()))
    event.listen(model.engine, 'before_cursor_execute', record)
    try:
        with model.engine.connect() as connection:
            assert policy.fence(connection, rebuild.current(connection)) == 'REPORT_POLICY_PENDING'
    finally:
        event.remove(model.engine, 'before_cursor_execute', record)
    assert not any(sql.startswith(('insert', 'update', 'delete', 'create', 'alter', 'drop')) for sql in statements)


def test_disabled_rollout_catalog_is_never_walked_to_decide_whether_proof_is_needed(model):
    with model.engine.begin() as connection:
        connection.execute(delete(validation.checks))
        connection.execute(rm.routes.insert().values(tenant_id=model.left, route='wave-report-source',
            scope_id=1000, enabled=False, verified_version=-1, verified_at=rm.now()))
    def guard(_c, _cu, sql, *_):
        if sql.lstrip().lower().startswith('select') and 'from console_read_routes' in ' '.join(sql.lower().split()):
            pytest.fail('Policy detection walked the growing rollout catalog')
    event.listen(model.engine, 'before_cursor_execute', guard)
    try:
        with model.engine.connect() as connection:
            assert not policy.configured(connection, rebuild.current(connection))
    finally:
        event.remove(model.engine, 'before_cursor_execute', guard)


def test_even_a_deleted_parent_cannot_be_acknowledged_outside_root_budget(model):
    with model.engine.begin() as connection:
        item = connection.execute(select(validation.checks).where(validation.checks.c.scope_type == policy.SCOPE,
            validation.checks.c.scope_id == 1)).mappings().one()
        with pytest.raises(RuntimeError, match='admitted Root transaction'):
            validation._report_result(connection, rebuild.current(connection), item, rm.now())


@pytest.mark.parametrize('mutate', [False, True])
def test_coordinator_observes_complete_parent_without_store_or_lost_invalidation(model, monkeypatch, mutate):
    from app import console_report_generation_observation as observation
    finish(model)
    calls = []
    def observe(connection, current, wave, stamp):
        calls.append(current['tenant_id'])
        if mutate and len(calls) == 1:
            connection.execute(update(validation.control).values(mutation_version=validation.control.c.mutation_version+1))
        return {'report': {'wave_id':wave, 'at':stamp.isoformat()}, 'groups':['all-groups-not-only-preview']}
    monkeypatch.setattr(observation, 'observe', observe)
    monkeypatch.setattr(rm, '_store', lambda *_a, **_k: pytest.fail('Validation republished the parent'))
    with model.engine.begin() as connection:
        for tenant in (model.left, model.right):
            connection.execute(rm.snapshots.insert().values(tenant_id=tenant, scope_type=policy.SCOPE, scope_id=1,
                contract_version=rm.CONTRACT_VERSION, generation='c'*32, version=1, computed_at=rm.now(), payload_json='{}'))
        assert rm._lock(connection)
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()+30)
        item = connection.execute(select(validation.checks).where(validation.checks.c.scope_type == policy.SCOPE,
            validation.checks.c.scope_id == 1)).mappings().one()
        before = list(connection.execute(select(rm.snapshots)))
        assert validation._report_result(connection, rebuild.current(connection), item, rm.now()) == 1
        assert calls == [model.left, model.right]
        assert list(connection.execute(select(rm.snapshots))) == before
        check = connection.execute(select(validation.checks).where(validation.checks.c.scope_type == policy.SCOPE,
            validation.checks.c.scope_id == 1)).mappings().one()
        assert check['status'] == ('PENDING' if mutate else 'MATCH')


def test_source_and_global_flags_are_policy_not_fictitious_report_zero(model):
    with model.engine.begin() as connection:
        connection.execute(delete(validation.checks))
        for route, identity in [('wave-report', 0), ('wave-report-source', 1), ('wave-report', 1)]:
            connection.execute(rm.routes.insert().values(tenant_id=model.left, route=route, scope_id=identity,
                enabled=True, verified_version=1, verified_at=rm.now()))
        connection.execute(update(validation.control).values(seed_phase='FLAGS', cursor_scope='', cursor_id=0))
        assert validation.seed(connection, rebuild.current(connection), 10) == 3
        assert list(connection.execute(select(validation.checks.c.scope_type, validation.checks.c.scope_id))) == [(policy.SCOPE, 1)]
        assert connection.scalar(select(validation.control.c.report_policy_required)) == 1
        assert policy.configured(connection, rebuild.current(connection))


def test_flags_seed_charges_disabled_rows_and_seeks_them_without_filter_scan(model):
    with model.engine.begin() as connection:
        connection.execute(delete(validation.checks))
        for route, identity, enabled in [('wave-report', 0, False), ('wave-report', 1, False),
                ('wave-report-source', 1, True)]:
            connection.execute(rm.routes.insert().values(tenant_id=model.left, route=route, scope_id=identity,
                enabled=enabled, verified_version=1, verified_at=rm.now()))
        connection.execute(update(validation.control).values(seed_phase='FLAGS', cursor_scope='', cursor_id=0))
        for required in (0, 0, 1):
            assert validation.seed(connection, rebuild.current(connection), 1) == 1
            row = connection.execute(select(validation.control)).mappings().one()
            assert row['seed_phase'] == 'FLAGS' and row['report_policy_required'] == required
            assert connection.execute(select(validation.checks)).first() is None
        for phase in ('SOURCE_WATCHES', 'PIPELINE_RUNS', 'DONE'):
            assert validation.seed(connection, rebuild.current(connection), 1) == 1
            assert connection.scalar(select(validation.control.c.seed_phase)) == phase
