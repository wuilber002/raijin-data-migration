"""Real replacement execution, frozen financial pairs and continued traffic."""

from datetime import timedelta
import json

import pytest
from sqlalchemy import select, update

from app import main, console_read_models as rm, console_generation_context as namespace
from app import console_generation_rebuild as rebuild, console_generation_validation as validation
from app import console_generation_cleanup as cleanup
from app import console_generation_cutover as cutover
from app import console_cost_parent_state as state, console_cost_parent_validation as financial
from app import console_cost_parent_driver as driver
from test_console_cost_adapter import cost_model, AT
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_cost_parent_driver import enable, finish
from test_console_cost_parent_builds import unit

advance_validation = validation.advance


def consume(db, limit=40):
    value = rm.consume(db, batch_size=limit)
    assert value['processed']+value.get('inventory_processed', 0)+value.get('rebuild_failed_attempt_budget', 0) <= limit
    return value


def diagnostic(db):
    with db.connect() as connection:
        return rebuild.diagnostics(connection), [dict(row) for row in connection.execute(select(state.comparisons)).mappings()]


@pytest.fixture
def prepared(cost_model, monkeypatch):
    enable(cost_model)
    finish(cost_model, 10)
    job = rebuild.request(cost_model)
    # Drive real preparation/mirroring/producers but exercise the comparison
    # checkpoint explicitly in these tests, not two competing coordinators.
    monkeypatch.setattr(validation, 'advance', lambda *_: 0)
    for _ in range(500):
        consume(cost_model)
        with unit(cost_model) as (connection, _):
            if validation.blocked(connection, AT):
                continue
            heads = connection.execute(select(state.control)).mappings().all()
            if len(heads) == 2 and all(row['index_phase'] == 'DONE' and not row['active_scope'] and
                    row['broadcast_done'] == row['broadcast_requested'] for row in heads):
                return cost_model, job
    pytest.fail(str(diagnostic(cost_model)))


def pair_step(db, job, limit=1):
    with unit(db) as (connection, _):
        used = financial.advance(connection, job, AT, limit)
        assert 0 <= used <= limit
        return dict(financial.get(connection, job['execution_id']))


def test_replacement_compares_source_and_project_at_new_common_reference(cost_model, monkeypatch):
    enable(cost_model)
    finish(cost_model, 10)
    with cost_model.connect() as connection:
        old = dict(connection.execute(select(state.documents).where(state.documents.c.scope_type == 'source')).mappings().one())
    later = AT+timedelta(hours=1)
    monkeypatch.setattr(rm, 'now', lambda: later)
    monkeypatch.setattr(main, 'utcnow', lambda: later)
    job = rebuild.request(cost_model)
    for _ in range(800):
        consume(cost_model)
        with cost_model.connect() as connection:
            if rebuild.current(connection)['state'] == 'READY':
                break
    else:
        pytest.fail(str(diagnostic(cost_model)))
    with cost_model.connect() as connection:
        proofs = connection.execute(select(validation.checks).where(validation.checks.c.execution_id == job['execution_id'],
            validation.checks.c.scope_type.in_(('ui/source-cost', 'ui/project-cost')))).mappings().all()
        assert len(proofs) == 2 and all(row['status'] == 'MATCH' and row['active_hash'] == row['candidate_hash'] for row in proofs)
        pair = financial.get(connection, job['execution_id'])
        assert pair['state'] == 'MATCH' and driver._time(pair['reference_at']) == later
        assert pair['wave_count'] == 3 and pair['context_count'] == 1
        assert connection.execute(select(state.control).where(state.control.c.comparison_id.is_not(None))).first() is None
        current = connection.execute(select(state.documents).where(state.documents.c.tenant_id == job['active_tenant'],
            state.documents.c.scope_type == 'source')).mappings().one()
        assert current['document_generation'] != old['document_generation']
        assert driver._time(current['reference_at']) == later
    assert cutover.promote(cost_model, job['execution_id'])['state'] == 'COLLECTING'
    with driver.document_snapshot(cost_model) as (connection, current):
        assert current['tenant_id'] == job['candidate_tenant']
        value = driver.read_document(connection, current, 'source', 1)
        assert driver._time(value['manifest']['reference_at']) == later and len(value['parts']) == 3


def test_pair_finishes_with_live_object_changes_and_preserves_explicit_generations(prepared):
    db, job = prepared
    with unit(db) as (connection, _):
        financial.reserve(connection, job, 'source', 1, AT)
        # An idle reservation is coordinator work, not a financial-driver
        # no-op that could swallow every Root turn at budget=1.
        for private in (False, True):
            if private:
                with namespace.candidate():
                    assert not driver.work_pending(connection, rm.state(connection), AT)
            else:
                assert not driver.work_pending(connection, rm.state(connection), AT)
    row = pair_step(db, job)
    assert row['state'] == 'CAPTURING'
    generations = row['active_frame'], row['candidate_frame']
    with db.connect() as connection:
        old_size = connection.scalar(select(main.ObjectRecord.size_bytes).where(main.ObjectRecord.id == 1))
    for _ in range(600):
        with db.begin() as connection:
            connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1)
                .values(size_bytes=main.ObjectRecord.size_bytes+1))
        consume(db, 8)
        row = pair_step(db, job, 1)
        assert (row['active_frame'], row['candidate_frame']) == generations
        if row['state'] not in financial.LIVE:
            break
    assert row['state'] == 'MATCH', diagnostic(db)
    assert row['wave_count'] == 3 and row['context_count'] == 1
    with db.connect() as connection:
        assert connection.scalar(select(main.ObjectRecord.size_bytes).where(main.ObjectRecord.id == 1)) > old_size
        assert connection.scalar(select(state.control.c.comparison_id).where(state.control.c.tenant_id == job['active_tenant'])) is None


def test_cancelling_real_rebuild_releases_both_private_read_model_reservations(prepared):
    db, job = prepared
    with unit(db) as (connection, _):
        financial.reserve(connection, job, 'source', 1, AT)
        before = list(connection.execute(select(main.Wave.id, main.Wave.status, main.Wave.batch_job_id).order_by(main.Wave.id)))
    row = pair_step(db, job)
    assert row['state'] == 'CAPTURING'
    cleanup.cancel(db, job['execution_id'])
    with db.connect() as connection:
        assert financial.get(connection, job['execution_id'])['state'] == 'CANCELLED'
        assert not connection.execute(select(state.control).where(state.control.c.comparison_id.is_not(None))).first()
        assert list(connection.execute(select(main.Wave.id, main.Wave.status, main.Wave.batch_job_id).order_by(main.Wave.id))) == before


def test_corrupt_frozen_input_is_mismatch_not_equal_missing_money(prepared):
    db, job = prepared
    with unit(db) as (connection, _):
        financial.reserve(connection, job, 'source', 1, AT)
    row = pair_step(db, job)
    for _ in range(400):
        consume(db)
        row = pair_step(db, job)
        if row['state'] == 'COMPARING':
            break
    assert row['state'] == 'COMPARING', diagnostic(db)
    with db.begin() as connection:
        table = rm.cost_frames.quantities
        condition = (table.c.tenant_id == job['candidate_tenant']) & (table.c.generation == row['candidate_frame']) & (
            table.c.scope_type == 'source') & (table.c.scope_id == 1)
        values = json.loads(connection.scalar(select(table.c.metrics_json).where(condition)))
        values['bytes'] += 1
        connection.execute(update(table).where(condition).values(metrics_json=rm.dumps(values)))
    row = pair_step(db, job)
    assert row['state'] == 'MISMATCH' and row['error_code'] == 'FROZEN_INPUT_MISMATCH'
    assert row['active_hash'] != row['candidate_hash']
    with db.connect() as connection:
        assert not connection.execute(select(state.control).where(state.control.c.comparison_id.is_not(None))).first()


def test_frozen_pair_continues_while_rollout_flags_reseed_validation(prepared):
    db, job = prepared
    with unit(db) as (connection, _):
        validation.prepare(connection, job['execution_id'])
        validation._enroll(connection, job['execution_id'], [('ui/source-cost', 1)])
        financial.reserve(connection, job, 'source', 1, AT)
    assert pair_step(db, job)['state'] == 'CAPTURING'
    for _ in range(400):
        consume(db)
        with unit(db) as (connection, current):
            # Exercise the actual flag trigger, not a synthetic invalidation.
            # A rollout change must not strand an already frozen pair.
            rm._upsert(connection, rm.routes, dict(tenant_id=rm.route_owner(current), route='wave-cost', scope_id=1,
                enabled=False, verified_at=AT, verified_version=current['version']),
                ('tenant_id', 'route', 'scope_id'), ('verified_version',))
            assert connection.scalar(select(validation.control.c.seed_phase).where(
                validation.control.c.execution_id == job['execution_id'])) == 'SNAPSHOTS'
            assert 0 <= advance_validation(connection, job, 1) <= 1
            row = financial.get(connection, job['execution_id'])
            if row['state'] not in financial.LIVE:
                assert row['state'] == 'MATCH'
                proof = connection.execute(select(validation.checks).where(validation.checks.c.execution_id == job['execution_id'],
                    validation.checks.c.scope_type == 'ui/source-cost', validation.checks.c.scope_id == 1)).mappings().one()
                assert proof['status'] == 'MATCH' and proof['active_hash'] == proof['candidate_hash']
                return
    pytest.fail(str(diagnostic(db)))
