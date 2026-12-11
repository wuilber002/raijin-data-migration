"""Profile open archive cost clocks in an isolated complete Root turn."""
import json
import time
from datetime import timedelta
from statistics import median
from types import SimpleNamespace

import pytest
from sqlalchemy import delete, event, func, select, update

from app import console_cost_units as costs, console_preparation_timing as timing, console_read_models as rm
from test_cost_pricing_reads_postgres import pricing_postgres
from test_executive_preparation_quantum import quantum_db
from test_executive_summary_view import summary_service
from test_maintenance_http import http_runtime


def test_clock_batch_mixed_tenants_duplicates_and_savepoint_rollback(quantum_db):
    from app import executive_summary_automation as auto
    db, _ = quantum_db
    auto.prepare(db)
    gen = {'generation': 'g' * 32}
    item = SimpleNamespace(open_start_us=42, active_open=True, metrics={'bytes': 1})
    with db.connect() as connection:
        transaction = connection.begin()
        try:
            initial = dict(tenant_id='first', generation=gen['generation'], object_id=1,
                source_id=1, wave_id=None, start_us=42, active=True)
            foreign = {**initial, 'tenant_id': 'foreign'}
            replacement = {**initial, 'generation': 'r' * 32}
            connection.execute(costs.clocks.insert(), [initial, foreign, replacement])
            changes = [('first', gen, 1, None, None, initial),
                       ('first', gen, 2, {'s': 1, 'w': None}, item, None),
                       ('first', {'generation': replacement['generation']}, 1,
                        {'s': 2, 'w': None}, item, replacement)]
            with pytest.raises(RuntimeError, match='simulated failure'):
                with connection.begin_nested():
                    costs._clock_batch(connection, changes)
                    raise RuntimeError('simulated failure')
            assert list(connection.execute(select(costs.clocks.c.tenant_id, costs.clocks.c.generation,
                costs.clocks.c.object_id, costs.clocks.c.source_id).order_by(costs.clocks.c.tenant_id,
                costs.clocks.c.generation))) == [('first', 'g' * 32, 1, 1),
                    ('first', 'r' * 32, 1, 1), ('foreign', 'g' * 32, 1, 1)]
            with pytest.raises(RuntimeError, match='Duplicate cost clock'):
                costs._clock_batch(connection, changes + [changes[0]])
            costs._clock_batch(connection, changes)
            assert list(connection.execute(select(costs.clocks.c.tenant_id, costs.clocks.c.generation,
                costs.clocks.c.object_id, costs.clocks.c.source_id).order_by(costs.clocks.c.tenant_id,
                costs.clocks.c.generation))) == [('first', 'g' * 32, 2, 1),
                    ('first', 'r' * 32, 1, 2), ('foreign', 'g' * 32, 1, 1)]
        finally:
            transaction.rollback()


def test_open_archive_clock_root_profile(quantum_db, monkeypatch, record_property):
    from app import main, console_executive_readiness as ready, executive_summary_automation as auto
    db, _ = quantum_db
    with db.begin() as connection:
        connection.execute(update(main.RuntimeSettings).values(cost_estimation_enabled=True))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id <= 300).values(
            storage_class='GLACIER', state='RESTORED', restored_at=main.utcnow()))
    auto.prepare(db)
    monkeypatch.setattr(ready, 'preparation_turn', lambda *_: 1)
    monkeypatch.setattr(ready, '_unfinished', lambda *_: 1)
    monkeypatch.setattr(costs, '_clock_batch', lambda connection, changes:
        [costs._clock(connection, *values) for values in changes])
    with db.begin() as connection:
        current = rm.state(connection)
        head = costs.configure(connection, current, rm.now())
        generation = head['building_generation']
        connection.execute(update(costs.generations).where(costs.generations.c.generation == generation)
            .values(state='READY', cursor_id=0))
        connection.execute(update(costs.heads).where(costs.heads.c.tenant_id == current['tenant_id'])
            .values(active_generation=generation, building_generation=None))
    statement_count = []
    def count(_connection, _cursor, statement, _parameters, _context, _many):
        normalized = ' '.join(statement.lower().split())
        if normalized.startswith('insert into console_cost_open_clocks '):
            statement_count.append(1)
    with db.connect() as connection:
        transaction = connection.begin()
        event.listen(connection, 'before_cursor_execute', count)
        try:
            assert rm._lock(connection)
            with timing.capture() as trace, timing.observe(connection):
                start = time.perf_counter()
                result = rm._consume(db, batch_size=300, budget_seconds=30, _connection=connection)
                elapsed = time.perf_counter() - start
                measured = trace.snapshot()
            assert result['processed'] == 300
            clocks = connection.scalar(select(func.count()).select_from(costs.clocks))
            assert clocks == 300
            assert len(statement_count) == clocks
            evidence = dict(backend=db.dialect.name, objects=300, clock_rows=clocks,
                clock_insert_executions=len(statement_count), seconds=elapsed, phases=measured)
            record_property('kei_archive_clock_profile', json.dumps(evidence))
        finally:
            event.remove(connection, 'before_cursor_execute', count)
            transaction.rollback()


@pytest.mark.parametrize('scenario', ['initial', 'closed', 'deleted'])
def test_open_archive_clock_batch_candidate_complete_root(quantum_db, monkeypatch, record_property, scenario):
    """Test-only initial-build candidate; never change production from this test."""
    from app import main, console_executive_readiness as ready, executive_summary_automation as auto
    from app import console_read_facts as facts, console_completion_membership as membership
    from app import console_inventory_generations as inventory
    from app import console_cost_frames as frames, console_cost_publications as publications
    db, _ = quantum_db
    with db.begin() as connection:
        connection.execute(update(main.RuntimeSettings).values(cost_estimation_enabled=True))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id <= 300).values(
            storage_class='GLACIER', state='RESTORED', restored_at=main.utcnow()))
    auto.prepare(db)
    monkeypatch.setattr(ready, 'preparation_turn', lambda *_: 1)
    monkeypatch.setattr(ready, '_unfinished', lambda *_: 1)
    with db.begin() as connection:
        current = rm.state(connection)
        head = costs.configure(connection, current, rm.now())
        generation = head['building_generation']
        connection.execute(update(costs.generations).where(costs.generations.c.generation == generation)
            .values(state='READY', cursor_id=0))
        connection.execute(update(costs.heads).where(costs.heads.c.tenant_id == current['tenant_id'])
            .values(active_generation=generation, building_generation=None))
    if scenario != 'initial':
        assert rm.consume(db, batch_size=300, budget_seconds=30)['processed'] == 300
        monkeypatch.setattr(ready, 'preparation_turn', lambda *_: 0)
        with db.begin() as connection:
            if scenario == 'closed':
                connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id <= 150)
                    .values(restore_expires_at=main.utcnow() + timedelta(days=3)))
            else:
                connection.execute(delete(main.ObjectRecord).where(main.ObjectRecord.id <= 150))
            # Add 150 untouched identities, giving one bounded mixed turn of
            # removals and idempotent clocks on existing applied objects.
            current = rm.state(connection)
            connection.execute(rm.changes.insert(), [dict(tenant_id=current['tenant_id'], entity_type='objects',
                entity_id=i, source_id=1, previous_source_id=1, bootstrap=False,
                queued_at=rm.now(), changed_at=rm.now()) for i in range(151, 301)])
    original_clock, batch_clock = costs._clock, costs._clock_batch
    def reference_clock(connection, changes):
        for values in changes:
            original_clock(connection, *values)
    samples = {'reference': [], 'candidate': []}
    expected = None
    for policy in ('reference', 'candidate', 'candidate', 'reference') * 2:
        monkeypatch.setattr(costs, '_clock_batch', reference_clock if policy == 'reference' else batch_clock)
        with db.connect() as connection:
            transaction = connection.begin()
            try:
                assert rm._lock(connection)
                with timing.capture() as trace, timing.observe(connection):
                    start = time.perf_counter()
                    result = rm._consume(db, batch_size=300, budget_seconds=30, _connection=connection)
                    elapsed = time.perf_counter() - start
                    phases = trace.snapshot()
                assert result['processed'] == (300 if scenario == 'initial' else 225)
                state = {table.name: list(connection.execute(select(table).order_by(*table.primary_key)))
                    for table in (rm.ledger, rm.cells, facts.facts, membership.rows, inventory.live,
                                  inventory.heads, inventory.checkpoint, inventory.generations, inventory.members,
                                  costs.heads, costs.generations, costs.cells, costs.clocks,
                                  frames.heads, frames.frames, frames.quantities,
                                  publications.broadcasts, publications.publications)}
                # Shared turns spend only 75 of the budget on the queued
                # mutations; the remaining 75 affected clocks stay for later.
                assert len(state[costs.clocks.name]) == (300 if scenario == 'initial' else 225)
                assert expected is None or state == expected
                expected = state
                samples[policy].append(dict(seconds=elapsed, phases=phases))
            finally:
                transaction.rollback()
    record_property('kei_clock_batch_root', json.dumps(dict(backend=db.dialect.name, scenario=scenario, objects=300,
        same_state=True, samples=samples, medians={name:median(x['seconds'] for x in values)
            for name, values in samples.items()})))
