"""Batched write-coverage checks measured inside the complete isolated Root."""
import json
import time
from statistics import median

import pytest
from sqlalchemy import select

from app import console_read_models as rm, console_read_facts as facts
from app import console_completion_membership as membership, console_inventory_generations as inv
from test_cost_pricing_reads_postgres import pricing_postgres
from test_executive_preparation_quantum import quantum_db
from test_executive_summary_view import summary_service
from test_maintenance_http import http_runtime


@pytest.mark.parametrize('scenario', ['initial_insert', 'identical_replay', 'replay_with_timestamps'])
def test_root_batched_coverage_preserves_data_and_checkpoint(quantum_db, monkeypatch, record_property, scenario):
    from app import console_executive_readiness as ready, executive_summary_automation as automatic
    from app import console_preparation_timing as timing
    db, _client = quantum_db
    if scenario == 'replay_with_timestamps':
        from datetime import timedelta
        from sqlalchemy import update
        from app import main
        at = main.utcnow() - timedelta(days=1)
        with main.SessionLocal.begin() as session:
            session.execute(update(main.ObjectRecord).where(main.ObjectRecord.source_id == 1)
                            .values(state='TRANSFERRED', transferred_at=at, restored_at=at))
    automatic.prepare(db)
    monkeypatch.setattr(ready, 'preparation_turn', lambda *_a: 1)
    monkeypatch.setattr(ready, '_unfinished', lambda *_a: 1)
    if scenario != 'initial_insert':
        # Untimed setup must finish the same prefix even on a busy CI host;
        # production's default two-second quantum may legitimately stop at 50.
        assert rm.consume(db, batch_size=300, budget_seconds=30)['processed'] == 300
        with db.begin() as c:
            current = rm.state(c)
            c.execute(rm.changes.insert(), [dict(tenant_id=current['tenant_id'], entity_type='objects',
                entity_id=i, source_id=1, previous_source_id=1, bootstrap=False,
                queued_at=rm.now(), changed_at=rm.now()) for i in range(1, 301)])
    candidate = membership._protected
    def reference(connection, current):
        return {kind for kind in membership.KINDS
            if (control := membership._control(connection, current, kind))
            and not membership._known(control, current)}
    samples = {'reference': [], 'batched_checks': []}
    state = None
    for policy in ('reference', 'batched_checks', 'batched_checks', 'reference') * 3:
        monkeypatch.setattr(membership, '_protected', reference if policy == 'reference' else candidate)
        with db.connect() as c:
            transaction = c.begin()
            try:
                assert rm._lock(c)
                with timing.capture() as trace, timing.observe(c):
                    before = time.perf_counter()
                    result = rm._consume(db, batch_size=300, budget_seconds=30, _connection=c)
                    elapsed = time.perf_counter() - before
                    measured = trace.snapshot()
                assert result['processed'] == 300
                actual = {table.name: list(c.execute(select(table).order_by(*table.primary_key)))
                          for table in (rm.ledger, rm.cells, facts.facts, membership.rows, inv.live)}
                actual['work'] = (result['processed'], result['inventory_processed'], result['version'])
                actual['source_checkpoints'] = list(c.execute(select(ready.scopes.cursors).where(
                    ready.scopes.cursors.c.entity_type == ready.KIND).order_by(*ready.scopes.cursors.primary_key)))
                actual['inbox_identities'] = list(c.execute(select(
                    rm.changes.c.tenant_id, rm.changes.c.entity_type, rm.changes.c.entity_id,
                    rm.changes.c.source_id, rm.changes.c.previous_source_id, rm.changes.c.bootstrap)
                    .order_by(*rm.changes.primary_key)))
                assert state is None or actual == state
                state = actual
                samples[policy].append(dict(seconds=elapsed, phases=measured))
            finally:
                transaction.rollback()
    result = dict(backend=db.dialect.name, scenario=scenario, rows=300, same_state=True,
                  samples=samples, medians={key: median(v['seconds'] for v in values)
                                           for key, values in samples.items()},
                  scope='isolated Root, not VM throughput')
    assert {v['phases']['sql_calls']['input_flush'] for v in samples['reference']} == {
        v['phases']['sql_calls']['input_flush'] + 5 for v in samples['batched_checks']}
    record_property('kei_batched_coverage_root', json.dumps(result))
    print('KEI_BATCHED_COVERAGE_ROOT ' + json.dumps({k: v for k, v in result.items() if k != 'samples'}, sort_keys=True))
