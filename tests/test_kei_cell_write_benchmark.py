"""Compare projection candidates over the same complete Root transaction."""
import json
import time
from statistics import median

import pytest
from sqlalchemy import select, update

from app import console_read_models as rm, console_read_facts as facts
from app import console_completion_membership as membership, console_inventory_generations as inventory
from test_executive_preparation_quantum import quantum_db
from test_executive_summary_view import summary_service
from test_maintenance_http import http_runtime
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('scenario', ['initial', 'replay', 'changed', 'deleted'])
def test_full_root_cell_guard_equivalence_and_samples(quantum_db, monkeypatch, record_property, scenario):
    from app import console_executive_readiness as ready, executive_summary_automation as automatic
    from app import console_preparation_timing as timing, main
    db, _ = quantum_db
    automatic.prepare(db)
    monkeypatch.setattr(ready, 'preparation_turn', lambda *_: 1)
    monkeypatch.setattr(ready, '_unfinished', lambda *_: 1)
    if scenario != 'initial':
        assert rm.consume(db, batch_size=300, budget_seconds=30)['processed'] == 300
        with db.begin() as c:
            if scenario == 'changed':
                c.execute(update(main.ObjectRecord).where(main.ObjectRecord.id <= 300).values(state='FAILED'))
            elif scenario == 'deleted':
                c.execute(main.ObjectRecord.__table__.delete().where(main.ObjectRecord.id <= 300))
            current = rm.state(c)
            if scenario == 'replay':
                c.execute(rm.changes.insert(), [dict(tenant_id=current['tenant_id'], entity_type='objects',
                    entity_id=i, source_id=1, previous_source_id=1, bootstrap=False,
                    queued_at=rm.now(), changed_at=rm.now()) for i in range(1, 301)])
    original = rm._upsert
    def guarded(connection, table, values, keys, updates, **options):
        if table is rm.cells:
            options['skip_unchanged'] = True
        return original(connection, table, values, keys, updates, **options)
    samples = {'reference': [], 'guarded': []}
    expected = None
    for policy in ('reference', 'guarded', 'guarded', 'reference') * 2:
        monkeypatch.setattr(rm, '_upsert', guarded if policy == 'guarded' else original)
        with db.connect() as c:
            transaction = c.begin()
            try:
                assert rm._lock(c)
                with timing.capture() as trace, timing.observe(c):
                    start = time.perf_counter()
                    result = rm._consume(db, batch_size=300, budget_seconds=30, _connection=c)
                    elapsed = time.perf_counter() - start
                    measured = trace.snapshot()
                assert result['processed'] == 300
                actual = {table.name: list(c.execute(select(table).order_by(*table.primary_key)))
                    for table in (rm.ledger, rm.cells, facts.facts, membership.rows, inventory.live)}
                actual['source_checkpoints'] = list(c.execute(select(ready.scopes.cursors).where(
                    ready.scopes.cursors.c.entity_type == ready.KIND).order_by(*ready.scopes.cursors.primary_key)))
                actual['work'] = (result['processed'], result['inventory_processed'], result['version'])
                actual['inbox'] = list(c.execute(select(rm.changes.c.entity_type, rm.changes.c.entity_id,
                    rm.changes.c.source_id, rm.changes.c.previous_source_id).order_by(*rm.changes.primary_key)))
                assert expected is None or actual == expected
                expected = actual
                samples[policy].append(dict(seconds=elapsed, phases=measured))
            finally:
                transaction.rollback()
    evidence = dict(backend=db.dialect.name, scenario=scenario, rows=300, same_state=True,
        samples=samples, medians={key: median(row['seconds'] for row in value) for key,value in samples.items()})
    record_property('kei_cell_guard_root', json.dumps(evidence))
    print('KEI_CELL_GUARD_ROOT '+json.dumps({k:v for k,v in evidence.items() if k != 'samples'},sort_keys=True))
