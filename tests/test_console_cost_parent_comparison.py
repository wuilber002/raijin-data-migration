"""Frozen financial inputs, not nullable money alone, prove equivalence."""

from copy import deepcopy
from datetime import timedelta
import json

import pytest
from sqlalchemy import event, select, update

from app import main, console_read_models as rm, console_generation_context as namespace
from app import console_generation_rebuild as rebuild
from app import console_cost_parent_state as state, console_cost_frames as frames
from app import console_cost_parent_comparison as comparison
from test_console_cost_adapter import cost_model, AT
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_cost_parent_driver import enable, finish
from test_console_cost_parent_builds import unit
from test_console_cost_units import ready


@pytest.fixture
def paired(cost_model, request):
    if getattr(request, 'param', None) == 'unknown-prices':
        with cost_model.begin() as connection:
            connection.execute(update(main.GlobalAwsPricing).values(rates_json='{}'))
        ready(cost_model, 40)
    enable(cost_model)
    finish(cost_model, 10)
    rebuild.request(cost_model)
    configured = False
    for _ in range(500):
        result = rm.consume(cost_model, batch_size=100)
        assert result['processed']+result['inventory_processed']+result.get('rebuild_failed_attempt_budget', 0) <= 100
        with unit(cost_model) as (connection, _active), namespace.candidate():
            current = rm.state(connection)
            if current['state'] != 'SHADOW':
                continue
            if not configured:
                state.configure(connection, current, enabled=True)
                configured = True
                continue
            heads = connection.execute(select(state.documents.c.scope_type).where(
                state.documents.c.tenant_id == current['tenant_id'])).scalars().all()
            if {'source', 'project'} <= set(heads):
                break
    else:
        pytest.fail('Candidate financial producer did not publish')
    return cost_model


def point(db, *, candidate=False, scope='source'):
    with db.connect() as connection:
        if candidate:
            with namespace.candidate():
                return comparison.describe(connection, rm.state(connection), scope, 1)
        return comparison.describe(connection, rm.state(connection), scope, 1)


def collect(db, value, *, candidate=False, phase='waves'):
    result, cursor = [], 0
    for _ in range(30):
        with db.connect() as connection:
            if candidate:
                with namespace.candidate():
                    page = comparison.page(connection, rm.state(connection), value, phase=phase, after=cursor, limit=1)
            else:
                page = comparison.page(connection, rm.state(connection), value, phase=phase, after=cursor, limit=1)
        assert page['used'] == 1 and (page['cursor'] > cursor or page['done'])
        result.extend(page['values'])
        cursor = page['cursor']
        if page['done']:
            return result
    pytest.fail('Comparison cursor did not finish')


@pytest.mark.parametrize('scope', ['source', 'project'])
def test_common_time_documents_compare_all_contexts_inputs_and_public_values(paired, scope):
    left, right = point(paired, scope=scope), point(paired, candidate=True, scope=scope)
    assert left['namespace'] != right['namespace'] and left['frame'] != right['frame']
    assert comparison.comparable(left, right)
    assert left['header'] == right['header']
    assert collect(paired, left, phase='contexts') == collect(paired, right, candidate=True, phase='contexts')
    assert collect(paired, left) == collect(paired, right, candidate=True)


def test_different_reference_is_not_normalized_away(paired):
    left, right = point(paired), point(paired, candidate=True)
    right['reference_at'] = (AT+timedelta(seconds=1)).isoformat()
    with pytest.raises(ValueError, match='common reference'):
        comparison.comparable(left, right)
    for field, value in (('version', True), ('identity', True), ('frame', '../frame'),
            ('basis', 'not-a-hash'), ('part_mib', False), ('policy_version', True),
            ('reference_at', ''), ('header_hash', '0'*64)):
        invalid = deepcopy(left)
        invalid[field] = value
        with pytest.raises(ValueError):
            comparison.comparable(left, invalid)


@pytest.mark.parametrize('paired', ['unknown-prices'], indirect=True)
def test_missing_prices_cannot_hide_different_frozen_bytes(paired):
    left, right = point(paired), point(paired, candidate=True)
    # The existing contract sums known components (zero here), marks the
    # estimate incomplete and leaves observed restore cost unknown. Preserve
    # those rules; do not change money semantics to make this test convenient.
    assert left['header']['totals']['one_time'] == 0
    assert left['header']['total_completeness']['one_time'] is False
    assert left['header']['observed_temporary_restore']['cost'] is None
    original = collect(paired, left)
    with paired.begin() as connection:
        raw = connection.scalar(select(frames.quantities.c.metrics_json).where(
            frames.quantities.c.tenant_id == right['namespace'], frames.quantities.c.generation == right['frame'],
            frames.quantities.c.scope_type == 'wave', frames.quantities.c.scope_id == 1))
        values = json.loads(raw)
        values['bytes'] += 1
        connection.execute(update(frames.quantities).where(frames.quantities.c.tenant_id == right['namespace'],
            frames.quantities.c.generation == right['frame'], frames.quantities.c.scope_type == 'wave',
            frames.quantities.c.scope_id == 1).values(metrics_json=rm.dumps(values)))
    assert original != collect(paired, right, candidate=True)
    assert point(paired, candidate=True)['header'] == left['header']  # DTO alone would have missed this.


def test_comparison_pages_are_read_only_and_reject_another_namespace(paired):
    left, right = point(paired), point(paired, candidate=True)
    statements = []
    def observe(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(paired, 'before_cursor_execute', observe)
    try:
        collect(paired, left)
        collect(paired, right, candidate=True, phase='contexts')
    finally:
        event.remove(paired, 'before_cursor_execute', observe)
    assert not any('from objects' in sql or 'from transfer_queue_items' in sql or 'from cost_pricing' in sql or
        'count(' in sql or 'sum(' in sql or sql.lstrip().startswith(('insert ', 'update ', 'delete ')) for sql in statements)
    with paired.connect() as connection:
        with pytest.raises(ValueError, match='point'):
            comparison.page(connection, rm.state(connection), right, phase='waves', limit=1)
