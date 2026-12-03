"""Numeric derived selection and unchanged fixed-size error samples."""

import json
from types import SimpleNamespace

import pytest
from sqlalchemy import event, update
from sqlalchemy.orm import Session

from app import main, console_read_models as rm, console_read_panels as panels
from app import console_wave_report_details as details
from test_console_cost_adapter import cost_model
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models import settle


def test_grouping_preserves_structured_evidence_fallback_and_five_id_limit():
    items = [dict(id=identity, decision_reason=None, priority_details_json=json.dumps(
        {'last_transfer_error': {'message': 'same', 'aws': {'error_code': 'Denied'}}})) for identity in range(9, 0, -1)]
    items += [dict(id=10, decision_reason='fallback', priority_details_json='[]'),
        dict(id=11, decision_reason=None, priority_details_json='{invalid')]
    groups = details.transfer_failure_groups(items)
    assert groups == [dict(evidence={'message': 'same', 'aws': {'error_code': 'Denied'}},
        objects=9, sample_queue_item_ids=[9, 8, 7, 6, 5]),
        dict(evidence={'message': 'fallback'}, objects=1, sample_queue_item_ids=[10]),
        dict(evidence={'message': 'Permanent transfer failure'}, objects=1, sample_queue_item_ids=[11])]


def test_derived_selection_is_scoped_readonly_and_keeps_descending_domain_sample_order(cost_model):
    with Session(cost_model) as session:
        session.add_all([main.TransferQueueItem(id=identity, source_id=1, project_id=1,
            wave_id=2 if identity == 6 else 1, object_id=identity, size_bytes=identity,
            state='AVAILABLE' if identity == 5 else 'FAILED',
            decision_reason=f'failure-{identity}', priority_details_json='[]') for identity in range(1, 7)])
        session.commit()
    settle(cost_model)
    with Session(cost_model) as session:
        expected = main.wave_report(1, session)['transfer_failure_evidence']
    statements = []
    with cost_model.connect() as connection:
        transaction = connection.begin()
        if connection.dialect.name == 'postgresql':
            connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        def capture(_c, _cu, sql, *_a):
            statements.append(' '.join(sql.lower().split()))
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            with panels.building(connection, rm.state(connection)['tenant_id']) as view:
                sample = details.failed_queue_sample(view, 1)
                assert [item['id'] for item in sample] == [4, 3, 2, 1]
                assert details.transfer_failure_groups(sample) == expected
        finally:
            event.remove(connection, 'before_cursor_execute', capture)
            transaction.rollback()
    assert statements and all(sql.startswith('select ') for sql in statements)
    domain_reads = [sql for sql in statements if 'from transfer_queue_items' in sql]
    assert len(domain_reads) == 1 and 'transfer_queue_items.id in (' in domain_reads[0]
    assert 'transfer_queue_items.wave_id =' in domain_reads[0] and 'transfer_queue_items.state =' in domain_reads[0]
    assert not any('count(' in sql or 'sum(' in sql for sql in statements)
    with cost_model.begin() as connection:
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 4).values(state='TRANSFERRED'))
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 3).values(wave_id=2))
    # Before Root applies either correction, its old failed references must
    # not expose the other wave's current error or a no-longer-failed item.
    with cost_model.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view:
        assert [item['id'] for item in details.failed_queue_sample(view, 1)] == [2, 1]
    settle(cost_model)
    with cost_model.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view:
        assert [item['id'] for item in details.failed_queue_sample(view, 1)] == [2, 1]
    rm.suspend(cost_model)
    with cost_model.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view:
        with pytest.raises(rm.ProjectionUnavailable):
            details.failed_queue_sample(view, 1)


def test_fixed_sample_splits_identity_reads_into_at_most_512_and_restores_order(monkeypatch):
    identities = list(range(1000, 0, -1))
    batches = []
    class Connection:
        def scalars(self, query):
            assert query._limit_clause.value == details.FAILURE_SAMPLE_SIZE
            return identities
    def point_details(name, ids, columns, *, failed_wave_id=None):
        assert name == 'transfer_queue_items' and len(ids) <= 512
        assert failed_wave_id == 1
        assert columns == ('id', 'priority_details_json', 'decision_reason')
        batches.append(ids)
        return [dict(id=identity, priority_details_json=None, decision_reason='test') for identity in reversed(ids)]
    view = SimpleNamespace(connection=Connection(), tenant='test-namespace', session=object(), point_details=point_details)
    monkeypatch.setattr(panels, 'current', lambda session: view if session is view.session else None)
    monkeypatch.setattr(rm, 'state', lambda _c: dict(tenant_id=view.tenant, baseline_complete=True,
        capture_enabled=True, state='SHADOW'))
    monkeypatch.setattr(details.facts, 'ready', lambda *_a: True)
    monkeypatch.setattr(rm.scopes, 'covers_reader', lambda *_a: True)
    assert [item['id'] for item in details.failed_queue_sample(view, 1)] == identities
    assert list(map(len, batches)) == [512, 488]
