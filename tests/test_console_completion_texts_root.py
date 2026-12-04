"""Actual Root payload capture and same-point before-images retain full texts."""
import json

from sqlalchemy import select, update

from app import main, console_read_models as rm, console_completion_contexts as contexts
from app import console_completion_texts as texts
from test_console_completion_geometry import (report_model, cost_model, pricing_postgres,
    prepared_geometry, root)
from test_console_read_models import settle
from test_console_completion_texts import reconstruct


def applied(engine):
    with root(engine) as (connection, current):
        return json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(
            rm.ledger.c.tenant_id == current['tenant_id'], rm.ledger.c.entity_type == 'transfer_dispatch_batches',
            rm.ledger.c.entity_id == 1)))


def test_root_refresh_and_context_before_image_pin_reasons_at_the_numeric_point(report_model):
    with report_model.begin() as connection:
        connection.execute(update(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 1).values(
            worker_target=8, autoscale_reason='old full decision 😀 '*1000, host_capacity_reason='old host'))
    settle(report_model)
    assert applied(report_model)['completion_text_ref'] is None
    texts.normalize(report_model, 1, budget_seconds=30)
    with root(report_model) as (connection, current):
        assert connection.execute(select(rm.changes).where(rm.changes.c.tenant_id == current['tenant_id'],
            rm.changes.c.entity_type == 'transfer_dispatch_batches', rm.changes.c.entity_id == 1)).first()
    settle(report_model)
    ref = applied(report_model)['completion_text_ref']
    assert ref is not None
    with root(report_model) as (connection, current):
        contexts.membership.request(connection, current)
        for _ in range(30):
            if contexts.membership.ready(connection, current): break
            contexts.membership.guarded_advance(connection, current, 64)
        assert contexts.membership.ready(connection, current)
        generation = contexts.begin(connection, current, 1)['generation']
    with report_model.begin() as connection:
        connection.execute(update(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 1).values(
            worker_target=99, autoscale_reason='later decision', host_capacity_reason='later host'))
    texts.normalize(report_model, 1, budget_seconds=30)
    settle(report_model)
    assert applied(report_model)['completion_text_ref'] != ref
    if report_model.dialect.name == 'postgresql': report_model.dispose()
    with root(report_model) as (connection, current):
        frozen = contexts.lookup(connection, current, generation, 'transfer_dispatch_batches', [1])[1]
        assert frozen['completion_input']['worker_target'] == 8
        assert frozen['completion_text_ref'] == ref
        contexts.abort(connection, current, generation, RuntimeError('test finished'))
    assert reconstruct(report_model, ref) == dict(autoscale_reason='old full decision 😀 '*1000, host_capacity_reason='old host')


def test_revision_is_selected_with_numeric_row_not_reloaded_after_a_concurrent_edit(report_model, monkeypatch):
    texts.normalize(report_model, 1, budget_seconds=30)
    with report_model.connect() as connection: old = texts.reference(connection, texts.stamp(connection, 1))
    original = texts.packets
    def race(connection, rows):
        change = update(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 1).values(
            autoscale_reason='newer text', worker_target=987)
        if report_model.dialect.name == 'postgresql':
            # A genuinely separate producer commits between the Root's point
            # SELECT and its canonical lookup, while the Root TX stays open.
            with report_model.begin() as producer: producer.execute(change)
        else: connection.execute(change)
        return original(connection, rows)
    monkeypatch.setattr(texts, 'packets', race)
    with root(report_model) as (connection, current):
        result = rm._payloads(connection, [dict(entity_type='transfer_dispatch_batches', entity_id=1)])
        assert result[('transfer_dispatch_batches', 1)]['completion_text_ref'] == old
        assert result[('transfer_dispatch_batches', 1)]['completion_input']['worker_target'] != 987
        assert texts.reference(connection, texts.stamp(connection, 1)) is None
