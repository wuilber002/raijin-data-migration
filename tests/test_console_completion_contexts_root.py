"""Real domain updates pass through the ordinary Root's before-image hook."""

import json
from datetime import timedelta

import pytest
from sqlalchemy import delete, select, update

from app import main, console_read_models as rm, console_completion_contexts as contexts
from app import console_completion_membership as membership, maintenance
from test_console_completion_geometry import report_model, cost_model, pricing_postgres, prepared_geometry, AT
from test_console_completion_contexts import root, finish
from test_console_read_models import settle


def test_normal_root_freezes_links_settings_and_raw_geometry_at_one_point(report_model):
    with root(report_model) as (connection, current):
        generation = contexts.begin(connection, current, 1)['generation']
        expected = {kind:contexts._read_live(connection, current, kind, [1])[1]['completion_input']
            for kind in ('objects', 'transfer_queue_items', 'waves', 'transfer_lane_segments')}
        source = contexts.lookup(connection, current, generation, 'sources', [1])[1]
        settings = contexts.lookup(connection, current, generation, 'runtime_settings', [1])[1]
    with report_model.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(
            transfer_elapsed_seconds=7.123456, restore_requested_at=AT, restored_at=AT+timedelta(microseconds=9)))
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1).values(object_id=2))
        connection.execute(update(main.Wave).where(main.Wave.id == 1).values(
            planned_restore_at=AT+timedelta(days=1), transfer_observed_completed_at=AT+timedelta(seconds=20)))
        connection.execute(update(main.TransferLaneSegment).where(main.TransferLaneSegment.id == 1).values(
            started_at=AT+timedelta(seconds=1), completed_at=AT+timedelta(seconds=10)))
        connection.execute(update(main.Source).where(main.Source.id == 1).values(
            completion_estimate_json='{"schema":3,"link_mbps":9000}'))
        connection.execute(update(main.RuntimeSettings).where(main.RuntimeSettings.id == 1).values(max_throughput_mbps=9000))
    settle(report_model)
    if report_model.dialect.name == 'postgresql': report_model.dispose()
    with root(report_model) as (connection, current):
        for kind, value in expected.items():
            assert contexts.lookup(connection, current, generation, kind, [1])[1]['completion_input'] == value
        assert contexts.lookup(connection, current, generation, 'sources', [1])[1] == source
        assert contexts.lookup(connection, current, generation, 'runtime_settings', [1])[1] == settings
        changed = json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(
            rm.ledger.c.tenant_id == current['tenant_id'], rm.ledger.c.entity_type == 'transfer_queue_items', rm.ledger.c.entity_id == 1)))
        assert changed['completion_input']['object_id'] == 2
    finish(report_model, generation)
    with root(report_model) as (connection, current):
        assert contexts._get(connection, current, generation)['state'] == 'SEALED'
        members = contexts.page(connection, current, generation, 'objects', limit=100)['items']
        assert set(members) == set(range(1, 9))
        assert members[5]['completion_input']['is_current_revision'] is False
        assert members[1]['completion_input']['restored_at'] is None
        assert members[6]['completion_input']['wave_id'] is None
        for kind, value in expected.items():
            assert contexts.lookup(connection, current, generation, kind, [1])[1]['completion_input'] == value


def test_explicit_membership_prepare_respects_maintenance_and_root_budget_without_reader_promotion(report_model):
    with report_model.begin() as connection:
        connection.execute(delete(membership.replays))
        connection.execute(delete(membership.rows))
        connection.execute(update(maintenance.control).where(maintenance.control.c.id == 1)
            .values(active=True, state='QUIESCENT'))
        routes = list(connection.execute(select(rm.routes)))
    with pytest.raises(rm.ProjectionUnavailable, match='manutenção'):
        membership.prepare(report_model)
    with report_model.begin() as connection:
        assert connection.execute(select(membership.replays)).first() is None
        assert rm.status_report(connection)['completion_membership']['kinds'] == dict.fromkeys(membership.KINDS)
        assert connection.execute(select(membership.replays)).first() is None
        connection.execute(update(maintenance.control).where(maintenance.control.c.id == 1).values(active=False, state='NORMAL'))
    assert membership.prepare(report_model)['readers_enabled'] is False
    with report_model.begin() as connection:
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(version=64))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(transfer_elapsed_seconds=7))
        pending = list(connection.execute(select(rm.changes).order_by(rm.changes.c.entity_type, rm.changes.c.entity_id)))
    result = rm.consume(report_model, batch_size=1, budget_seconds=30)
    assert result['completion_membership_processed'] == result['inventory_processed'] == 1
    assert result['processed'] == 0
    with report_model.connect() as connection:
        after = list(connection.execute(select(rm.changes).order_by(rm.changes.c.entity_type, rm.changes.c.entity_id)))
        assert all(row in after for row in pending)
    for _ in range(100):
        result = rm.consume(report_model, batch_size=3, budget_seconds=30)
        assert result['processed']+result['inventory_processed'] <= 3
        with report_model.connect() as connection:
            if membership.ready(connection, rm.state(connection)): break
    else: pytest.fail('Root did not finish finite applied membership replay')
    with report_model.connect() as connection:
        assert list(connection.execute(select(rm.routes))) == routes
