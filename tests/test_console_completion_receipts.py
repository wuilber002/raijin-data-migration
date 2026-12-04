"""Finite coverage receipts are independent of unrelated, continuous inbox work."""

from contextlib import contextmanager
from datetime import datetime, timezone
import time
import uuid

import pytest
from sqlalchemy import create_engine, select, update

from app import console_completion_geometry as geometry, console_read_models as rm, console_completion_frames as frames
from test_cost_pricing_reads_postgres import pricing_postgres

KIND = 'transfer_lane_segments'
AT = datetime(2026, 12, 4, tzinfo=timezone.utc)


@pytest.fixture(params=['sqlite', 'postgres'])
def receipt_model(request, monkeypatch):
    engine = create_engine('sqlite+pysqlite:///:memory:') if request.param == 'sqlite' else request.getfixturevalue('pricing_postgres')
    monkeypatch.setattr(rm, 'LOCK_ID', uuid.uuid4().int % (2**63))
    with engine.begin() as connection:
        rm.metadata.create_all(connection)
        geometry.install(connection)
        frames.metadata.create_all(connection)
        connection.execute(rm.control.insert().values(id=1, tenant_id='receipts', capture_tenant_id='receipts',
            generation='a'*32, capture_enabled=True, baseline_complete=True, state='SHADOW', version=1, updated_at=AT))
        connection.execute(rm.ledger.insert(), [dict(tenant_id='receipts', entity_type=KIND, entity_id=identity,
            payload_json='{}') for identity in (1, 2)])
    yield engine
    if request.param == 'sqlite': engine.dispose()


@contextmanager
def root(engine):
    with rm.projection_transaction(engine) as connection:
        assert rm._lock(connection)
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()+10)
        yield connection, rm.state(connection)


def apply(connection, current, identity, *, deleted=False):
    payload = None if deleted else dict(s=1, w=1, report_queue_item_id=identity,
        report_record_version=1, report_record=dict(fields=dict(started_at=AT.isoformat(),
            completed_at=None, bytes_transferred=0)))
    geometry.sync(connection, current, {(KIND, identity):payload})


def test_coverage_finishes_with_unrelated_same_kind_changes_still_pending(receipt_model):
    with root(receipt_model) as (connection, current):
        assert geometry.request_replay(connection, current, KIND, limit=2) == 2
        assert not geometry.work_pending(connection, current)
        assert geometry.request_replay(connection, current, KIND, limit=2) == 0
        assert geometry._waiting(geometry._control(connection, current, KIND)) == [1, 2]
        rm.enqueue(connection, current, KIND, 999)
        apply(connection, current, 1)
        assert geometry._waiting(geometry._control(connection, current, KIND)) == [2]
        apply(connection, current, 2)
        # Even requeued work for the same ID after its applied receipt cannot
        # erase that receipt or force all other sources to stop producing.
        rm.enqueue(connection, current, KIND, 1)
        assert geometry.guarded_advance(connection, current, 1) == 1  # Paid EOF.
        assert geometry.ready(connection, current, KIND)
        assert set(connection.scalars(select(rm.changes.c.entity_id))) == {1, 2, 999}


def test_index_replacement_and_receipt_are_one_transaction_including_delete(receipt_model):
    with root(receipt_model) as (connection, current):
        geometry.request_replay(connection, current, KIND, limit=2)
    with pytest.raises(RuntimeError, match='crash'):
        with root(receipt_model) as (connection, current):
            apply(connection, current, 1)
            assert geometry._waiting(geometry._control(connection, current, KIND)) == [2]
            raise RuntimeError('crash after receipt')
    with root(receipt_model) as (connection, current):
        assert connection.execute(select(geometry.rows)).first() is None
        assert geometry._waiting(geometry._control(connection, current, KIND)) == [1, 2]
        apply(connection, current, 1, deleted=True)
        apply(connection, current, 2)
        assert geometry.guarded_advance(connection, current, 1) == 1
        assert geometry.ready(connection, current, KIND)
        assert list(connection.scalars(select(geometry.rows.c.entity_id))) == [2]


def test_future_index_is_not_acknowledged_as_successful_coverage(receipt_model):
    with root(receipt_model) as (connection, current):
        geometry.request_replay(connection, current, KIND, limit=2)
        apply(connection, current, 1)
        connection.execute(update(geometry.rows).values(protocol=geometry.VERSION+1))
        connection.execute(update(geometry.replays).values(waiting_json='[1,2]'))
        apply(connection, current, 1, deleted=True)
        apply(connection, current, 2)
        assert geometry._waiting(geometry._control(connection, current, KIND)) == [1]
        assert not geometry.ready(connection, current, KIND)
        assert not geometry.work_pending(connection, current)
        assert connection.scalar(select(geometry.rows.c.protocol).where(geometry.rows.c.entity_id == 1)) == geometry.VERSION+1


@pytest.mark.parametrize('raw', ['{}', '[true]', '[1,1]', '[3]', '[[]]', '['*21002])
def test_corrupt_receipts_fail_closed_without_overwrite_or_busy_loop(receipt_model, raw):
    with root(receipt_model) as (connection, current):
        geometry.request_replay(connection, current, KIND, limit=2)
        connection.execute(update(geometry.replays).values(waiting_json=raw))
        assert not geometry.ready(connection, current, KIND)
        assert not geometry.work_pending(connection, current)
        assert geometry.guarded_advance(connection, current, 1) == 0
        with pytest.raises(rm.ProjectionUnavailable, match='Recibos'):
            geometry.request_replay(connection, current, KIND, limit=2)
        apply(connection, current, 1)
        assert connection.scalar(select(geometry.replays.c.waiting_json)) == raw


def test_receipt_page_remains_bounded_and_does_not_advance_before_its_ack(receipt_model):
    with root(receipt_model) as (connection, current):
        assert geometry.request_replay(connection, current, KIND, limit=1) == 1
        first = dict(geometry._control(connection, current, KIND))
        assert geometry.request_replay(connection, current, KIND, limit=1) == 0
        assert dict(geometry._control(connection, current, KIND)) == first
        apply(connection, current, 1)
        assert geometry.request_replay(connection, current, KIND, limit=1) == 1
        assert geometry._waiting(geometry._control(connection, current, KIND)) == [2]
        assert geometry._control(connection, current, KIND)['ceiling_id'] == 2
        connection.execute(rm.ledger.insert().values(tenant_id='receipts', entity_type=KIND, entity_id=3, payload_json='{}'))
        apply(connection, current, 2)
        assert geometry.guarded_advance(connection, current, 1) == 1
        assert geometry.ready(connection, current, KIND)
        assert geometry._control(connection, current, KIND)['cursor_id'] == 2


def test_control_limits_corrupt_text_before_returning_it_to_the_reader(receipt_model):
    with root(receipt_model) as (connection, current):
        geometry.request_replay(connection, current, KIND, limit=1)
        raw = '['*100000
        connection.execute(update(geometry.replays).values(waiting_json=raw))
        row = geometry._control(connection, current, KIND)
        assert len(row['waiting_json']) == geometry.MAX_RECEIPT_BYTES+1
        assert not geometry.work_pending(connection, current)
        diagnostic = geometry.diagnostics(connection, current)['kinds'][KIND]
        assert diagnostic['state'] == 'INVALID_CHECKPOINT' and diagnostic['waiting_receipts'] is None
        assert 'waiting_json' not in diagnostic
        assert connection.scalar(select(geometry.replays.c.waiting_json)) == raw


@pytest.mark.parametrize('change', [dict(waiting_json='[1]'), dict(cursor_id=-1), dict(protocol=99)])
def test_install_preserves_legacy_metadata_that_cannot_be_safely_translated(receipt_model, change):
    with root(receipt_model) as (connection, current):
        geometry.request_replay(connection, current, KIND, limit=1)
        connection.execute(update(geometry.replays).values(protocol=1, waiting_json='[]'))
        connection.execute(update(geometry.replays).values(**change))
        before = dict(geometry._control(connection, current, KIND))
        geometry.install(connection)
        assert dict(geometry._control(connection, current, KIND)) == before
