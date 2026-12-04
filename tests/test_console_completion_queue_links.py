"""Reverse dependencies remain exact across reparent/delete/late-ID races."""
from datetime import timedelta
import json

import pytest
from sqlalchemy import delete, select, text, update

from app import console_completion_queue_links as links, console_read_models as rm
from test_console_source_completion_builds import model, begin
from test_console_completion_contexts import context_model, frame_model, receipt_model, pricing_postgres, root, mutate, payload, AT


def collect(engine, generation, parents, limit=3):
    found, cursor, paid = {}, (0, 0), 0
    for _ in range(30):
        with root(engine) as (connection, current):
            page = links.page(connection, current, generation, parents, after=cursor, limit=limit)
            assert 1 <= page['processed'] <= limit
            paid += page['processed']
            found.update({row['segment_id']:row for row in page['items']})
            cursor = page['after']
            if page['done']: return found, paid
    pytest.fail('Reverse point page did not terminate')


def test_same_point_reverse_membership_survives_moves_deletes_and_low_or_high_late_ids(model):
    generation = begin(model)
    expected, _ = collect(model, generation, [1, 2, 1000])
    with root(model) as (connection, current):
        mutate(connection, current, 'transfer_lane_segments', 1, None)
        mutate(connection, current, 'transfer_lane_segments', 2, payload('transfer_lane_segments',
            queue_item_id=2, started_at=AT+timedelta(days=1)))
        mutate(connection, current, 'transfer_lane_segments', 7, payload('transfer_lane_segments',
            queue_item_id=2, started_at=AT+timedelta(days=2)))
        mutate(connection, current, 'transfer_lane_segments', 1001, payload('transfer_lane_segments', queue_item_id=1))
    if model.dialect.name == 'postgresql': model.dispose()
    actual, paid = collect(model, generation, [1, 2, 1000])
    assert actual == expected
    assert paid > len(expected)  # Changed-owner and late-absence candidates pay too.
    with root(model) as (connection, current):
        from app import console_source_completion_builds as builds
        builds.abort(connection, current, generation)
        with pytest.raises(rm.ProjectionUnavailable): links.page(connection, current, generation, [1], limit=1)


def test_reverse_before_image_live_index_and_geometry_rollback_together(model, monkeypatch):
    generation = begin(model)
    with root(model) as (connection, current):
        before = list(connection.execute(select(links.rows)))
        original_geometry = list(connection.execute(select(links.geometry.rows)))
    original = links._capture
    def fail(*args, **kwargs):
        original(*args, **kwargs)
        raise RuntimeError('crash after reverse COW')
    monkeypatch.setattr(links, '_capture', fail)
    with pytest.raises(RuntimeError, match='reverse COW'):
        with root(model) as (connection, current):
            mutate(connection, current, 'transfer_lane_segments', 1, payload('transfer_lane_segments', queue_item_id=2))
    with root(model) as (connection, current):
        assert list(connection.execute(select(links.rows))) == before
        assert list(connection.execute(select(links.geometry.rows))) == original_geometry


def test_reverse_replay_checkpoint_and_rows_rollback_on_deadline(model, monkeypatch):
    with root(model) as (connection, current):
        connection.execute(delete(links.replays))
        connection.execute(delete(links.rows))
        links.request(connection, current)
        before = dict(links._control(connection, current))
        original = links.sync
        def expire(connection, *args, **kwargs):
            original(connection, *args, **kwargs)
            connection.info['console_projection_budget'] = (connection.get_transaction(), 0)
        monkeypatch.setattr(links, 'sync', expire)
        assert links.guarded_advance(connection, current, 1) == 0
        assert dict(links._control(connection, current)) == before
        assert connection.execute(select(links.rows)).first() is None


@pytest.mark.parametrize('mode', ['future_checkpoint', 'future_row', 'wrong_generation', 'bad_cursor', 'missing_packet'])
def test_future_or_unproven_reverse_metadata_does_not_become_zero_coverage(model, mode):
    with root(model) as (connection, current):
        if mode == 'future_checkpoint': connection.execute(update(links.replays).values(protocol=9))
        elif mode == 'wrong_generation': connection.execute(update(links.replays).values(root_generation='b'*32))
        elif mode == 'bad_cursor': connection.execute(update(links.replays).values(cursor_id=1001))
        elif mode == 'future_row': connection.execute(update(links.rows).values(protocol=9))
        else:
            connection.execute(update(rm.ledger).where(rm.ledger.c.entity_type == links.KIND,
                rm.ledger.c.entity_id == 1).values(payload_json='{}'))
            links.sync(connection, current, {(links.KIND, 1):True})
        assert not links.ready(connection, current)
        assert not links.work_pending(connection, current)
        if mode in {'future_checkpoint', 'wrong_generation', 'bad_cursor'}:
            before = list(connection.execute(select(links.rows)))
            links.sync(connection, current, {(links.KIND, 1):None})
            assert list(connection.execute(select(links.rows))) == before
            with pytest.raises(rm.ProjectionUnavailable): links.request(connection, current)


def test_parent_id_block_seek_uses_covering_index_without_scanning_unrelated_queues(model):
    if model.dialect.name != 'postgresql': pytest.skip('PostgreSQL planner evidence')
    with root(model) as (connection, current):
        for first in range(10000, 30000, 1000):
            connection.execute(links.rows.insert(), [dict(tenant_id=current['tenant_id'], generation=links.LIVE,
                segment_id=identity, protocol=links.VERSION, present=True, valid=True,
                queue_id=1000001 if identity == 10000 else 1000007 if identity == 10007 else 2000000,
                started_at=AT, root_generation=None, ceiling_id=None) for identity in range(first, first+1000)])
        connection.execute(text('ANALYZE console_completion_queue_links'))
        query = select(links.rows.c.queue_id, links.rows.c.segment_id).where(
            *links._key(current, links.LIVE), links.rows.c.queue_id.in_([1000001, 1000007]),
            links.rows.c.segment_id <= 30000).order_by(links.rows.c.queue_id, links.rows.c.segment_id).limit(2)
        plan = connection.scalar(text('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+str(query.compile(
            dialect=connection.dialect, compile_kwargs={'literal_binds':True}))))
        encoded = json.dumps(plan)
        assert 'ix_completion_queue_links_parent' in encoded and 'Seq Scan' not in encoded
