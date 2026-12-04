"""Immutable numeric frames: Root hooks plus adversarial applied-point changes."""

from datetime import timedelta

import pytest
from sqlalchemy import delete, event, insert, select, text, update

from app import console_completion_frames as frames, console_completion_geometry as geometry
from app import console_read_models as rm
from test_console_completion_receipts import receipt_model, root, AT, pricing_postgres


def packet(kind, source=1, *, at=0, size=0, queue=1):
    return dict(s=source, w=source, report_queue_item_id=queue,
        report_record_version=1, report_record=dict(fields=dict(
            started_at=(AT+timedelta(seconds=at)).isoformat(),
            completed_at=(AT+timedelta(seconds=at+2)).isoformat(),
            bytes_transferred=size if kind == frames.KINDS[0] else None)))


def apply(connection, current, kind, identity, value):
    if value is None:
        connection.execute(delete(rm.ledger).where(rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == kind, rm.ledger.c.entity_id == identity))
    else:
        rm._upsert(connection, rm.ledger, dict(tenant_id=current['tenant_id'], entity_type=kind,
            entity_id=identity, payload_json=rm.dumps(rm.report_records.ledger_payload(value))),
            ('tenant_id', 'entity_type', 'entity_id'), ('payload_json',))
    geometry.sync(connection, current, {(kind, identity):value})
    rm.facts.sync(connection, current['tenant_id'], {(kind, identity):value})


@pytest.fixture
def frame_model(receipt_model):
    with root(receipt_model) as (connection, current):
        rm.facts.metadata.create_all(connection)
        rm.scopes.metadata.create_all(connection)
        connection.execute(rm.ledger.insert(), [dict(tenant_id=current['tenant_id'], entity_type='sources',
            entity_id=identity, payload_json='{}') for identity in (1, 2)])
        for kind in frames.KINDS:
            for identity in (1, 2):
                apply(connection, current, kind, identity, packet(kind, at=10 if identity == 1 else 5,
                    size=2**60+3 if identity == 1 else 0))
            connection.execute(rm.facts.checkpoint.insert().values(tenant_id=current['tenant_id'],
                entity_type=kind, cursor_id=2, done=True))
            connection.execute(geometry.replays.insert().values(tenant_id=current['tenant_id'], entity_type=kind,
                protocol=geometry.REPLAY_VERSION, root_generation=current['generation'], cursor_id=2,
                ceiling_id=2, enumerated=True, done=True, waiting_json='[]'))
        apply(connection, current, frames.KINDS[0], 1000, packet(frames.KINDS[0], source=2))
    return receipt_model


def read(engine, generation, kind, limit=1):
    items, cursor = [], None
    with root(engine) as (connection, current):
        while True:
            page = frames.page(connection, current, generation, kind, after=cursor, limit=limit)
            items += page['items']
            cursor = page['next_after']
            if cursor is None: return items


def finish(engine, generation):
    for _ in range(32):
        with root(engine) as (connection, current):
            assert frames.advance(connection, current, generation, limit=1) == 1
            if frames._get(connection, current, generation)['state'] == 'SEALED': return
    pytest.fail('Temporal frame did not seal')


def test_immutable_frame_preserves_deletion_moves_time_corrections_and_late_low_ids(frame_model):
    with root(frame_model) as (connection, current):
        expected = {kind:geometry.page(connection, current, 1, kind)['items'] for kind in frames.KINDS}
        frame = frames.begin(connection, current, 1)
        generation = frame['generation']
        assert frame['segment_frontier'] == 1000
        with pytest.raises(rm.ProjectionUnavailable, match='selado'):
            frames.page(connection, current, generation, frames.KINDS[0])
        assert frames.advance(connection, current, generation, limit=1) == 1
    with root(frame_model) as (connection, current):
        apply(connection, current, frames.KINDS[0], 1, packet(frames.KINDS[0], at=-100, size=7))
        apply(connection, current, frames.KINDS[0], 2, None)
        apply(connection, current, frames.KINDS[1], 2, packet(frames.KINDS[1], source=2))
        apply(connection, current, frames.KINDS[0], 7, packet(frames.KINDS[0], at=-200))
        apply(connection, current, frames.KINDS[0], 1000, packet(frames.KINDS[0], source=1, at=-300))
        apply(connection, current, frames.KINDS[0], 1001, packet(frames.KINDS[0], at=-400))
    if frame_model.dialect.name == 'postgresql':
        frame_model.dispose()  # Recover from durable cursors on fresh sockets.
    finish(frame_model, generation)
    for kind in frames.KINDS:
        assert read(frame_model, generation, kind) == expected[kind]
    with root(frame_model) as (connection, current):
        assert frames._head(connection, current)['capturing_generation'] is None
        apply(connection, current, frames.KINDS[0], 1, packet(frames.KINDS[0], at=-500))
        assert frames.begin(connection, current, 2)['generation'] != generation
    assert read(frame_model, generation, frames.KINDS[0]) == expected[frames.KINDS[0]]


def test_before_image_live_index_and_membership_rollback_as_one_transaction(frame_model):
    kind = frames.KINDS[0]
    with root(frame_model) as (connection, current):
        expected = geometry.page(connection, current, 1, kind)['items']
        generation = frames.begin(connection, current, 1)['generation']
    with pytest.raises(RuntimeError, match='fixture crash'):
        with root(frame_model) as (connection, current):
            apply(connection, current, kind, 1, packet(kind, at=-10, size=2))
            assert connection.scalar(select(frames.copies.c.entity_id)) == 1
            raise RuntimeError('fixture crash')
    with root(frame_model) as (connection, current):
        assert connection.execute(select(frames.copies)).first() is None
        assert geometry.page(connection, current, 1, kind)['items'] == expected
        apply(connection, current, kind, 1, packet(kind, at=-20, size=3))
    finish(frame_model, generation)
    assert read(frame_model, generation, kind) == expected


def test_failed_auxiliary_capture_aborts_only_private_frame_not_root_apply(frame_model, monkeypatch):
    with root(frame_model) as (connection, current):
        generation = frames.begin(connection, current, 1)['generation']
        def fail(*_a, **_k): raise RuntimeError('synthetic private capture failure')
        monkeypatch.setattr(frames, '_store', fail)
        apply(connection, current, frames.KINDS[0], 1, packet(frames.KINDS[0], at=-20, size=3))
        assert frames._get(connection, current, generation)['state'] == 'ABORTED'
        assert frames._head(connection, current)['capturing_generation'] is None
        assert connection.execute(select(frames.copies)).first() is None
        assert connection.scalar(select(geometry.rows.c.bytes_transferred).where(
            geometry.rows.c.entity_type == frames.KINDS[0], geometry.rows.c.entity_id == 1)) == 3


def test_frame_identity_scope_corruption_and_deadline_are_fail_closed(frame_model):
    with root(frame_model) as (connection, current):
        with pytest.raises(rm.ProjectionUnavailable, match='Source sem metadados'):
            frames.begin(connection, current, 999)
        assert frames._head(connection, current) is None
        generation = frames.begin(connection, current, 1)['generation']
        with pytest.raises(rm.ProjectionUnavailable): frames.begin(connection, current, 2)
        with pytest.raises(ValueError, match='namespace'):
            frames.advance(connection, dict(current, tenant_id='other'), generation, limit=1)
        connection.execute(update(frames.frames).values(segment_cursor=1001))
        with pytest.raises(rm.ProjectionUnavailable, match='inválido'):
            frames.advance(connection, current, generation, limit=1)
        assert connection.execute(select(frames.copies)).first() is None
        connection.execute(update(frames.frames).values(segment_cursor=0))
        connection.info['console_projection_budget'] = (connection.get_transaction(), 0)
        with pytest.raises(rm.ProjectionUnavailable, match='Orçamento'):
            frames.advance(connection, current, generation, limit=1)
    with frame_model.begin() as connection:
        with pytest.raises(RuntimeError, match='Root transaction'):
            frames.advance(connection, rm.state(connection), generation, limit=1)


def test_future_control_is_preserved_and_never_reactivated(frame_model):
    with root(frame_model) as (connection, current):
        generation = frames.begin(connection, current, 1)['generation']
        connection.execute(update(frames.heads).values(protocol=VERSION_FUTURE))
        with pytest.raises(rm.ProjectionUnavailable): frames.advance(connection, current, generation, limit=1)
        with pytest.raises(rm.ProjectionUnavailable): frames.begin(connection, current, 1)
        apply(connection, current, frames.KINDS[0], 1, packet(frames.KINDS[0], at=-20, size=3))
        assert frames._head(connection, current)['protocol'] == VERSION_FUTURE
        assert connection.execute(select(frames.copies)).first() is None


def test_budget_expires_after_copy_without_committing_cursor_or_partial_rows(frame_model, monkeypatch):
    with root(frame_model) as (connection, current):
        generation = frames.begin(connection, current, 1)['generation']
        before = dict(frames._get(connection, current, generation))
        original = frames._store
        def expire(*args, **kwargs):
            original(*args, **kwargs)
            connection.info['console_projection_budget'] = (connection.get_transaction(), 0)
        monkeypatch.setattr(frames, '_store', expire)
        with pytest.raises(rm.ProjectionUnavailable, match='Orçamento'):
            frames.advance(connection, current, generation, limit=1)
        assert dict(frames._get(connection, current, generation)) == before
        assert connection.execute(select(frames.copies)).first() is None


VERSION_FUTURE = frames.VERSION+1


def test_postgres_sealed_time_pages_have_natural_index_seek_without_history_filters(frame_model):
    if frame_model.dialect.name != 'postgresql': pytest.skip('Natural PostgreSQL plan')
    with root(frame_model) as (connection, current):
        generation = frames.begin(connection, current, 1)['generation']
    finish(frame_model, generation)
    with frame_model.begin() as connection:
        original = dict(connection.execute(select(frames.copies).where(
            frames.copies.c.entity_type == frames.KINDS[0]).limit(1)).mappings().one())
        connection.execute(insert(frames.copies), [dict(original, entity_id=identity, source_id=2)
            for identity in range(100, 20100)])
        connection.execute(text('ANALYZE console_completion_frame_rows'))
    queries = []
    with root(frame_model) as (connection, current):
        connection.execute(text('SET TRANSACTION READ ONLY'))
        def record(_c, _cu, statement, params, *_a):
            if ' from console_completion_frame_rows ' in ' '.join(statement.lower().split()): queries.append((statement, params))
        event.listen(connection, 'before_cursor_execute', record)
        try: result = frames.page(connection, current, generation, frames.KINDS[0], limit=1)
        finally: event.remove(connection, 'before_cursor_execute', record)
        assert len(result['items']) == 1 and len(queries) == 1
        statement, params = queries[0]
        plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+statement, params).scalar()[0]['Plan']
        assert plan['Node Type'] == 'Limit'
        assert plan['Plans'][0]['Node Type'] in {'Index Scan', 'Index Only Scan'}
        assert plan['Plans'][0]['Index Name'] == 'ix_console_completion_frame_time'
        assert plan['Plans'][0].get('Rows Removed by Filter', 0) == 0
        assert plan.get('Shared Hit Blocks', 0)+plan.get('Shared Read Blocks', 0) < 40
