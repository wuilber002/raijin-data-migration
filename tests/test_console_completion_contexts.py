"""Same-point contexts survive real transaction boundaries and adversarial moves."""

from datetime import timedelta
import json

import pytest
from sqlalchemy import delete, event, select, update

from app import console_completion_contexts as contexts, console_completion_frames as frames
from app import console_completion_inputs as inputs, console_completion_geometry as geometry
from app import console_read_models as rm
from app import console_completion_membership as membership
from app import console_completion_queue_links as queue_links
from test_console_completion_frames import frame_model, receipt_model, root, AT, pricing_postgres
from test_console_completion_frames import apply as apply_geometry, finish as finish_geometry
from test_console_completion_inputs import row


def payload(kind, owner=1, **values):
    value = dict(row(kind), **values)
    if 'source_id' in value: value['source_id'] = owner
    return dict(s=owner, w=value.get('wave_id'), **inputs.encode(kind, value))


def mutate(connection, current, kind, identity, value):
    raw = connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id == current['tenant_id'],
        rm.ledger.c.entity_type == kind, rm.ledger.c.entity_id == identity))
    contexts.observe(connection, current, {(kind, identity):value}, {(kind, identity):raw})
    membership.sync(connection, current, {(kind, identity):value})
    if kind in frames.KINDS and value is not None:
        data = value['completion_input']
        value = dict(value, report_queue_item_id=data.get('queue_item_id'), report_record_version=1,
            report_record=dict(fields=dict(started_at=data['started_at'], completed_at=data.get('completed_at'),
                bytes_transferred=data.get('bytes_transferred'))))
    if kind in frames.KINDS:
        apply_geometry(connection, current, kind, identity, value)
        queue_links.sync(connection, current, {(kind, identity):value})
    else:
        key = (rm.ledger.c.tenant_id == current['tenant_id'], rm.ledger.c.entity_type == kind, rm.ledger.c.entity_id == identity)
        if value is None:
            connection.execute(delete(rm.ledger).where(*key))
        else:
            rm._upsert(connection, rm.ledger, dict(tenant_id=current['tenant_id'], entity_type=kind,
                entity_id=identity, payload_json=rm.dumps(value)), ('tenant_id', 'entity_type', 'entity_id'), ('payload_json',))
        rm.facts.sync(connection, current['tenant_id'], {(kind, identity):value})


@pytest.fixture
def context_model(frame_model):
    with root(frame_model) as (connection, current):
        contexts.metadata.create_all(connection)
        from app import console_source_completion_replay as replay
        replay.metadata.create_all(connection)
        rm.source_completion_driver.watch.metadata.create_all(connection)
        membership.metadata.create_all(connection)
        queue_links.metadata.create_all(connection)
        for kind in contexts.KINDS:
            if kind in frames.KINDS:
                for original in connection.execute(select(geometry.rows).where(geometry.rows.c.entity_type == kind)).mappings():
                    extra = {name:original[name] for name in ('started_at', 'completed_at', 'queue_item_id', 'wave_id', 'bytes_transferred')
                        if name in inputs.FIELDS[kind]}
                    value = payload(kind, original['source_id'], **extra)
                    connection.execute(update(rm.ledger).where(rm.ledger.c.tenant_id == current['tenant_id'],
                        rm.ledger.c.entity_type == kind, rm.ledger.c.entity_id == original['entity_id'])
                        .values(payload_json=rm.dumps(value)))
            else:
                for identity in (1, 2, 1000):
                    extra = dict(wave_id=1 if identity < 1000 else 2) if 'wave_id' in inputs.FIELDS[kind] else {}
                    if kind == 'transfer_queue_items': extra['object_id'] = identity
                    mutate(connection, current, kind, identity, payload(kind, 1 if identity < 1000 else 2, **extra))
        for identity in (1, 2):
            connection.execute(update(rm.ledger).where(rm.ledger.c.entity_type == 'sources', rm.ledger.c.entity_id == identity)
                .values(payload_json=rm.dumps(payload('sources', identity))))
        mutate(connection, current, 'runtime_settings', 1, payload('runtime_settings'))
        membership.request(connection, current)
        for _ in range(32):
            if membership.ready(connection, current): break
            assert membership.guarded_advance(connection, current, 100) > 0
        assert membership.ready(connection, current)
    return frame_model


def begin(engine):
    with root(engine) as (connection, current):
        return contexts.begin(connection, current, 1)['generation']


def lookup(engine, generation, kind, ids):
    with root(engine) as (connection, current):
        return contexts.lookup(connection, current, generation, kind, ids)


def finish(engine, generation, *, close=True):
    with root(engine) as (connection, current):
        sealed = frames._get(connection, current, generation)['state'] == 'SEALED'
    if not sealed: finish_geometry(engine, generation)
    for _ in range(128):
        with root(engine) as (connection, current):
            if contexts._get(connection, current, generation)['kind_index'] == len(contexts.KINDS):
                if close: contexts.close(connection, current, generation)
                return
            assert contexts.advance(connection, current, generation, limit=1) == 1
    pytest.fail('Context membership did not finish')


def test_same_point_scalars_links_and_membership_survive_moves_deletes_and_late_ids(context_model):
    generation = begin(context_model)
    with root(context_model) as (connection, current):
        expected = {identity:dict(completion_input_version=inputs.VERSION, completion_input=inputs.packet('objects', value))
            for identity, value in contexts._read_live(connection, current, 'objects', [1, 2]).items()}
        assert not contexts._rows(connection, current, generation, 'objects', [1, 2])
    with root(context_model) as (connection, current):
        contexts.advance(connection, current, generation, limit=1)  # Freeze wave #1 only.
        mutate(connection, current, 'objects', 1, None)
        mutate(connection, current, 'objects', 2, payload('objects', 2, restored_at=AT+timedelta(microseconds=9)))
        mutate(connection, current, 'objects', 7, payload('objects', 1))
        mutate(connection, current, 'objects', 1000, payload('objects', 1))
        mutate(connection, current, 'objects', 1001, payload('objects', 1))
        mutate(connection, current, 'transfer_queue_items', 1, payload('transfer_queue_items', object_id=1000))
        mutate(connection, current, 'runtime_settings', 1, payload('runtime_settings', max_throughput_mbps=9000))
        mutate(connection, current, 'sources', 1, payload('sources', completion_estimate_json='{"schema":3,"link_mbps":9000}'))
    if context_model.dialect.name == 'postgresql': context_model.dispose()  # Fresh sockets, no retained Python frame state.
    assert lookup(context_model, generation, 'transfer_queue_items', [1])[1]['completion_input']['object_id'] == 1
    assert lookup(context_model, generation, 'runtime_settings', [1])[1]['completion_input']['max_throughput_mbps'] == 0
    assert lookup(context_model, generation, 'sources', [1])[1]['completion_input']['completion_estimate_json'] is None
    assert lookup(context_model, generation, 'objects', [1001])[1001] is None
    finish(context_model, generation)
    found, cursor = {}, 0
    with root(context_model) as (connection, current):
        while True:
            page = contexts.page(connection, current, generation, 'objects', after=cursor, limit=1)
            found.update(page['items'])
            if page['next_after'] is None: break
            cursor = page['next_after']
    assert found == expected
    assert lookup(context_model, generation, 'objects', [7])[7] is None


def test_before_images_capture_foreign_dependencies_even_after_numeric_frame_seals(context_model):
    generation = begin(context_model)
    finish_geometry(context_model, generation)
    with root(context_model) as (connection, current):
        assert frames._head(connection, current)['capturing_generation'] is None
        assert contexts._head(connection, current)['capturing_generation'] == generation
        mutate(connection, current, 'objects', 1000, payload('objects', 2, transfer_elapsed_seconds=99))
    foreign = lookup(context_model, generation, 'objects', [1000])[1000]
    assert foreign['completion_input']['source_id'] == 2
    assert foreign['completion_input']['transfer_elapsed_seconds'] is None
    finish(context_model, generation)
    assert lookup(context_model, generation, 'objects', [1000])[1000] == foreign


def test_absent_low_id_is_not_backfilled_with_a_later_insert(context_model):
    generation = begin(context_model)
    assert lookup(context_model, generation, 'objects', [999])[999] is None
    with root(context_model) as (connection, current):
        mutate(connection, current, 'objects', 999, payload('objects'))
    assert lookup(context_model, generation, 'objects', [999])[999] is None
    finish(context_model, generation)


def test_mutation_and_its_first_image_rollback_together(context_model):
    generation = begin(context_model)
    with pytest.raises(RuntimeError, match='crash'):
        with root(context_model) as (connection, current):
            mutate(connection, current, 'objects', 1, payload('objects', transfer_elapsed_seconds=5))
            assert connection.scalar(select(contexts.copies.c.entity_id).where(contexts.copies.c.entity_type == 'objects')) == 1
            raise RuntimeError('crash after ledger replacement')
    assert lookup(context_model, generation, 'objects', [1])[1]['completion_input']['transfer_elapsed_seconds'] is None


def test_sealed_context_only_reads_frozen_rows_and_never_reloads_missing_dependencies(context_model):
    generation = begin(context_model)
    finish(context_model, generation)
    sql = []
    def record(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(context_model, 'before_cursor_execute', record)
    try:
        assert lookup(context_model, generation, 'objects', [1])[1] is not None
        with pytest.raises(rm.ProjectionUnavailable, match='antes do selo'):
            lookup(context_model, generation, 'objects', [998])
    finally: event.remove(context_model, 'before_cursor_execute', record)
    assert not any('console_read_contributions' in statement or statement.startswith(('insert ', 'update ', 'delete '))
        or ' from objects ' in statement or ' from runtime_settings ' in statement for statement in sql)


def test_failed_scalar_preflight_leaves_no_numeric_frame_or_context_head(context_model):
    with root(context_model) as (connection, current):
        connection.execute(delete(rm.ledger).where(rm.ledger.c.entity_type == 'runtime_settings'))
        with pytest.raises(rm.ProjectionUnavailable, match='escalares'):
            contexts.begin(connection, current, 1)
        assert frames._head(connection, current) is None
        assert contexts._head(connection, current) is None
        assert connection.execute(select(contexts.jobs)).first() is None
        assert connection.execute(select(contexts.copies)).first() is None


@pytest.mark.parametrize('broken', ['missing_coverage', 'future_index'])
def test_incomplete_full_membership_is_not_certified_by_sparse_facts(context_model, broken):
    with root(context_model) as (connection, current):
        if broken == 'missing_coverage':
            connection.execute(delete(membership.replays).where(membership.replays.c.entity_type == 'objects'))
        else:
            connection.execute(update(membership.rows).where(membership.rows.c.entity_type == 'objects').values(protocol=9))
        with pytest.raises(rm.ProjectionUnavailable, match='Pertencimento completo'):
            contexts.begin(connection, current, 1)
        assert frames._head(connection, current) is None
        assert contexts._head(connection, current) is None
        assert connection.execute(select(contexts.jobs)).first() is None


def test_deadline_after_page_copy_rolls_back_rows_membership_and_cursor(context_model, monkeypatch):
    generation = begin(context_model)
    original = contexts._store
    def expire(connection, current, *args, **kwargs):
        original(connection, current, *args, **kwargs)
        connection.info['console_projection_budget'] = (connection.get_transaction(), 0)
    monkeypatch.setattr(contexts, '_store', expire)
    with root(context_model) as (connection, current):
        before = contexts._get(connection, current, generation)
        with pytest.raises(rm.ProjectionUnavailable, match='Orçamento'):
            contexts.advance(connection, current, generation, limit=1)
        assert contexts._get(connection, current, generation) == before
        assert connection.execute(select(contexts.copies).where(contexts.copies.c.entity_type == 'waves')).first() is None


def test_lost_before_image_aborts_private_context_but_domain_apply_continues(context_model, monkeypatch):
    generation = begin(context_model)
    original = contexts._store
    def broken(connection, current, generation, kind, values):
        original(connection, current, generation, kind, values)
        raise RuntimeError('fixture copy failure')
    monkeypatch.setattr(contexts, '_store', broken)
    with root(context_model) as (connection, current):
        mutate(connection, current, 'objects', 1, payload('objects', transfer_elapsed_seconds=7))
        assert contexts._get(connection, current, generation)['state'] == 'ABORTED'
        assert contexts._head(connection, current)['capturing_generation'] is None
        assert frames._get(connection, current, generation)['state'] == 'ABORTED'
        raw = connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.entity_type == 'objects', rm.ledger.c.entity_id == 1))
        assert json.loads(raw)['completion_input']['transfer_elapsed_seconds'] == 7


def test_future_protocol_and_corrupt_progress_are_preserved_without_mutation(context_model):
    generation = begin(context_model)
    with root(context_model) as (connection, current):
        connection.execute(update(contexts.jobs).values(protocol=VERSION_FUTURE))
        with pytest.raises(rm.ProjectionUnavailable): contexts.advance(connection, current, generation, limit=1)
        mutate(connection, current, 'objects', 1, payload('objects', transfer_elapsed_seconds=3))
        assert connection.scalar(select(contexts.jobs.c.protocol)) == VERSION_FUTURE
        connection.execute(update(contexts.jobs).values(protocol=contexts.VERSION, cursors_json='{"objects":9999}'))
        with pytest.raises(rm.ProjectionUnavailable): contexts.advance(connection, current, generation, limit=1)
        assert connection.scalar(select(contexts.jobs.c.cursors_json)) == '{"objects":9999}'


def test_partial_cohort_never_certifies_a_missing_foreign_dependency_as_absent(context_model):
    generation = begin(context_model)
    with root(context_model) as (connection, current):
        connection.execute(update(contexts.jobs).values(global_coverage=False))
        with pytest.raises(rm.ProjectionUnavailable, match='Cohort parcial'):
            contexts.lookup(connection, current, generation, 'objects', [999])
        assert connection.execute(select(contexts.copies).where(contexts.copies.c.entity_id == 999)).first() is None


def test_partial_cohort_tombstone_only_proves_source_membership_not_foreign_absence(context_model):
    generation = begin(context_model)
    with root(context_model) as (connection, current):
        connection.execute(update(contexts.jobs).values(global_coverage=False))
        mutate(connection, current, 'objects', 7, payload('objects'))
        with pytest.raises(rm.ProjectionUnavailable, match='Cohort parcial'):
            contexts.lookup(connection, current, generation, 'objects', [7])
        assert contexts.lookup(connection, current, generation, 'objects', [7], _owned=True) == {7:None}


VERSION_FUTURE = contexts.VERSION+1


def test_wave_dependency_pages_include_foreign_historical_objects_at_the_same_point(context_model):
    with root(context_model) as (connection, current):
        mutate(connection, current, 'objects', 1000, payload('objects', 2, wave_id=1,
            is_current_revision=False, restore_requested_at=None, restored_at=AT))
    generation = begin(context_model)
    with root(context_model) as (connection, current):
        expected = contexts._read_live(connection, current, 'objects', [1, 2, 1000])
        mutate(connection, current, 'objects', 1, None)
        mutate(connection, current, 'objects', 2, payload('objects', wave_id=2))
        mutate(connection, current, 'objects', 1000, payload('objects', 2, wave_id=2, restored_at=AT+timedelta(days=1)))
        mutate(connection, current, 'objects', 7, payload('objects', wave_id=1))
        mutate(connection, current, 'objects', 1001, payload('objects', wave_id=1))
    if context_model.dialect.name == 'postgresql': context_model.dispose()
    found, cursor = {}, 0
    for _ in range(16):
        with root(context_model) as (connection, current):
            page = contexts.wave_objects(connection, current, generation, 1, after=cursor, limit=1)
            assert page['processed'] == 1
            cursor = page['after']
            found.update(page['items'])
            if page['done']: break
    else: pytest.fail('Wave dependency membership did not finish')
    assert {identity:value['completion_input'] for identity, value in found.items()} == {
        identity:value['completion_input'] for identity, value in expected.items()}
    finish(context_model, generation)
    with root(context_model) as (connection, current):
        source_members = contexts.page(connection, current, generation, 'objects')['items']
        assert set(source_members) == {1, 2}
        assert contexts.lookup(connection, current, generation, 'objects', [1000])[1000] == found[1000]
        with pytest.raises(rm.ProjectionUnavailable, match='em captura'):
            contexts.wave_objects(connection, current, generation, 1)


@pytest.mark.parametrize('invalid', ['partial', 'foreign_wave', 'cursor'])
def test_wave_dependencies_do_not_invent_partial_cohort_closure_or_cross_source_waves(context_model, invalid):
    generation = begin(context_model)
    with root(context_model) as (connection, current):
        if invalid == 'partial': connection.execute(update(contexts.jobs).values(global_coverage=False))
        before = list(connection.execute(select(contexts.copies)))
        with pytest.raises((ValueError, rm.ProjectionUnavailable)):
            contexts.wave_objects(connection, current, generation, 1000 if invalid == 'foreign_wave' else 1,
                after=1001 if invalid == 'cursor' else 0, limit=1)
        assert list(connection.execute(select(contexts.copies))) == before


def test_wave_dependency_page_deadline_rolls_back_both_lookup_stages(context_model, monkeypatch):
    generation = begin(context_model)
    original = contexts._store
    def expire(connection, current, generation, kind, values):
        original(connection, current, generation, kind, values)
        if kind == 'objects': connection.info['console_projection_budget'] = (connection.get_transaction(), 0)
    monkeypatch.setattr(contexts, '_store', expire)
    with root(context_model) as (connection, current):
        before = list(connection.execute(select(contexts.copies)))
        with pytest.raises(rm.ProjectionUnavailable, match='Orçamento'):
            contexts.wave_objects(connection, current, generation, 1, limit=1)
        assert list(connection.execute(select(contexts.copies))) == before
