"""Pinned failure samples in the actual admitted Root, no cloud or rollout."""

from datetime import timedelta
import json
import time
from uuid import uuid4

import pytest
from sqlalchemy import delete, event, func, select, text, update

from app import main, console_read_models as rm, console_failure_groups as groups
from app import console_failure_artifacts as artifacts, console_generation_context as context
from app.console_wave_report_details import transfer_failure_groups
from test_console_failure_artifacts import model as evidence_model
from test_restored_transfer_priority import session
from test_console_read_models import settle


@pytest.fixture(autouse=True)
def isolated_root_lock(monkeypatch):
    monkeypatch.setattr(rm, 'LOCK_ID', uuid4().int % 2**63)


@pytest.fixture
def model(evidence_model):
    with evidence_model.begin() as connection:
        rm.install(connection)
        connection.execute(update(main.TransferQueueItem).values(priority_details_json='{"last_transfer_error":{"message":"failed","extra":1}}'))
    rm.start_bootstrap(evidence_model, source_id=1)
    settle(evidence_model)
    rm.report_vectors.configure_producer(evidence_model, enabled=True)
    return evidence_model


def read(engine, **options):
    with engine.connect() as connection:
        return groups.page(connection, rm.state(connection), 1, **options)


def finish(engine, limit=10):
    values = []
    for _ in range(200):
        value = rm.consume(engine, batch_size=limit, budget_seconds=30)
        values.append(value)
        assert value['processed']+value['inventory_processed'] <= limit
        assert value['failure_group_processed'] <= limit
        with engine.connect() as connection:
            current = rm.state(connection)
            if not groups.work_pending(connection, current, rm.now()):
                failed = connection.execute(select(groups.jobs.c.error_code).where(groups.jobs.c.failures > 0)).first()
                assert failed is None, groups.diagnostics(connection, current)
                return values
    pytest.fail('Failure groups did not settle')


def until_frozen(engine):
    for _ in range(120):
        rm.consume(engine, batch_size=1, budget_seconds=30)
        with engine.connect() as connection:
            job = connection.execute(select(groups.jobs).where(groups.jobs.c.wave_id == 1)).mappings().first()
            if job and job['manifest_json'] is not None:
                return dict(job)
    pytest.fail('Failure sample did not freeze')


def add_failures(engine, values):
    with engine.begin() as connection:
        connection.execute(main.ObjectRecord.__table__.insert(), [dict(id=identity, source_id=1, wave_id=1,
            object_key=f'new-{identity}', size_bytes=1, state='FAILED') for identity, _ in values])
        connection.execute(main.TransferQueueItem.__table__.insert(), [dict(id=identity, source_id=1,
            wave_id=1, object_id=identity, size_bytes=1, state='FAILED', priority_details_json=json.dumps(
                {'last_transfer_error': evidence})) for identity, evidence in values])


def retry_due(engine):
    # Explicit deterministic test clock advancement, never a production repair.
    with engine.begin() as connection:
        connection.execute(update(groups.jobs).values(retry_at=None))


def test_actual_root_exact_grouping_and_one_entity_budget(model):
    values = finish(model, 1)
    result = read(model)
    with model.connect() as connection:
        rows = list(connection.execute(select(main.TransferQueueItem.id, main.TransferQueueItem.priority_details_json,
            main.TransferQueueItem.decision_reason).order_by(main.TransferQueueItem.id.desc())).mappings())
    expected = transfer_failure_groups(rows)
    actual = [{key: item[key] for key in ('evidence', 'objects', 'sample_queue_item_ids')} for item in result['items']]
    assert actual == expected and result['sample_size'] == 2 and result['group_count'] == 1
    assert result['next_before'] is None and all(item['complete'] for item in result['items'])
    assert any(value['failure_group_processed'] for value in values)
    assert 'wave-report' in rm.panels.READERS and 'wave-report' not in rm.panels.FAMILIES


def test_pinned_generation_survives_new_failure_body_and_original_deletion(model):
    job = until_frozen(model)
    with model.begin() as connection:
        connection.execute(delete(main.TransferQueueItem).where(main.TransferQueueItem.id == 1))
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 2).values(
            priority_details_json='{"last_transfer_error":{"message":"new failure"}}'))
    # Direct admitted one-step advances make the intermediate, coherent old
    # point observable before the queued replacement gets a chance to publish.
    with model.begin() as connection:
        assert rm._lock(connection)
        deadline = time.monotonic()+30
        connection.info['console_projection_budget'] = (connection.get_transaction(), deadline)
        current = rm.state(connection)
        assert groups.advance(connection, current, rm.now(), 2, deadline=deadline) <= 2
    pinned = read(model)
    assert pinned['generation'] == job['generation'] and pinned['sample_size'] == 2
    assert pinned['items'][0]['evidence'] == {'message': 'failed', 'extra': 1}
    assert pinned['items'][0]['objects'] == 2
    finish(model)
    latest = read(model)
    assert latest['generation'] != pinned['generation'] and latest['sample_size'] == 1
    assert latest['items'][0]['evidence'] == {'message': 'new failure'}
    with pytest.raises(rm.ProjectionUnavailable):
        read(model, generation=pinned['generation'])


def test_numeric_equal_event_requests_a_new_group_point(model):
    finish(model)
    before = read(model)
    with model.begin() as connection:
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1).values(
            priority_details_json='{"last_transfer_error":{"message":"changed only Text"}}'))
    finish(model)
    after = read(model)
    assert after['generation'] != before['generation'] and after['group_count'] == 2
    assert [item['evidence']['message'] for item in after['items']] == ['failed', 'changed only Text']


def test_priority_and_status_only_changes_do_not_rebuild_failure_groups(model):
    finish(model)
    # The initial pre-v61 ledger had already received the opaque revision in
    # this fresh fixture; changing scheduling fields must not invalidate it.
    before = read(model)
    with model.begin() as connection:
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1).values(priority_score=99))
        connection.execute(update(main.Wave).where(main.Wave.id == 1).values(status='TRANSFER_DRAINING'))
    settle(model); finish(model)
    assert read(model)['generation'] == before['generation']


def test_reenable_reenrolls_changes_made_while_report_producer_was_off(model):
    finish(model)
    before = read(model)
    rm.report_vectors.configure_producer(model, enabled=False)
    with model.begin() as connection:
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1).values(
            priority_details_json='{"last_transfer_error":{"message":"changed while disabled"}}'))
    settle(model)
    with pytest.raises(rm.ProjectionUnavailable):
        read(model)
    rm.report_vectors.configure_producer(model, enabled=True)
    with model.connect() as connection:
        assert groups.pending(connection, rm.state(connection))
    finish(model)
    assert read(model)['generation'] != before['generation']
    assert read(model)['group_count'] == 2


def test_reenable_also_reclaims_wave_deleted_while_producer_was_off(model):
    finish(model)
    rm.report_vectors.configure_producer(model, enabled=False)
    with model.begin() as connection:
        connection.execute(delete(main.TransferQueueItem).where(main.TransferQueueItem.wave_id == 1))
        connection.execute(delete(main.ObjectRecord).where(main.ObjectRecord.wave_id == 1))
        connection.execute(delete(main.Wave).where(main.Wave.id == 1))
    settle(model)
    rm.report_vectors.configure_producer(model, enabled=True)
    finish(model)
    with model.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(groups.heads).where(groups.heads.c.wave_id == 1)) == 0
        assert connection.scalar(select(func.count()).select_from(groups.groups)) == 0
        assert connection.scalar(select(func.count()).select_from(artifacts.documents)) == 2


def test_readonly_pages_never_touch_original_failure_text_or_write(model):
    finish(model)
    statements = []
    def record(_c, _cu, sql, *_a):
        statements.append(' '.join(sql.lower().split()))
    event.listen(model, 'before_cursor_execute', record)
    try:
        with model.begin() as connection:
            if connection.dialect.name == 'postgresql':
                connection.execute(text('SET TRANSACTION READ ONLY'))
            result = groups.page(connection, rm.state(connection), 1)
            assert result['items']
    finally:
        event.remove(model, 'before_cursor_execute', record)
    assert not any('transfer_queue_items' in sql for sql in statements)
    assert not any(sql.startswith(('insert ', 'update ', 'delete ')) for sql in statements)
    assert all('substr(' in sql for sql in statements if ' from console_failure_documents ' in sql)


def test_large_input_keeps_last_good_and_points_to_explicit_admission(model):
    finish(model)
    before = read(model)
    with model.begin() as connection:
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1).values(
            priority_details_json=json.dumps({'last_transfer_error': {'message': 'large'*20000}})))
    statements = []
    def record(_c, _cu, sql, *_a):
        statements.append(' '.join(sql.lower().split()))
    event.listen(model, 'before_cursor_execute', record)
    try:
        for _ in range(12):
            rm.consume(model, batch_size=40, budget_seconds=30)
    finally:
        event.remove(model, 'before_cursor_execute', record)
    assert read(model)['generation'] == before['generation']
    with model.begin() as connection:
        job = connection.execute(select(groups.jobs).where(groups.jobs.c.wave_id == 1)).mappings().one()
        assert job['failures'] and job['blocked_item_id'] == 1 and job['retry_at']
        assert job['error_code'] == 'ADMISSION_REQUIRED'
    assert not any(sql.startswith('select transfer_queue_items.priority_details_json,') for sql in statements)
    assert artifacts.normalize(model, 1, max_bytes=200000, budget_seconds=30)['state'] == 'NORMALIZED'
    with model.begin() as connection:
        connection.execute(update(groups.jobs).values(retry_at=rm.now()-timedelta(seconds=1)))
    finish(model)
    result = read(model)
    large = next(item for item in result['items'] if not item['complete'])
    assert large['details'] and large['evidence']['message'] == ('large'*20000)[:1024]


def test_capture_batch_keeps_earlier_complete_items_when_a_later_item_needs_admission(model):
    add_failures(model, [(3, {'message': 'small first'})])
    with model.begin() as connection:
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 2).values(
            priority_details_json=json.dumps({'last_transfer_error': {'message': 'large'*20000}})))
    for _ in range(40):
        rm.consume(model, batch_size=40, budget_seconds=30)
        with model.connect() as connection:
            job = connection.execute(select(groups.jobs).where(groups.jobs.c.wave_id == 1)).mappings().first()
            if job and job['failures']:
                assert job['blocked_item_id'] == 2 and job['error_code'] == 'ADMISSION_REQUIRED'
                assert connection.scalar(select(func.count()).select_from(artifacts.documents).where(artifacts.documents.c.item_id == 3)) == 1
                assert connection.scalar(select(func.count()).select_from(groups.heads).where(groups.heads.c.wave_id == 1)) == 0
                break
    else:
        pytest.fail('Large item did not preserve the earlier independent capture')
    artifacts.normalize(model, 2, max_bytes=200000, budget_seconds=30)
    retry_due(model); finish(model)
    assert read(model)['sample_size'] == 3
    with model.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(artifacts.documents).where(artifacts.documents.c.item_id == 3)) == 1


def test_rollbacks_publish_neither_partial_groups_nor_new_head(model, monkeypatch):
    finish(model)
    before = read(model)
    with model.begin() as connection:
        current = rm.state(connection)
        groups.request(connection, current, 1, rm.now())
    until_frozen(model)
    original = groups._publish
    def fail(*args, **kwargs):
        original(*args, **kwargs)
        raise RuntimeError('injected atomic publish failure')
    monkeypatch.setattr(groups, '_publish', fail)
    rm.consume(model, batch_size=40, budget_seconds=30)
    assert read(model)['generation'] == before['generation']
    with model.begin() as connection:
        job = connection.execute(select(groups.jobs).where(groups.jobs.c.wave_id == 1)).mappings().one()
        assert job['cursor_id'] == 0 and job['failures'] == 1
        assert connection.scalar(select(func.count()).select_from(groups.groups).where(
            groups.groups.c.generation == job['generation'])) == 0
        connection.execute(update(groups.jobs).values(retry_at=None))
    monkeypatch.setattr(groups, '_publish', original)
    finish(model)
    assert read(model)['generation'] != before['generation']


def test_missing_and_stale_pages_do_not_create_work(model):
    with model.connect() as connection:
        before = connection.scalar(select(func.count()).select_from(groups.jobs))
        with pytest.raises(rm.ProjectionUnavailable):
            groups.page(connection, rm.state(connection), 1)
        assert connection.scalar(select(func.count()).select_from(groups.jobs)) == before


def test_diagnostics_remain_bounded_metadata_only_with_more_than_twenty_jobs(model):
    with model.begin() as connection:
        current = rm.state(connection)
        for wave in range(1, 35):
            groups.request(connection, current, wave, rm.now())
    statements = []
    def record(_c, _cu, sql, *_a):
        statements.append(' '.join(sql.lower().split()))
    with model.connect() as connection:
        event.listen(connection, 'before_cursor_execute', record)
        status = rm.status_report(connection)
        event.remove(connection, 'before_cursor_execute', record)
    assert len(status['failure_groups']['jobs']) == 20 and status['failure_groups']['pending']
    assert status['failure_artifacts']['automatic_normalization']
    assert not any('priority_details_json' in sql or 'decision_reason' in sql for sql in statements if sql.startswith('select '))


def test_default_off_report_producer_never_captures_failure_bodies(evidence_model):
    with evidence_model.begin() as connection:
        rm.install(connection)
    rm.start_bootstrap(evidence_model, source_id=1)
    statements = []
    def record(_c, _cu, sql, *_a):
        statements.append(' '.join(sql.lower().split()))
    event.listen(evidence_model, 'before_cursor_execute', record)
    try:
        settle(evidence_model)
        for _ in range(4):
            rm.consume(evidence_model, batch_size=100, budget_seconds=30)
    finally:
        event.remove(evidence_model, 'before_cursor_execute', record)
    with evidence_model.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(artifacts.documents)) == 0
        assert connection.scalar(select(func.count()).select_from(groups.jobs)) == 0
        assert connection.scalar(select(func.count()).select_from(groups.bootstrap)) == 0
    assert not any(sql.startswith('select transfer_queue_items.priority_details_json,') for sql in statements)


def test_identical_previews_do_not_merge_full_evidence_and_all_pages_are_reachable(model):
    add_failures(model, [(identity, {'message': 'identical prefix '*200+str(identity)}) for identity in range(3, 17)])
    settle(model); retry_due(model); finish(model)
    first = read(model)
    assert first['group_count'] == 15 and len(first['items']) == 10 and first['next_before'] is not None
    second = read(model, generation=first['generation'], before=first['next_before'])
    assert len(second['items']) == 5 and second['next_before'] is None
    all_items = first['items']+second['items']
    assert len({item['signature'] for item in all_items}) == 15
    assert all_items[0]['evidence']['message'] == all_items[1]['evidence']['message']
    assert [item['sample_queue_item_ids'][0] for item in all_items] == list(range(16, 1, -1))
    assert all_items[-1]['objects'] == 2


def test_group_representative_and_five_samples_preserve_descending_identity_order(model):
    add_failures(model, [(identity, {'message': 'failed', 'extra': 1}) for identity in range(3, 12)])
    settle(model); retry_due(model); finish(model)
    result = read(model)
    assert result['group_count'] == 1 and result['sample_size'] == 11
    assert result['items'][0]['sample_queue_item_ids'] == [11, 10, 9, 8, 7]
    assert result['items'][0]['objects'] == 11


def test_newest_thousand_sample_is_indexed_metadata_only_not_a_full_wave_scan(model):
    rm.report_vectors.configure_producer(model, enabled=False)
    add_failures(model, [(identity, {'message': 'not normalized'}) for identity in range(3, 1008)])
    for _ in range(50):
        rm.consume(model, batch_size=200, budget_seconds=30)
        with model.connect() as connection:
            current = rm.state(connection)
            if not rm.capture_namespace.pending(connection, current['tenant_id']) and rm.facts.ready(connection, current['tenant_id']):
                break
    statements = []
    def record(_c, _cu, sql, *_a):
        statements.append(' '.join(sql.lower().split()))
    with model.connect() as connection:
        current = rm.state(connection)
        event.listen(connection, 'before_cursor_execute', record)
        ids = groups._sample(connection, current, 1)
        event.remove(connection, 'before_cursor_execute', record)
        assert ids == list(range(1007, 7, -1))
        if connection.dialect.name == 'postgresql':
            connection.execute(text('ANALYZE transfer_queue_items'))
            plan = str(connection.execute(text("EXPLAIN (FORMAT JSON) SELECT id FROM transfer_queue_items "
                "WHERE wave_id=1 AND state='FAILED' ORDER BY id DESC LIMIT 1000")).scalar_one())
            assert 'ix_transfer_queue_wave_state' in plan or 'transfer_queue_items_pkey' in plan
    assert len(statements) == 2 and all('limit ' in sql for sql in statements)
    assert not any(value in sql for sql in statements for value in ('priority_details_json', 'decision_reason', 'count(', 'group by'))


def test_capture_guard_rejects_candidate_before_original_access(model, monkeypatch):
    with model.begin() as connection:
        current = rm.state(connection)
        connection.execute(groups.bootstrap.insert().values(tenant_id=current['tenant_id'], protocol=groups.VERSION,
            tracking=connection.scalar(select(artifacts.control.c.tracking)), cursor_id=2, done=True))
        groups.request(connection, current, 1, rm.now())
        deadline = time.monotonic()+30
        connection.info['console_projection_budget'] = (connection.get_transaction(), deadline)
        # Isolate the capture branch, not a replacement integration proof.
        monkeypatch.setattr(groups, '_eligible', lambda *_: True)
        monkeypatch.setattr(groups, '_freeze', lambda *_: ('CAPTURE', [2]))
        with context.candidate():
            assert groups.advance(connection, current, rm.now(), 1, deadline=deadline) == 1
        assert connection.scalar(select(func.count()).select_from(artifacts.documents)) == 0
        job = connection.execute(select(groups.jobs).where(groups.jobs.c.wave_id == 1)).mappings().one()
        assert job['failures'] and job['blocked_item_id'] == 2


def test_candidate_sample_waits_for_selected_canonical_events_before_they_are_mirrored(model):
    with model.begin() as connection:
        active = rm.state(connection)
        candidate = dict(active, tenant_id='private-not-yet-mirrored')
        rm.enqueue(connection, active, 'transfer_queue_items', 1)
        with context.candidate():
            assert rm.capture_namespace.input_tenants(candidate) == (candidate['tenant_id'],)
            assert groups._pending(connection, candidate, [1])
            # No global/source quietness gate: unrelated identities don't wait.
            assert not groups._pending(connection, candidate, [999])


def test_corrupt_manifest_preserves_last_good_and_cannot_publish_a_mixed_point(model):
    finish(model)
    before = read(model)
    with model.begin() as connection:
        groups.request(connection, rm.state(connection), 1, rm.now())
    until_frozen(model)
    with model.begin() as connection:
        connection.execute(update(groups.jobs).where(groups.jobs.c.wave_id == 1).values(manifest_json='[]'))
    rm.consume(model, batch_size=40, budget_seconds=30)
    assert read(model)['generation'] == before['generation']
    with model.connect() as connection:
        assert connection.scalar(select(groups.jobs.c.error_code).where(groups.jobs.c.wave_id == 1)) == 'ValueError'
        assert groups.pending(connection, rm.state(connection))


def test_root_capture_skips_a_business_locked_item_instead_of_inverting_inbox_locks(model):
    if model.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL row-lock ordering')
    with model.begin() as writer:
        writer.execute(select(main.TransferQueueItem.id).where(main.TransferQueueItem.id == 1).with_for_update()).one()
        with model.begin() as root:
            assert rm._lock(root)
            deadline = time.monotonic()+30
            root.info['console_projection_budget'] = (root.get_transaction(), deadline)
            root.execute(text("SET LOCAL lock_timeout='100ms'"))
            with pytest.raises(rm.ProjectionUnavailable):
                artifacts.capture_small(root, 1)
            # No aborted transaction/lock timeout: another FAILED item can
            # still be captured while the producer owns the first row.
            assert artifacts.capture_small(root, 2)['state'] == 'NORMALIZED'


def test_root_gc_deletes_only_retired_derived_rows_never_canonical_evidence(model):
    finish(model)
    before = read(model)
    with model.connect() as connection:
        documents = connection.scalar(select(func.count()).select_from(artifacts.documents))
    with model.begin() as connection:
        groups.request(connection, rm.state(connection), 1, rm.now())
    finish(model, 1)
    with model.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(groups.groups).where(
            groups.groups.c.generation == before['generation'])) == 0
        assert connection.scalar(select(func.count()).select_from(artifacts.documents)) == documents


def test_two_entity_budget_does_not_steal_every_other_auxiliary_turn(model, monkeypatch):
    finish(model)
    calls = {'failures': 0, 'archives': 0}
    def serve(name):
        def step(*_args, **_kwargs):
            calls[name] += 1
            return 1
        return step
    monkeypatch.setattr(groups, 'work_pending', lambda *_: True)
    monkeypatch.setattr(groups, 'guarded_advance', serve('failures'))
    monkeypatch.setattr(rm.archive_index, 'work_pending', lambda *_: True)
    monkeypatch.setattr(rm.archive_index, 'guarded_advance', serve('archives'))
    for identity in range(10000, 10048):
        with model.begin() as connection:
            rm.enqueue(connection, rm.state(connection), 'objects', identity)
        value = rm.consume(model, batch_size=2, budget_seconds=30)
        assert value['processed']+value['inventory_processed'] <= 2
    assert calls['failures'] > 0 and calls['archives'] > 0


def test_manifest_strict_order_and_input_validation():
    for raw in ('{}', 'null', '[true]', '[[-1,"'+'a'*32+'","'+'b'*64+'"]]', '['*(groups.MAX_MANIFEST+1)):
        with pytest.raises((ValueError, RecursionError)):
            groups._manifest(raw)
