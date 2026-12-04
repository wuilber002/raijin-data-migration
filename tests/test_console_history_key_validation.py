"""Finite history baseline plus changed-key recovery under ongoing traffic."""

import pytest
from sqlalchemy import MetaData, delete, event, select, text, update

from app import console_batch_validation as proof, console_report_records as records
from app import console_generation_validation as validation, console_generation_rebuild as rebuild
from app import console_read_models as rm
from app import production_migrations as migrations
from test_console_batch_validation import pair, session, isolated_database_advisory_key, advance, finish


def packet(kind='tasks', **values):
    body = {field: 0 if field in records.NUMERIC_FIELDS else None for field in records.FIELDS[kind]}
    if kind == 'tasks': body.update(kind='POLL_RESTORE', state='FAILED', error='literal metadata')
    if kind in records.TEMPORAL: body['started_at'] = rm.now()
    body.update(values)
    return dict(w=1, **records.encode(kind, body))


def seed(value, amount=25):
    with value.engine.begin() as connection:
        for tenant in (value.left, value.right):
            records.sync(connection, tenant, {('tasks', identity): packet() for identity in range(1, amount+1)})
        # Force the finite baseline, not the insert notifications, to prove
        # all rows that existed before initialization.
        connection.execute(delete(proof.dirty))


def test_all_history_keys_are_compared_by_real_pk_without_originals_or_full_bodies(pair):
    seed(pair)
    sql = []
    def record(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(pair.engine, 'before_cursor_execute', record)
    try: finish(pair, size=3)
    finally: event.remove(pair.engine, 'before_cursor_execute', record)
    with pair.engine.connect() as connection:
        row = proof.get(connection, pair.job)
        assert row['phase'] == 'DONE' and row['comparisons'] == 25
        assert (row['history_ceiling_attempt'], row['history_ceiling_key']) == (25, 'tasks')
        assert not proof.pending(connection, pair.job)
    bodies = [statement for statement in sql if ' from console_report_records ' in statement and 'payload_json' in statement]
    assert bodies and all('substr(' in statement and 'entity_id =' in statement for statement in bodies)
    assert not any(word in statement for statement in sql for word in (' from tasks ', ' from objects ', 'count(', 'sum('))


def test_hot_updates_below_frontier_and_inserts_above_ceiling_do_not_restart_baseline(pair):
    seed(pair, 12)
    advance(pair, size=1)
    for turn in range(90):
        with pair.engine.begin() as connection:
            for tenant in (pair.left, pair.right):
                records.sync(connection, tenant, {('tasks', 1): packet(error='changed-'+str(turn)),
                    ('tasks', 1000+turn): packet()})
        advance(pair, size=1)
    with pair.engine.connect() as connection:
        row = proof.get(connection, pair.job)
        assert row['phase'] == 'DONE' and row['history_ceiling_attempt'] == 12
        assert row['comparisons'] > 12
    finish(pair, size=8)
    with pair.engine.connect() as connection:
        assert not proof.pending(connection, pair.job)


def test_mixed_history_kinds_use_kind_then_id_ceiling_not_global_max_id(pair):
    changes = {('tasks', 900): packet(), ('restore_attempts', 2): packet('restore_attempts'),
        ('transfer_lane_segments', 1): packet('transfer_lane_segments'),
        ('transfer_dispatch_batches', 7): packet('transfer_dispatch_batches')}
    with pair.engine.begin() as connection:
        for tenant in (pair.left, pair.right): records.sync(connection, tenant, changes)
        connection.execute(delete(proof.dirty))
    finish(pair, size=1)
    with pair.engine.connect() as connection:
        row = proof.get(connection, pair.job)
        assert row['comparisons'] == 4
        assert (row['history_ceiling_key'], row['history_ceiling_attempt']) == ('transfer_lane_segments', 1)


def test_primary_key_move_invalidates_both_old_and_new_keys_and_unknown_kind_cannot_match(pair):
    seed(pair, 1); finish(pair)
    with pair.engine.begin() as connection:
        connection.execute(update(records.records).where(records.records.c.tenant_id == pair.right).values(entity_id=2))
        assert set(connection.scalars(select(proof.dirty.c.attempt_id))) == {1, 2}
    advance(pair, size=8, turns=4)
    with pair.engine.connect() as connection:
        assert set(connection.scalars(select(proof.dirty.c.error_code))) == {'CONTENT_MISMATCH'}
    with pair.engine.begin() as connection:
        connection.execute(update(records.records).where(records.records.c.tenant_id == pair.left).values(entity_id=2))
    finish(pair)
    with pair.engine.begin() as connection:
        for tenant in (pair.left, pair.right):
            connection.execute(update(records.records).where(records.records.c.tenant_id == tenant).values(entity_type='future-history-kind'))
    advance(pair, size=8, turns=4)
    with pair.engine.connect() as connection:
        assert proof.pending(connection, pair.job)
        assert set(connection.scalars(select(proof.dirty.c.error_code))) == {'ValueError'}


@pytest.mark.parametrize('mutation', ['old-tail', 'move-wave', 'delete', 'index', 'length', 'literal-iso', 'oversized'])
def test_completed_proof_invalidates_and_requires_exact_current_key_equality(pair, mutation):
    seed(pair, 25); finish(pair, size=8)
    with pair.engine.begin() as connection:
        connection.execute(update(validation.control).values(state='READY', seed_phase='DONE', ready_at=rm.now()))
        connection.execute(update(rebuild.jobs).values(state='READY'))
        version = connection.scalar(select(validation.control.c.mutation_version))
        where = ((records.records.c.tenant_id == pair.right) & (records.records.c.entity_type == 'tasks')
            & (records.records.c.entity_id == 2))
        if mutation == 'delete': connection.execute(delete(records.records).where(where))
        elif mutation == 'move-wave': connection.execute(update(records.records).where(where).values(wave_id=2))
        elif mutation == 'index': connection.execute(update(records.records).where(where).values(record_kind='WRONG'))
        elif mutation == 'oversized': connection.execute(update(records.records).where(where).values(payload_json='x'*(records.MAX_PACKET+500)))
        else:
            if mutation == 'length':
                records.sync(connection, pair.left, {('tasks', 2): packet(error='a'*3000)})
                value = packet(error='a'*3001)
            elif mutation == 'literal-iso':
                records.sync(connection, pair.left, {('tasks', 2): packet(error='2026-12-04T00:00:00Z')})
                value = packet(error='2026-12-04T00:00:00+00:00')
            else: value = packet(error='wrong old tail outside the initial preview')
            records.sync(connection, pair.right, {('tasks', 2): value})
        assert proof.pending(connection, pair.job)
        assert rebuild.current(connection)['state'] == 'VALIDATING'
        assert connection.scalar(select(validation.control.c.mutation_version)) > version
        assert connection.scalar(select(validation.control.c.ready_at)) is None
    advance(pair, size=8, turns=5)
    with pair.engine.connect() as connection:
        dirty = list(connection.execute(select(proof.dirty).where(proof.dirty.c.family == 'history')).mappings())
        assert dirty and dirty[0]['error_code'] in {'CONTENT_MISMATCH', 'ProjectionUnavailable'}
    with pair.engine.begin() as connection:
        for tenant in (pair.left, pair.right): records.sync(connection, tenant, {('tasks', 2): packet(error='fixed')})
    finish(pair, size=8)


def test_missing_trigger_gap_marks_reseed_and_finds_old_changed_history(pair):
    seed(pair, 2); finish(pair, size=2)
    with pair.engine.begin() as connection:
        name = 'console_batch_validation_history'
        if connection.dialect.name == 'postgresql': connection.execute(text('DROP TRIGGER '+name+' ON console_report_records'))
        else: connection.execute(text('DROP TRIGGER '+name+'_update'))
        records.sync(connection, pair.right, {('tasks', 1): packet(error='changed inside capture gap')})
        assert not proof.triggers_ready(connection)
        proof.install(connection)
        assert proof.triggers_ready(connection)
        assert proof.get(connection, pair.job)['phase'] == 'RESEED'
    advance(pair, size=2, turns=15)
    with pair.engine.connect() as connection:
        assert proof.pending(connection, pair.job)
        assert connection.scalar(select(proof.dirty.c.error_code)) == 'CONTENT_MISMATCH'


def test_v1_proof_upgrades_only_under_admitted_advance_and_future_policy_is_preserved(pair):
    seed(pair, 2); finish(pair, size=2)
    with pair.engine.begin() as connection:
        connection.execute(update(proof.control).values(policy_version=1, phase='DONE', comparisons=50))
        assert proof.pending(connection, pair.job)
        proof.install(connection)
        assert proof.get(connection, pair.job)['policy_version'] == 1
        assert proof.get(connection, pair.job)['comparisons'] == 50
    finish(pair, size=2)
    with pair.engine.begin() as connection:
        assert proof.get(connection, pair.job)['policy_version'] == proof.VERSION
        assert proof.get(connection, pair.job)['comparisons'] == 52
        connection.execute(update(proof.control).values(policy_version=999))
        before = dict(proof.get(connection, pair.job))
    with pytest.raises(ValueError): advance(pair, size=2)
    with pair.engine.connect() as connection:
        assert dict(proof.get(connection, pair.job)) == before


def test_trigger_gap_does_not_rewrite_unknown_future_proof_checkpoint(pair):
    seed(pair, 1); finish(pair)
    with pair.engine.begin() as connection:
        connection.execute(update(proof.control).values(policy_version=999, phase='FUTURE_PHASE', cursor_attempt=877))
        before = dict(proof.get(connection, pair.job))
        if connection.dialect.name == 'postgresql':
            connection.execute(text('DROP TRIGGER console_batch_validation_history ON console_report_records'))
        else: connection.execute(text('DROP TRIGGER console_batch_validation_history_update'))
        proof.install(connection)
        assert dict(proof.get(connection, pair.job)) == before
        assert proof.triggers_ready(connection)
    with pytest.raises(ValueError): advance(pair, size=1)
    with pair.engine.connect() as connection:
        assert dict(proof.get(connection, pair.job)) == before


def test_history_dirty_pages_keep_the_eight_pair_envelope_and_transactional_ack(pair):
    seed(pair, 20)
    with pair.engine.begin() as connection:
        proof.prepare(connection, pair.job)
        # These pending keys would also be populated by the finite seed.
        proof._enroll(connection, pair.job, 'history', [(identity, 'tasks') for identity in range(1, 21)])
        connection.execute(update(proof.control).values(phase='DONE'))
    sql = []
    def record(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    with pair.engine.connect() as connection:
        before = dict(proof.get(connection, pair.job))
        count_before = list(connection.execute(select(proof.dirty)).mappings())
    with pytest.raises(RuntimeError):
        with pair.engine.begin() as connection:
            event.listen(connection, 'before_cursor_execute', record)
            assert proof.advance(connection, pair.job, 512) == 8
            raise RuntimeError('Crash before acknowledgement commit')
    with pair.engine.connect() as connection:
        assert dict(proof.get(connection, pair.job)) == before
        assert list(connection.execute(select(proof.dirty)).mappings()) == count_before
    assert len([statement for statement in sql if ' from console_report_records ' in statement and 'payload_json' in statement]) == 16
    finish(pair, size=512)


def test_same_upsert_unrelated_namespace_and_rollback_do_not_destroy_proof(pair):
    seed(pair, 1); finish(pair)
    with pair.engine.begin() as connection:
        before = connection.scalar(select(validation.control.c.mutation_version))
        records.sync(connection, pair.left, {('tasks', 1): packet()})
        records.sync(connection, 'unrelated', {('tasks', 1): packet(error='not this pair')})
        assert not proof.pending(connection, pair.job)
        assert connection.scalar(select(validation.control.c.mutation_version)) == before
    with pair.engine.connect() as connection:
        records.sync(connection, pair.left, {('tasks', 1): packet(error='rolled back')})
        assert proof.pending(connection, pair.job)
        connection.rollback()
    with pair.engine.connect() as connection: assert not proof.pending(connection, pair.job)


def test_reports_only_enable_shared_fence_without_requiring_batch_activation(pair):
    from app import console_wave_report_frames as frames
    with pair.engine.begin() as connection:
        assert not proof.configured(connection, pair.job)
        for tenant in (pair.left, pair.right):
            connection.execute(frames.control.insert().values(tenant_id=tenant, protocol=frames.VERSION, enabled=True))
            connection.execute(update(rm.control).where(rm.control.c.tenant_id == tenant).values(
                state='SHADOW', baseline_complete=True, capture_enabled=True))
            for kind in records.KINDS:
                connection.execute(rm.bootstrap.insert().values(tenant_id=tenant, entity_type=kind, cursor_id=0, enumerated=True))
                connection.execute(rm.facts.checkpoint.insert().values(tenant_id=tenant, entity_type=kind, cursor_id=0, done=True))
    with pair.engine.connect() as connection:
        assert proof.configured(connection, pair.job)
        assert proof.fence(connection, pair.job, comparison=False) is None
        assert proof.fence(connection, pair.job) == 'BATCH_COMPARISON_PENDING'
    finish(pair)
    with pair.engine.connect() as connection: assert proof.fence(connection, pair.job) is None


def test_optional_producers_off_do_not_create_unserviced_history_debt_before_proof_request(pair):
    with pair.engine.begin() as connection:
        before = connection.scalar(select(validation.control.c.mutation_version))
        assert not proof.configured(connection, pair.job)
        for tenant in (pair.left, pair.right): records.sync(connection, tenant, {('tasks', 1): packet()})
        assert list(connection.execute(select(proof.dirty))) == []
        assert connection.scalar(select(validation.control.c.mutation_version)) == before
        proof.prepare(connection, pair.job)
        records.sync(connection, pair.right, {('tasks', 1): packet(error='after explicit proof request')})
        assert list(connection.scalars(select(proof.dirty.c.attempt_id))) == [1]
    advance(pair, size=2, turns=12)
    with pair.engine.connect() as connection:
        assert proof.pending(connection, pair.job)
        assert connection.scalar(select(proof.dirty.c.error_code)) == 'CONTENT_MISMATCH'


def test_schema63_adds_only_metadata_and_defers_old_proof_reseed_work_to_root(pair):
    seed(pair, 2); finish(pair, size=2)
    with pair.engine.begin() as connection:
        connection.execute(update(proof.control).values(policy_version=1, phase='DONE', comparisons=17))
        for column in ('history_ceiling_attempt', 'history_ceiling_key'):
            connection.execute(text('ALTER TABLE console_batch_validation_control DROP COLUMN '+column))
        if connection.dialect.name == 'postgresql':
            connection.execute(text('DROP TRIGGER console_batch_validation_history ON console_report_records'))
        else:
            for operation in ('insert', 'update', 'delete'):
                connection.execute(text('DROP TRIGGER console_batch_validation_history_'+operation))
        connection.execute(text('CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY, '
            'applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, description TEXT NOT NULL, checksum VARCHAR(64))'))
        for version in range(1, 63):
            description = migrations.MIGRATION_DESCRIPTIONS[version]
            connection.execute(text('INSERT INTO raijin_schema_revisions(version,description,checksum) VALUES(:v,:d,:c)'),
                dict(v=version, d=description, c=migrations.migration_checksum(version, description)))
        records.sync(connection, pair.right, {('tasks', 1): packet(error='changed before metadata upgrade')})
    sql = []
    def record(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(pair.engine, 'before_cursor_execute', record)
    try:
        assert migrations.migrate(pair.engine, MetaData()) == migrations.PRODUCTION_SCHEMA_VERSION
        assert migrations.migrate(pair.engine, MetaData()) == migrations.PRODUCTION_SCHEMA_VERSION
    finally: event.remove(pair.engine, 'before_cursor_execute', record)
    assert not any(' from '+table+' ' in statement for statement in sql for table in (
        'objects', 'tasks', 'console_report_records', 'restore_object_results'))
    with pair.engine.connect() as connection:
        row = proof.get(connection, pair.job)
        assert row['policy_version'] == 1 and row['phase'] == 'RESEED' and row['comparisons'] == 17
        assert row['history_ceiling_attempt'] == 0 and row['history_ceiling_key'] == ''
        assert proof.triggers_ready(connection) and proof.pending(connection, pair.job)
    advance(pair, size=2, turns=15)
    with pair.engine.connect() as connection:
        assert proof.get(connection, pair.job)['policy_version'] == proof.VERSION
        assert proof.pending(connection, pair.job)
        assert connection.scalar(select(proof.dirty.c.error_code)) == 'CONTENT_MISMATCH'


def test_real_root_rebuild_and_cutover_include_history_proof_and_keep_capture(session):
    from app import main, console_generation_cutover as cutover
    from test_console_batch_activation import production, enable
    value = production(session)
    enable(value)
    with value.engine.begin() as connection:
        connection.execute(main.Task.__table__.insert().values(id=100, wave_id=1, kind='POLL_RESTORE', state='READY', error='before rebuild'))
    for _ in range(150):
        rm.consume(value.engine, batch_size=40, budget_seconds=30)
        with value.engine.connect() as connection:
            current = rm.state(connection)
            if (current['baseline_complete'] and not rm.capture_namespace.pending(connection, current['tenant_id'])
                    and not rm.batch_driver.pending(connection, current) and rm.transfer_evidence.ready(connection, current)):
                break
    else: pytest.fail('Actual Root did not apply initial report history')
    job = rebuild.request(value.engine)
    observed = []
    def record(_c, _cu, statement, *_a):
        sql = ' '.join(statement.lower().split())
        if 'from console_report_records' in sql and 'record_kind' in sql and 'payload_json' in sql: observed.append(sql)
    event.listen(value.engine, 'before_cursor_execute', record)
    try:
        for _ in range(240):
            step = rm.consume(value.engine, batch_size=40, budget_seconds=30)
            assert step['processed']+step['inventory_processed'] <= 40
            with value.engine.connect() as connection:
                if rebuild.current(connection)['state'] == 'READY': break
        else:
            with value.engine.connect() as connection: pytest.fail(str(rebuild.diagnostics(connection)))
    finally: event.remove(value.engine, 'before_cursor_execute', record)
    with value.engine.connect() as connection:
        assert not proof.pending(connection, job) and proof.fence(connection, job) is None
        assert proof._value(connection, job['active_tenant'], 'history', 100, 'tasks') == proof._value(
            connection, job['candidate_tenant'], 'history', 100, 'tasks')
    assert observed and all('substr(' in sql for sql in observed)
    assert cutover.promote(value.engine, job['execution_id'], grace_seconds=60)['state'] == 'COLLECTING'
    with value.engine.begin() as connection:
        connection.execute(update(main.Task).where(main.Task.id == 100).values(error='after cutover'))
    for _ in range(100):
        rm.consume(value.engine, batch_size=40, budget_seconds=30)
        with value.engine.connect() as connection:
            current = rm.state(connection)
            body = proof._value(connection, current['tenant_id'], 'history', 100, 'tasks')
            if body and body['error'] == 'after cutover':
                assert current['tenant_id'] == job['candidate_tenant']
                return
    pytest.fail('Promoted namespace did not receive updated report metadata')


@pytest.mark.parametrize('session', ['postgres'], indirect=True)
def test_natural_history_plans_seek_pk_prefixes_without_enumerating_other_namespaces(pair):
    with pair.engine.begin() as connection:
        connection.execute(update(rebuild.jobs).values(state='DISABLED'))
        changes = {('tasks', identity): packet() for identity in range(1, 5001)}
        for tenant in (pair.left, pair.right, 'unrelated-namespace'):
            records.sync(connection, tenant, changes)
        connection.execute(text('ANALYZE console_report_records'))
        connection.execute(update(rebuild.jobs).values(state='BUILDING'))
        proof.prepare(connection, pair.job)
        connection.execute(update(proof.control).values(phase='history', cursor_attempt=0, cursor_key=''))
    queries = []
    def record(_c, _cu, sql, parameters, *_a):
        if sql.lower().lstrip().startswith('select ') and 'from console_report_records' in sql.lower():
            queries.append((sql, parameters))
    with pair.engine.connect() as connection:
        connection.begin()
        event.listen(connection, 'before_cursor_execute', record)
        try:
            proof._seed(connection, pair.job, proof.get(connection, pair.job), 3)
            proof._value(connection, pair.left, 'history', 4999, 'tasks')
        finally:
            event.remove(connection, 'before_cursor_execute', record)
            connection.rollback()
    assert len(queries) == 2
    def nodes(node):
        yield node
        for child in node.get('Plans', []): yield from nodes(child)
    with pair.engine.begin() as connection:
        connection.execute(text('SET TRANSACTION READ ONLY'))
        for sql, parameters in queries:
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql, parameters).scalar()[0]['Plan']
            scans = [node for node in nodes(plan) if node.get('Relation Name') == 'console_report_records']
            assert scans
            assert all(node['Node Type'] in {'Index Scan', 'Index Only Scan'} and node['Actual Rows'] <= 3
                and node.get('Rows Removed by Filter', 0) == 0 for node in scans)
            assert plan.get('Shared Hit Blocks', 0)+plan.get('Shared Read Blocks', 0) < 180


@pytest.mark.parametrize('session', ['postgres'], indirect=True)
def test_concurrent_history_change_is_not_lost_between_exact_comparison_and_ack(pair):
    from concurrent.futures import ThreadPoolExecutor
    from queue import Queue
    from time import monotonic, sleep
    seed(pair, 1); finish(pair)
    with pair.engine.begin() as connection:
        for tenant in (pair.left, pair.right): records.sync(connection, tenant, {('tasks', 1): packet(error='base')})
    pids, pending = Queue(), []
    def producer():
        with pair.engine.begin() as connection:
            pids.put(connection.scalar(text('SELECT pg_backend_pid()')))
            records.sync(connection, pair.right, {('tasks', 1): packet(error='concurrent correction')})
    with ThreadPoolExecutor(max_workers=1) as pool:
        with pair.engine.begin() as connection:
            def before_ack(_c, _cu, sql, *_a):
                if not pending and sql.lower().startswith('delete from console_batch_validation_dirty'):
                    pending.append(pool.submit(producer))
                    pid, deadline = pids.get(timeout=5), monotonic()+5
                    while monotonic() < deadline:
                        state = connection.scalar(text('SELECT wait_event_type FROM pg_stat_activity WHERE pid=:pid'), dict(pid=pid))
                        if state == 'Lock': return
                        connection.execute(text('SELECT pg_stat_clear_snapshot()')); sleep(.01)
                    pytest.fail('Concurrent derived correction did not reach the held dirty-key lock')
            event.listen(connection, 'before_cursor_execute', before_ack)
            try: assert proof.advance(connection, pair.job, 2) == 1
            finally: event.remove(connection, 'before_cursor_execute', before_ack)
        assert len(pending) == 1
        pending[0].result(timeout=5)
    with pair.engine.connect() as connection:
        assert proof.pending(connection, pair.job)
        assert list(connection.scalars(select(proof.dirty.c.attempt_id))) == [1]
    advance(pair, size=2, turns=2)
    with pair.engine.connect() as connection:
        assert connection.scalar(select(proof.dirty.c.error_code)) == 'CONTENT_MISMATCH'
