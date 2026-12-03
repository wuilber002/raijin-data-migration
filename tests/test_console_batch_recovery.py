"""Private owner recovery; no Root activation, cloud, or public report reader."""

import time

import pytest
from sqlalchemy import delete, event, insert, select, text, update

from app import main, console_batch_capture as capture, console_batch_recovery as recovery
from app import console_batch_reasons as reasons
from app import console_read_models as rm
from app import console_generation_context as context, console_read_scope as scopes
from test_console_batch_capture import packet, prepare
from test_restored_transfer_priority import session


def model(session, *, scoped=True, project_scope=False):
    value = prepare(session, scoped=scoped, project_scope=project_scope)
    with value.engine.begin() as connection:
        # Production will require separately approved EXPAND indexes. No tick
        # or private primitive builds them implicitly.
        connection.execute(text('CREATE INDEX batch_test_result_owner ON restore_object_results(attempt_id,id)'))
        connection.execute(text('CREATE INDEX batch_test_attempt_owner ON restore_attempts(wave_id,id)'))
        connection.execute(text('CREATE INDEX batch_test_wave_owner ON waves(source_id,id)'))
        recovery.validate_indexes(connection)
        recovery.metadata.create_all(connection)
        reasons.metadata.create_all(connection)
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(state='BUILDING'))
        value.current = rm.state(connection)
        connection.execute(delete(rm.changes))
    return value


def reference(attempt=1, wave=None, source=None):
    return dict(attempt_id=attempt, wave_id=wave or attempt, source_id=source or wave or attempt)


def results(connection, tenant):
    return list(connection.scalars(select(rm.changes.c.entity_id).where(
        rm.changes.c.tenant_id == tenant, rm.changes.c.entity_type == capture.RESULTS).order_by(rm.changes.c.entity_id)))


def tick(value, *, limit=2):
    with value.engine.begin() as connection:
        return recovery.advance(connection, value.current, rm.now(), limit, deadline=time.monotonic()+30)


def finish(value, *, limit=2):
    used = []
    for _ in range(100):
        amount = tick(value, limit=limit)
        if not amount:
            return used
        assert 1 <= amount <= limit
        used.append(amount)
    raise AssertionError('Batch owner recovery did not finish')


def test_private_recovery_metadata_is_installed_but_not_activated_by_root(session):
    engine = session.get_bind()
    with engine.begin() as connection:
        rm.install(connection)
        names = set(rm.inspect(connection).get_table_names())
        assert {recovery.jobs.name, recovery.references.name, recovery.bootstrap.name, reasons.groups.name} <= names
        for table in (*recovery.metadata.tables.values(), reasons.groups):
            assert connection.execute(select(table).limit(1)).first() is None
        assert capture.RESULTS not in rm.ENTITY_TABLES


def test_missing_composite_domain_index_is_rejected_not_created(session):
    value = prepare(session)
    with value.engine.begin() as connection:
        with pytest.raises(ValueError, match='owner/ID index'):
            recovery.validate_indexes(connection)
        assert not any(index['column_names'] == ['attempt_id', 'id'] for index in rm.inspect(connection)
                       .get_indexes('restore_object_results'))


@pytest.mark.parametrize('details', [dict(include_columns=['id']),
    dict(dialect_options={'postgresql_where': 'id>100'}),
    dict(dialect_options={'sqlite_where': 'id>100'}),
    dict(dialect_options={'postgresql_using': 'brin'})])
def test_owner_seek_does_not_accept_partial_included_or_unordered_index(details):
    assert not recovery._complete_index(dict(column_names=['attempt_id', 'id'], **details), ['attempt_id', 'id'])
    assert recovery._complete_index(dict(column_names=['attempt_id', 'id']), ['attempt_id', 'id'])


def test_scoped_outside_hint_has_no_raw_result_read_or_job(session):
    value = model(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [packet(i, 2) for i in range(100, 3100)])
        connection.execute(delete(rm.changes))
    statements = []
    def record(_c, _cu, sql, *_a):
        statements.append(sql.lower())
    event.listen(value.engine, 'before_cursor_execute', record)
    try:
        with value.engine.begin() as connection:
            assert recovery.request(connection, value.current, 'attempt', 2, rm.now()) == 0
            assert recovery.request(connection, value.current, 'wave', 2, rm.now()) == 0
            assert not recovery.has_jobs(connection, value.current)
    finally:
        event.remove(value.engine, 'before_cursor_execute', record)
    assert not any(' from restore_object_results' in ' '.join(sql.split()) for sql in statements)


def test_raw_and_applied_passes_recover_insert_delete_and_reparent(session):
    value = model(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [packet(i) for i in (100, 101, 102)])
        # 99 has been deleted; 102 is still raw but moved outside this attempt.
        recovery.replace_references(connection, value.current, [99, 100, 102],
            {i: reference() for i in (99, 100, 102)})
        connection.execute(update(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 102).values(attempt_id=2))
        connection.execute(delete(rm.changes))
        recovery.request(connection, value.current, 'attempt', 1, rm.now())
    assert finish(value) == [2, 2, 1]
    with value.engine.connect() as connection:
        assert results(connection, value.tenant) == [99, 100, 101, 102]
        assert not recovery.has_jobs(connection, value.current)


def test_outside_parent_with_applied_evidence_never_enumerates_outside_raw_rows(session):
    value = model(session)
    with value.engine.begin() as connection:
        recovery.replace_references(connection, value.current, [99], {99: reference()})
        connection.execute(update(main.Wave).where(main.Wave.id == 1).values(source_id=2))
        connection.execute(insert(main.RestoreObjectResult), [packet(i) for i in range(100, 3100)])
        connection.execute(delete(rm.changes))
        recovery.request(connection, value.current, 'attempt', 1, rm.now())
    statements = []
    def record(_c, _cu, sql, *_a):
        statements.append(sql.lower())
    event.listen(value.engine, 'before_cursor_execute', record)
    try:
        assert finish(value) == [1]
    finally:
        event.remove(value.engine, 'before_cursor_execute', record)
    assert not any(' from restore_object_results' in ' '.join(sql.split()) for sql in statements)
    with value.engine.connect() as connection:
        assert results(connection, value.tenant) == [99]


def test_wave_job_discovers_attempts_and_deleted_applied_members(session):
    value = model(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreAttempt), [dict(id=i, wave_id=1, aws_region='us-east-1') for i in (3, 4)])
        connection.execute(insert(main.RestoreObjectResult),
            [packet(100), dict(packet(103, 3), object_id=1), dict(packet(104, 4), object_id=1)])
        recovery.replace_references(connection, value.current, [99], {99: reference(attempt=9, wave=1)})
        connection.execute(delete(rm.changes))
        recovery.request(connection, value.current, 'wave', 1, rm.now())
    finish(value, limit=1)
    with value.engine.connect() as connection:
        assert results(connection, value.tenant) == [99, 100, 103, 104]


@pytest.mark.parametrize('kind', ['attempt', 'wave'])
def test_deleted_parent_is_reconciled_from_derived_references(session, kind):
    value = model(session)
    with value.engine.begin() as connection:
        recovery.replace_references(connection, value.current, [99], {99: reference(attempt=9, wave=9, source=1)})
        assert recovery.request(connection, value.current, kind, 9, rm.now()) == 1
    finish(value, limit=1)
    with value.engine.connect() as connection:
        assert results(connection, value.tenant) == [99]


def test_repeated_hints_do_not_reset_cursor_and_bounded_ceiling_reaches_deletion_pass(session):
    value = model(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [packet(i) for i in (100, 200, 300)])
        recovery.replace_references(connection, value.current, [99], {99: reference()})
        connection.execute(delete(rm.changes))
        recovery.request(connection, value.current, 'attempt', 1, rm.now())
    assert tick(value, limit=1) == 1
    for identity in (400, 500):
        with value.engine.begin() as connection:
            connection.execute(insert(main.RestoreObjectResult), packet(identity))
            # Remove direct capture to exercise the durable coarse hint path.
            connection.execute(delete(rm.changes).where(rm.changes.c.entity_id == identity))
            recovery.request(connection, value.current, 'attempt', 1, rm.now())
        assert tick(value, limit=1) == 1
    with value.engine.connect() as connection:
        row = connection.execute(select(recovery.jobs)).mappings().one()
        assert row['phase'] == 'derived' and row['processing_version'] == 1 and row['requested_version'] == 3
    assert tick(value, limit=1) == 1
    with value.engine.connect() as connection:
        assert 99 in results(connection, value.tenant)
        row = connection.execute(select(recovery.jobs)).mappings().one()
        assert row['phase'] == 'domain' and row['processing_version'] == 3
    finish(value, limit=1)
    with value.engine.connect() as connection:
        assert results(connection, value.tenant) == [99, 100, 200, 300, 400, 500]


def test_rollback_does_not_lose_cursor_or_emitted_work_and_committed_resume_needs_no_memory(session):
    value = model(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [packet(i) for i in (100, 200, 300)])
        connection.execute(delete(rm.changes))
        recovery.request(connection, value.current, 'attempt', 1, rm.now())
    with value.engine.connect() as connection:
        transaction = connection.begin()
        assert recovery.advance(connection, value.current, rm.now(), 1, deadline=time.monotonic()+30) == 1
        assert results(connection, value.tenant) == [100]
        transaction.rollback()
        assert results(connection, value.tenant) == []
        assert connection.scalar(select(recovery.jobs.c.cursor_id)) == 0
    assert tick(value, limit=1) == 1
    finish(value, limit=1)
    with value.engine.connect() as connection:
        assert results(connection, value.tenant) == [100, 200, 300]


def test_jobs_rotate_and_zero_or_expired_budget_does_not_change_checkpoint(session, monkeypatch):
    value = model(session, scoped=False)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [packet(100), packet(101), packet(200, 2)])
        connection.execute(delete(rm.changes))
        for identity in (1, 2):
            recovery.request(connection, value.current, 'attempt', identity, rm.now())
        assert recovery.advance(connection, value.current, rm.now(), 0, deadline=time.monotonic()+30) == 0
        assert recovery.advance(connection, value.current, rm.now(), 1, deadline=0) == 0
        assert set(connection.scalars(select(recovery.jobs.c.cursor_id))) == {0}
    assert tick(value, limit=1) == 1
    assert tick(value, limit=1) == 1
    with value.engine.connect() as connection:
        assert results(connection, value.tenant) == [100, 200]


def test_wave_page_stops_on_deadline_without_skipping_unrequested_attempts(session, monkeypatch):
    value = model(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreAttempt), [dict(id=i, wave_id=1, aws_region='us-east-1') for i in (3, 4)])
        recovery.request(connection, value.current, 'wave', 1, rm.now())
        clocks = iter((0, 0, 100))
        monkeypatch.setattr(recovery.time, 'monotonic', lambda: next(clocks, 100))
        assert recovery.advance(connection, value.current, rm.now(), 3, deadline=50) == 1
        row = connection.execute(select(recovery.jobs).where(recovery.jobs.c.owner_type == 'wave')).mappings().one()
        assert row['cursor_id'] == 1 and row['phase'] == 'domain'
        assert list(connection.scalars(select(recovery.jobs.c.owner_id).where(recovery.jobs.c.owner_type == 'attempt'))) == [1]


def test_reference_replacement_is_idempotent_bounded_and_namespace_guarded(session):
    value = model(session)
    with value.engine.begin() as connection:
        for _ in range(2):
            recovery.replace_references(connection, value.current, [99, 100], {99: reference()})
        assert connection.execute(select(recovery.references)).mappings().one()['result_id'] == 99
        for identities, packets in (([99], {100: reference()}), ([99, 99], {}), (list(range(1, 515)), {}),
                ([99], {99: reference(source=2)}), ([True], {})):
            with pytest.raises(ValueError):
                recovery.replace_references(connection, value.current, identities, packets)
        with pytest.raises(ValueError, match='namespace'):
            recovery.request(connection, dict(value.current, tenant_id='other'), 'attempt', 1, rm.now())
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(state='SUSPENDED'))
        with pytest.raises(ValueError, match='namespace'):
            recovery.request(connection, value.current, 'attempt', 1, rm.now())


def test_candidate_jobs_references_and_emitted_work_never_modify_active_namespace(session):
    value = model(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [packet(100), packet(200, 2)])
        connection.execute(delete(rm.changes))
        recovery.replace_references(connection, value.current, [100], {100: reference()})
        recovery.request(connection, value.current, 'attempt', 1, rm.now())
        connection.execute(insert(rm.control).values(**dict(value.current, id=2, tenant_id='private-candidate')))
        with context.candidate():
            scopes.configure(connection, 'private-candidate', source_id=2)
            candidate = rm.state(connection)
            with pytest.raises(ValueError, match='namespace'):
                recovery.request(connection, value.current, 'attempt', 1, rm.now())
            recovery.replace_references(connection, candidate, [200], {200: reference(2)})
            assert recovery.request(connection, candidate, 'attempt', 1, rm.now()) == 0
            recovery.request(connection, candidate, 'attempt', 2, rm.now())
            assert recovery.advance(connection, candidate, rm.now(), 1, deadline=time.monotonic()+30) == 1
        assert connection.scalar(select(recovery.jobs.c.cursor_id).where(recovery.jobs.c.tenant_id == value.tenant)) == 0
        assert results(connection, value.tenant) == []
        assert results(connection, 'private-candidate') == [200]
        assert set(connection.execute(select(recovery.references.c.tenant_id, recovery.references.c.result_id))) == {
            (value.tenant, 100), ('private-candidate', 200)}


def settle_private_references(value):
    """Test adapter only: prove recovery identities, not Root report semantics."""
    table, attempt, wave = main.RestoreObjectResult.__table__, main.RestoreAttempt.__table__, main.Wave.__table__
    for _ in range(100):
        with value.engine.begin() as connection:
            changes = list(connection.execute(select(rm.changes).where(rm.changes.c.tenant_id == value.tenant,
                rm.changes.c.entity_type.in_((capture.RESULTS, capture.ATTEMPT_HINT, capture.WAVE_HINT)))
                .order_by(rm.changes.c.entity_type, rm.changes.c.entity_id).limit(2)).mappings())
            for change in changes:
                kind, identity = change['entity_type'], change['entity_id']
                if kind == capture.RESULTS:
                    row = connection.execute(select(table.c.attempt_id, attempt.c.wave_id, wave.c.source_id)
                        .select_from(table.join(attempt, attempt.c.id == table.c.attempt_id).join(wave, wave.c.id == attempt.c.wave_id))
                        .where(table.c.id == identity)).mappings().first()
                    packet_value = dict(row) if row and scopes.source_allowed(connection, row['source_id']) else None
                    recovery.replace_references(connection, value.current, [identity],
                        {identity: packet_value} if packet_value else {})
                else:
                    recovery.request(connection, value.current, 'attempt' if kind == capture.ATTEMPT_HINT else 'wave', identity, rm.now())
                connection.execute(delete(rm.changes).where(rm.changes.c.tenant_id == value.tenant,
                    rm.changes.c.entity_type == kind, rm.changes.c.entity_id == identity))
            worked = recovery.advance(connection, value.current, rm.now(), 2, deadline=time.monotonic()+30)
            if not changes and not worked:
                return
    raise AssertionError('Private reference replay did not settle')


@pytest.mark.parametrize('mutation', ['insert', 'delete'])
def test_late_old_snapshot_hint_repairs_already_finished_owner_frontier(session, mutation):
    if session.get_bind().dialect.name != 'postgresql':
        pytest.skip('PostgreSQL late old-snapshot producer invariant')
    value = model(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), packet(1000, 2))
        if mutation == 'delete':
            connection.execute(insert(main.RestoreObjectResult), packet(100, 2))
        connection.execute(delete(rm.changes))
    with value.engine.connect().execution_options(isolation_level='REPEATABLE READ') as writer:
        transaction = writer.begin()
        assert writer.scalar(select(main.Wave.source_id).where(main.Wave.id == 2)) == 2
        with value.engine.begin() as connection:
            connection.execute(update(main.Wave).where(main.Wave.id == 2).values(source_id=1))
            recovery.request(connection, value.current, 'attempt', 2, rm.now())
        settle_private_references(value)
        with value.engine.connect() as connection:
            assert not recovery.has_jobs(connection, value.current)
            assert list(connection.scalars(select(recovery.references.c.result_id).order_by(recovery.references.c.result_id))) == (
                [100, 1000] if mutation == 'delete' else [1000])
        if mutation == 'insert':
            writer.execute(insert(main.RestoreObjectResult), packet(100, 2))
        else:
            writer.execute(delete(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 100))
        transaction.commit()
    with value.engine.connect() as connection:
        assert connection.execute(select(rm.changes.c.entity_type, rm.changes.c.entity_id).where(
            rm.changes.c.entity_type == capture.ATTEMPT_HINT)).all() == [(capture.ATTEMPT_HINT, 2)]
    settle_private_references(value)
    with value.engine.connect() as connection:
        assert list(connection.scalars(select(recovery.references.c.result_id).order_by(recovery.references.c.result_id))) == (
            [1000] if mutation == 'delete' else [100, 1000])


@pytest.mark.parametrize('scoped', [True, False])
def test_bootstrap_traverses_only_wave_metadata_and_retains_checkpoint(session, scoped):
    value = model(session, scoped=scoped)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [packet(i, 2) for i in range(100, 3100)])
        connection.execute(delete(rm.changes))
    statements = []
    def record(_c, _cu, sql, *_a):
        statements.append(sql.lower())
    event.listen(value.engine, 'before_cursor_execute', record)
    try:
        with value.engine.begin() as connection:
            recovery.prepare_bootstrap(connection, value.current)
            assert recovery.advance_bootstrap(connection, value.current, rm.now(), 1, deadline=0) == 0
            assert recovery.advance_bootstrap(connection, value.current, rm.now(), 1, deadline=time.monotonic()+30) == 1
        with value.engine.begin() as connection:
            before = dict(connection.execute(select(recovery.bootstrap)).mappings().one())
            recovery.prepare_bootstrap(connection, value.current)
            assert dict(connection.execute(select(recovery.bootstrap)).mappings().one()) == before
            if not scoped:
                assert recovery.advance_bootstrap(connection, value.current, rm.now(), 1, deadline=time.monotonic()+30) == 1
            assert recovery.advance_bootstrap(connection, value.current, rm.now(), 1, deadline=time.monotonic()+30) == 0
            assert connection.scalar(select(recovery.bootstrap.c.enumerated)) is True
            assert list(connection.scalars(select(recovery.jobs.c.owner_id).order_by(recovery.jobs.c.owner_id))) == ([1] if scoped else [1, 2])
            assert recovery.has_jobs(connection, value.current)  # Enumeration is not publication readiness.
    finally:
        event.remove(value.engine, 'before_cursor_execute', record)
    # prepare checks the domain index catalog, but never reads result rows.
    assert not any(' from restore_object_results' in ' '.join(sql.split()) for sql in statements)


def test_scoped_bootstrap_rejects_partial_index_and_progresses_through_empty_source(session):
    value = model(session, project_scope=True)
    with value.engine.begin() as connection:
        connection.execute(text('DROP INDEX batch_test_wave_owner'))
        connection.execute(text('CREATE INDEX batch_test_wave_partial ON waves(source_id,id) WHERE id>1'))
        with pytest.raises(ValueError, match='waves source/ID index'):
            recovery.prepare_bootstrap(connection, value.current)
        connection.execute(text('CREATE INDEX batch_test_wave_owner ON waves(source_id,id)'))
        # Source 1 currently owns no wave; source 2 owns both. No global scan.
        connection.execute(update(main.Wave).where(main.Wave.id == 1).values(source_id=2))
        recovery.prepare_bootstrap(connection, value.current)
        assert recovery.advance_bootstrap(connection, value.current, rm.now(), 1, deadline=time.monotonic()+30) == 1
        row = connection.execute(select(recovery.bootstrap)).mappings().one()
        assert row['source_cursor'] == 2 and not row['enumerated']
    with value.engine.begin() as connection:
        for _ in range(2):
            assert recovery.advance_bootstrap(connection, value.current, rm.now(), 1, deadline=time.monotonic()+30) == 1
        assert connection.scalar(select(recovery.bootstrap.c.enumerated)) is True
        assert list(connection.scalars(select(recovery.jobs.c.owner_id).order_by(recovery.jobs.c.owner_id))) == [1, 2]


def test_postgres_owner_seeks_are_indexed_with_ten_thousand_outside_rows(session):
    if session.get_bind().dialect.name != 'postgresql':
        pytest.skip('PostgreSQL natural planner and READ ONLY proof')
    value = model(session)
    with value.engine.begin() as connection:
        connection.execute(text('ALTER TABLE restore_object_results DISABLE TRIGGER console_capture'))
        connection.execute(insert(main.Wave), [dict(id=i, source_id=source, name=f'wave-{i}',
            max_bytes=100, restore_days=7, restore_tier='BULK')
            for i, source in [*((i, 2) for i in range(1000, 11000)), *((i, 1) for i in range(20000, 20003))]])
        connection.execute(insert(main.RestoreAttempt), [dict(id=i, wave_id=wave, aws_region='us-east-1')
            for i, wave in [*((i, 2) for i in range(1000, 11000)), *((i, 1) for i in range(20000, 20003))]])
        connection.execute(insert(main.RestoreObjectResult), [packet(i, 2) for i in range(1000, 11000)] +
            [packet(i) for i in range(20000, 20003)])
        connection.execute(insert(recovery.references), [dict(tenant_id=value.tenant, result_id=i,
            attempt_id=attempt, wave_id=wave, source_id=1)
            for i, attempt, wave in [*((i, 2, 2) for i in range(1000, 11000)),
                                     *((i, 1, 1) for i in range(20000, 20003))]])
        for table in ('restore_object_results', 'restore_attempts', 'waves', recovery.references.name):
            connection.execute(text('ANALYZE '+table))
    def nodes(plan):
        return [plan]+[node for child in plan.get('Plans', []) for node in nodes(child)]
    queries = []
    for phase, kind in (('domain', 'attempt'), ('domain', 'wave'), ('derived', 'attempt'), ('derived', 'wave')):
        if phase == 'derived':
            # Exercise the actual bounded reference path used by advance,
            # not the old constant-owner query constructor in isolation.
            queries.extend((recovery._reference_page(connection, value.tenant, kind, 1, 2, cursor=1),
                            recovery._reference_page(connection, value.tenant, kind, 1, 1, descending=True),
                            recovery._reference_page(connection, value.tenant, kind, 1, 2, cursor=30000)))
            continue
        query, identity = recovery._query(value.tenant, dict(phase=phase, owner_type=kind, owner_id=1))
        queries.extend((query.where(identity > 1).order_by(identity).limit(2),
                        query.order_by(identity.desc()).limit(1),
                        query.where(identity > 30000).order_by(identity).limit(2)))
    wave = main.Wave.__table__
    queries.append(select(wave.c.id).where(wave.c.source_id == 1, wave.c.id > 1).order_by(wave.c.id).limit(2))
    with value.engine.begin() as connection:
        connection.execute(text('SET TRANSACTION READ ONLY'))
        for query in queries:
            sql = str(query.compile(dialect=connection.dialect, compile_kwargs={'literal_binds': True}))
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql).scalar_one()[0]['Plan']
            found = nodes(plan)
            assert not any(node['Node Type'] in {'Seq Scan', 'Aggregate'} for node in found), plan
            assert all(node['Actual Rows'] <= 2 for node in found if node['Node Type'] == 'Sort'), plan
            assert any('Index' in node['Node Type'] for node in found), plan
            assert max(node.get('Rows Removed by Filter', 0) for node in found) <= 2, plan
            assert plan['Actual Rows'] <= 2, plan
            assert plan.get('Shared Hit Blocks', 0)+plan.get('Shared Read Blocks', 0) < 100, plan


def test_applied_owner_bootstrap_has_finite_ceiling_and_never_reads_raw_result_history(session):
    value = model(session)
    with value.engine.begin() as connection:
        recovery.prepare_bootstrap(connection, value.current)
        connection.execute(insert(recovery.references), [dict(tenant_id=value.tenant, result_id=i,
            attempt_id=999, wave_id=999, source_id=1) for i in range(1,8)])
    statements = []
    def record(_c,_cu,sql,*_):
        statements.append(' '.join(sql.lower().split()))
    event.listen(value.engine, 'before_cursor_execute', record)
    try:
        with value.engine.begin() as connection:
            assert recovery.advance_reference_bootstrap(connection, value.current, rm.now(), 2, deadline=time.monotonic()+30) == 2
            connection.execute(insert(recovery.references), [dict(tenant_id=value.tenant, result_id=i,
                attempt_id=1000, wave_id=1000, source_id=1) for i in (20,21)])
        for amount in (2,2,1):
            with value.engine.begin() as connection:
                assert recovery.advance_reference_bootstrap(connection, value.current, rm.now(), 2,
                    deadline=time.monotonic()+30) == amount
    finally:
        event.remove(value.engine, 'before_cursor_execute', record)
    with value.engine.connect() as connection:
        row = connection.execute(select(recovery.bootstrap)).mappings().one()
        assert row['references_cursor_id'] == row['references_ceiling_id'] == 7 and row['references_done']
        assert list(connection.scalars(select(recovery.jobs.c.owner_id))) == [999]
    assert not any(' from restore_object_results' in sql for sql in statements)


def test_applied_owner_bootstrap_rolls_back_job_and_cursor_together(session):
    value = model(session)
    with value.engine.begin() as connection:
        recovery.prepare_bootstrap(connection, value.current)
        connection.execute(insert(recovery.references), dict(tenant_id=value.tenant, result_id=1,
            attempt_id=999, wave_id=999, source_id=1))
        before = dict(connection.execute(select(recovery.bootstrap)).mappings().one())
    with pytest.raises(RuntimeError, match='rollback applied bootstrap'):
        with value.engine.begin() as connection:
            assert recovery.advance_reference_bootstrap(connection, value.current, rm.now(), 2, deadline=time.monotonic()+30) == 1
            raise RuntimeError('rollback applied bootstrap')
    with value.engine.connect() as connection:
        assert dict(connection.execute(select(recovery.bootstrap)).mappings().one()) == before
        assert connection.execute(select(recovery.jobs).limit(1)).first() is None
