"""Historical diagnoses are durable, budgeted Root output, not GET work."""

from datetime import timedelta
import asyncio
import json
import time
from types import SimpleNamespace

import pytest
from sqlalchemy import delete, event, insert, select, text, update
from sqlalchemy.orm import Session

from app import main, console_read_models as rm, console_read_panels as panels
from app import console_batch_diagnostics as cached, console_batch_report as composer
from app import console_report_page_tokens as tokens, console_report_records as records
from test_restored_transfer_priority import session
from test_console_batch_activation import production, enable
from test_console_batch_capture import packet
from test_console_batch_driver import isolated_database_advisory_key


def finish(value, *, size=40):
    observed = []
    for _ in range(200):
        step = rm.consume(value.engine, batch_size=size, budget_seconds=30)
        assert step['processed'] + step['inventory_processed'] <= size
        observed.append(step)
        with value.engine.connect() as connection:
            current = rm.state(connection)
            seed = cached._seed(connection, current)
            if (current['state'] == 'SHADOW' and seed and seed['done']
                    and not rm.batch_driver.pending(connection, current)
                    and not rm.capture_namespace.pending(connection, current['tenant_id'])
                    and not connection.execute(select(cached.jobs).where(cached.jobs.c.tenant_id == value.tenant)).first()):
                return observed
    with value.engine.connect() as connection:
        details = list(connection.execute(select(cached.jobs)).mappings())
    pytest.fail('Root did not settle persisted diagnoses: '+str(details))


@pytest.fixture
def model(session):
    value = production(session)
    with value.engine.begin() as connection:
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id == 1).values(report_manifest_key='report/1'))
    enable(value)
    finish(value)
    return value


def read(value, attempt=1, wave=1, **options):
    with value.engine.connect() as connection:
        return cached.read(connection, rm.state(connection), wave, attempt, **options)


def test_root_publishes_complete_diagnosis_but_only_ten_reasons_per_document(model):
    with model.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [dict(packet(i), task_status='FAILED',
            error_code='Denied', error_message='reason-'+str(i)) for i in range(100, 125)])
    finish(model)
    result = read(model, require_fresh=True)
    with Session(model.engine) as session:
        expected = main.restore_result_diagnostics(session, 1)
    actual = result['diagnosis']
    assert len(actual['reasons']) == 10 and not actual['reason_pagination']['complete']
    assert actual['reasons'] == expected['reasons'][:10]
    assert actual['unexpected_failed'] == 25 and actual['summary'] == expected['summary']
    with model.engine.connect() as connection:
        following = composer.continuation(connection, rm.state(connection), 1, actual['reason_pagination']['next'], limit=10)
    assert following['items'] == expected['reasons'][10:20]
    assert result['publication']['computed_at'] and result['freshness']['state'] == 'READY'


def test_read_is_only_bounded_persisted_selects_and_never_calls_composer(model, monkeypatch):
    def forbidden(*_, **__): raise AssertionError('Reader attempted consolidation')
    monkeypatch.setattr(composer, 'page', forbidden)
    monkeypatch.setattr(cached, 'advance', forbidden)
    statements = []
    with model.engine.begin() as connection:
        if connection.dialect.name == 'postgresql': connection.execute(text('SET TRANSACTION READ ONLY'))
        def record(_c, _cu, sql, *_): statements.append(' '.join(sql.lower().split()))
        event.listen(connection, 'before_cursor_execute', record)
        try:
            result = cached.read(connection, rm.state(connection), 1, 1, require_fresh=True)
        finally: event.remove(connection, 'before_cursor_execute', record)
    assert result['diagnosis']['effective_accepted'] == 0
    assert statements and all(sql.startswith('select ') for sql in statements)
    assert not any(token in sql for sql in statements for token in ('count(', 'sum(', 'group by', ' from objects ',
        ' from restore_object_results ', ' from restore_attempts ', ' from console_batch_reason_groups '))
    document = [sql for sql in statements if ' from console_batch_diagnostic_entries ' in sql]
    assert len(document) == 1 and 'substr(' in document[0]


def test_pending_input_retains_last_good_with_stale_date_until_root_commits(model):
    before = read(model)
    with model.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), dict(packet(100), task_status='SUCCEEDED'))
    stale = read(model)
    assert stale['diagnosis'] == before['diagnosis'] and stale['publication'] == before['publication']
    assert stale['freshness']['state'] == 'STALE'
    with pytest.raises(rm.ProjectionUnavailable, match='consolidação atualizada'):
        read(model, require_fresh=True)
    finish(model)
    after = read(model, require_fresh=True)
    assert after['diagnosis']['effective_accepted'] == 1
    assert after['publication']['version'] > before['publication']['version']


def test_no_report_is_explicit_not_a_fabricated_zero_and_late_old_id_is_captured(model):
    with model.engine.begin() as connection:
        connection.execute(insert(main.RestoreAttempt).values(id=5, wave_id=1, aws_region='us-east-1'))
    finish(model)
    result = read(model, attempt=5, require_fresh=True)
    assert result['state'] == 'NO_COMPLETION_REPORT' and result['diagnosis'] is None
    with model.engine.begin() as connection:
        # ID below the completed bootstrap frontier; not discoverable by MAX.
        connection.execute(insert(main.RestoreAttempt).values(id=3, wave_id=1, aws_region='us-east-1'))
    finish(model)
    assert read(model, attempt=3, require_fresh=True)['state'] == 'NO_COMPLETION_REPORT'


def test_delete_and_reparent_never_expose_another_wave_document(model):
    with model.engine.begin() as connection:
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id == 1).values(wave_id=2))
    finish(model)
    with pytest.raises(rm.ProjectionUnavailable): read(model)
    with model.engine.connect() as connection:
        assert not connection.execute(select(cached.entries).where(cached.entries.c.attempt_id == 1)).first()
    # Moving outside the frozen cohort removes the applied entry, not a blank
    # document. Restore it inside, publish and then exercise an actual deletion.
    with model.engine.begin() as connection:
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id == 1).values(wave_id=1))
    finish(model)
    assert read(model, require_fresh=True)['wave_id'] == 1
    with model.engine.begin() as connection:
        connection.execute(delete(main.RestoreAttempt).where(main.RestoreAttempt.id == 1))
    finish(model)
    with pytest.raises(rm.ProjectionUnavailable): read(model)


def test_failed_build_keeps_good_document_backoff_and_queue_atomic(model, monkeypatch):
    before = read(model)
    def broken(*_, **__): raise RuntimeError('secret provider body must not be retained')
    monkeypatch.setattr(composer, 'page', broken)
    with model.engine.begin() as connection:
        cached.request(connection, rm.state(connection), 1, rm.now())
    for _ in range(20):
        rm.consume(model.engine, batch_size=40, budget_seconds=30)
        with model.engine.connect() as connection:
            job = connection.execute(select(cached.jobs).where(cached.jobs.c.attempt_id == 1)).mappings().first()
            if job and job['failures']: break
    else: pytest.fail('Root did not attempt the document')
    assert job['error_code'] == 'RuntimeError' and job['failures'] == 1
    assert rm.facts.timestamp(job['due_at']) > rm.facts.timestamp(job['queued_at'])
    assert read(model)['publication'] == before['publication']
    assert 'secret' not in json.dumps(dict(job), default=str)
    with model.engine.connect() as connection:
        current = rm.state(connection)
        assert cached.pending(connection, current) and not cached.work_pending(connection, current, rm.now())


def test_root_rollback_does_not_publish_or_ack_diagnostic_job(model):
    before = read(model)
    with model.engine.begin() as connection:
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id == 1).values(job_status='Complete'))
    # Apply the actual metadata; let Root create the invalidation but preserve
    # the pending document by expiring its budget in this explicit unit.
    with model.engine.begin() as connection:
        payload = rm._payloads(connection, [dict(entity_type='restore_attempts', entity_id=1)])[('restore_attempts', 1)]
        rm._apply(connection, rm.state(connection), 'restore_attempts', 1, payload)
        connection.execute(delete(rm.changes).where(rm.changes.c.entity_type == 'restore_attempts'))
        connection.execute(delete(rm.batch_recovery.jobs))
        connection.execute(delete(rm.changes).where(rm.changes.c.entity_type.in_(rm.batch_driver.KINDS)))
    with pytest.raises(RuntimeError, match='simulated crash'):
        with rm.projection_transaction(model.engine) as connection:
            current = rm.state(connection)
            assert cached.advance(connection, current, rm.now(), 1, deadline=time.monotonic()+30) == 1
            with panels.building(connection, model.tenant):
                assert cached.read(connection, current, 1, 1, require_fresh=True)['publication']['version'] == current['version']+1
            raise RuntimeError('simulated crash')
    assert read(model)['publication'] == before['publication']
    with model.engine.connect() as connection:
        assert connection.execute(select(cached.jobs).where(cached.jobs.c.attempt_id == 1)).first()


def test_budget_deadline_and_unknown_seed_protocol_never_do_work(model):
    with model.engine.begin() as connection:
        current = rm.state(connection)
        cached.request(connection, current, 1, rm.now())
        assert cached.advance(connection, current, rm.now(), 0, deadline=time.monotonic()+30) == 0
        assert cached.advance(connection, current, rm.now(), 1, deadline=time.monotonic()-1) == 0
        for limit in (True, -1, 513):
            with pytest.raises(ValueError, match='budget'):
                cached.advance(connection, current, rm.now(), limit, deadline=time.monotonic()+30)
        connection.execute(update(cached.bootstrap).values(protocol=999))
        cached.install(connection)
        assert cached.advance(connection, current, rm.now(), 1, deadline=time.monotonic()+30) == 0
        assert cached._seed(connection, current)['protocol'] == 999
        connection.execute(update(cached.bootstrap).values(protocol=cached.VERSION, policy_version=999))
        cached.install(connection)
        assert cached.advance(connection, current, rm.now(), 1, deadline=time.monotonic()+30) == 0
        assert cached._seed(connection, current)['policy_version'] == 999


def test_trigger_gap_closes_freshness_and_repair_reseeds_without_scanning_or_activating(model):
    with model.engine.begin() as connection:
        current = rm.state(connection)
        before = dict(cached._seed(connection, current))
        if connection.dialect.name == 'postgresql':
            connection.execute(text('DROP TRIGGER console_batch_diagnostic_epochs ON console_batch_page_epochs'))
        else:
            connection.execute(text('DROP TRIGGER console_batch_diagnostic_epochs_update'))
    assert read(model)['freshness']['state'] == 'STALE'
    statements = []
    def record(_c, _cu, sql, *_): statements.append(' '.join(sql.lower().split()))
    event.listen(model.engine, 'before_cursor_execute', record)
    try:
        with model.engine.begin() as connection: cached.install(connection)
    finally: event.remove(model.engine, 'before_cursor_execute', record)
    with model.engine.connect() as connection:
        seed = cached._seed(connection, rm.state(connection))
        assert seed['revision'] != before['revision'] and seed['cursor_id'] == 0 and not seed['done']
    assert not any(' from '+table in sql for sql in statements for table in ('objects', 'restore_attempts', 'restore_object_results'))
    assert read(model)['freshness']['state'] == 'STALE'
    finish(model)
    assert read(model, require_fresh=True)['freshness']['state'] == 'READY'


def test_corrupt_oversized_unknown_generation_and_wrong_owner_never_fall_back(model):
    for changes in (dict(body_json='x'*(cached.MAX_BODY+100)), dict(body_json='{}'), dict(generation='unknown'), dict(wave_id=2)):
        with model.engine.connect() as connection:
            transaction = connection.begin()
            try:
                connection.execute(update(cached.entries).where(cached.entries.c.attempt_id == 1).values(**changes))
                with pytest.raises(rm.ProjectionUnavailable): cached.read(connection, rm.state(connection), 1, 1)
            finally: transaction.rollback()


def test_operator_disabled_trigger_is_not_reenabled_and_future_protocol_not_reset(model):
    if model.engine.dialect.name != 'postgresql': pytest.skip('PostgreSQL disabled trigger')
    with model.engine.begin() as connection:
        connection.execute(text('ALTER TABLE console_report_records DISABLE TRIGGER console_batch_diagnostic_records'))
        connection.execute(update(cached.bootstrap).values(protocol=999, cursor_id=17, done=True))
        cached.install(connection)
        row = cached._seed(connection, rm.state(connection))
        assert row['protocol'] == 999 and row['cursor_id'] == 17 and row['done']
        assert not cached.tracking_ready(connection)
        assert connection.scalar(text("SELECT tgenabled FROM pg_trigger WHERE tgname='console_batch_diagnostic_records' "
            "AND tgrelid=to_regclass('console_report_records')")) == 'D'
    assert read(model)['freshness']['state'] == 'STALE'


def test_sqlite_or_postgres_actual_root_budget_one_reaches_all_documents(model):
    with model.engine.begin() as connection:
        connection.execute(insert(main.RestoreAttempt), [dict(id=i, wave_id=1, aws_region='us-east-1') for i in range(3, 7)])
    steps = finish(model, size=1)
    assert any(item['batch_diagnostic_processed'] for item in steps)
    assert all(item['batch_diagnostic_processed'] <= 1 for item in steps)
    for attempt in range(3, 7):
        assert read(model, attempt=attempt, require_fresh=True)['state'] == 'NO_COMPLETION_REPORT'


def test_replay_of_identical_derived_rows_does_not_enqueue_copy_progress(model):
    before = read(model)
    with model.engine.begin() as connection:
        tenant = model.tenant
        for table, key in ((records.records, records.records.c.entity_id == 1),
                           (tokens.epochs, tokens.epochs.c.attempt_id == 1)):
            connection.execute(update(table).where(table.c.tenant_id == tenant, key)
                .values(**{column.name: column for column in table.c}))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(transfer_progress_bytes=77))
        assert not connection.execute(select(cached.jobs).where(cached.jobs.c.tenant_id == tenant)).first()
    finish(model)
    assert read(model)['publication'] == before['publication']


def test_derived_seed_and_due_job_use_natural_bounded_indexes_with_large_catalog(model):
    if model.engine.dialect.name != 'postgresql': pytest.skip('Natural PostgreSQL execution plans')
    with model.engine.begin() as connection:
        current = rm.state(connection)
        original = dict(connection.execute(select(cached.entries).where(cached.entries.c.attempt_id == 1)).mappings().one())
        connection.execute(insert(cached.entries), [dict(original, attempt_id=i) for i in range(100, 20100)])
        stamp = rm.now()
        connection.execute(insert(cached.jobs), [dict(tenant_id=model.tenant, attempt_id=i, queued_at=stamp,
            due_at=stamp+timedelta(days=1), last_served_version=0, failures=1) for i in range(100, 20100)])
        cached.request(connection, current, 1, stamp)
        connection.execute(text('ANALYZE console_batch_diagnostic_jobs'))
        connection.execute(text('ANALYZE console_batch_diagnostic_entries'))
    with model.engine.begin() as connection:
        connection.execute(text('SET TRANSACTION READ ONLY'))
        for retry in (False, True):
            query = cached._due(current, stamp, retry=retry).compile(connection, compile_kwargs={'literal_binds': True})
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+str(query)).scalar()[0]['Plan']
            assert plan['Node Type'] == 'Limit' and plan['Actual Rows'] == int(not retry)
            scan = plan['Plans'][0]
            assert scan['Node Type'] in {'Index Scan', 'Index Only Scan'}
            assert scan['Index Name'] == ('ix_console_batch_diagnostic_turn' if retry else 'ix_console_batch_diagnostic_ready')
            assert scan.get('Rows Removed by Filter', 0) == 0
            assert plan.get('Shared Hit Blocks', 0)+plan.get('Shared Read Blocks', 0) < 20
        admin = select(cached.jobs).where(cached.jobs.c.tenant_id == current['tenant_id']).order_by(
            cached.jobs.c.queued_at, cached.jobs.c.attempt_id).limit(21).compile(connection, compile_kwargs={'literal_binds': True})
        plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+str(admin)).scalar()[0]['Plan']
        assert plan['Actual Rows'] == 21 and plan['Plans'][0]['Index Name'] == 'ix_console_batch_diagnostic_catalog'
        assert plan['Plans'][0].get('Rows Removed by Filter', 0) == 0
        assert plan.get('Shared Hit Blocks', 0)+plan.get('Shared Read Blocks', 0) < 20
        statements = []
        def record(_c, _cu, sql, params, *_):
            if ' from console_batch_diagnostic_entries ' in ' '.join(sql.lower().split()): statements.append((sql, params))
        event.listen(connection, 'before_cursor_execute', record)
        try: assert cached.read(connection, rm.state(connection), 1, 1)['freshness']['state'] == 'READY'
        finally: event.remove(connection, 'before_cursor_execute', record)
        assert len(statements) == 1
        sql, params = statements[0]
        plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql, params).scalar()[0]['Plan']
        assert plan['Node Type'] == 'Index Scan' and plan['Actual Rows'] == 1
        assert plan.get('Rows Removed by Filter', 0) == 0
        assert plan.get('Shared Hit Blocks', 0)+plan.get('Shared Read Blocks', 0) < 20


def test_schema58_empty_tables_only_and_explicit_v15_cleanup_cursor_translation(session):
    from app import production_migrations as migrations, console_generation_cleanup as cleanup
    engine = session.bind
    migrations.migrate(engine, main.Base.metadata)
    assert cleanup.V15_TABLE_CONTRACT == 'c4b02fd24565ea6f4f4a85c200bae632f77b83fa26db7caf65a20bb03d03e0f9'
    with engine.begin() as connection:
        before = list(connection.execute(select(rm.control)))
        for _, table, name, operation, value in cached._states(connection):
            if value is not None:
                suffix = '_'+operation.lower() if operation else ' ON '+table.name
                connection.execute(text('DROP TRIGGER '+name+suffix))
        for table in reversed(list(cached.metadata.tables.values())): table.drop(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=60'))
        stamp = rm.now()
        count = len(cleanup.NAMESPACE_TABLES_V15)
        cases = [('table', count-1, '[]', 'WORKING', True), ('tail', count, '[7]', 'WORKING', True),
            ('done', count, '[]', 'DONE', False), ('unknown', count+2, '[7]', 'WORKING', False)]
        for identity, index, cursor, state, _ in cases:
            connection.execute(insert(cleanup.checkpoints).values(execution_id=identity, namespace='retired-'+identity,
                purpose='RETIRED', state=state, table_index=index, cursor_json=cursor,
                table_contract=cleanup.V15_TABLE_CONTRACT, not_before=stamp, created_at=stamp, updated_at=stamp))
    statements = []
    def record(_c, _cu, sql, *_): statements.append(' '.join(sql.lower().split()))
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrations.migrate(engine, main.Base.metadata) == migrations.PRODUCTION_SCHEMA_VERSION
        assert migrations.migrate(engine, main.Base.metadata) == migrations.PRODUCTION_SCHEMA_VERSION
    finally: event.remove(engine, 'before_cursor_execute', record)
    with engine.connect() as connection:
        assert list(connection.execute(select(rm.control))) == before
        assert all(not connection.execute(select(table).limit(1)).first() for table in cached.metadata.tables.values())
        for identity, index, cursor, _, translated in cases:
            row = connection.execute(select(cleanup.checkpoints).where(cleanup.checkpoints.c.execution_id == identity)).mappings().one()
            # Upgrading to CURRENT traverses every known append-only namespace
            # extension, not only the first V15 -> V16 intermediate contract.
            assert cleanup.TABLE_CONTRACT == cleanup.V42_TABLE_CONTRACT
            assert row['table_contract'] == (cleanup.TABLE_CONTRACT if translated else cleanup.V15_TABLE_CONTRACT)
            assert row['table_index'] == (len(cleanup.TABLES)+index-count if translated and index >= count else index)
            assert row['cursor_json'] == cursor
    assert not any(' from '+name in sql or ' join '+name in sql for sql in statements
        for name in ('objects', 'restore_object_results', 'restore_attempts', 'transfer_queue_items'))
    assert cleanup.TABLES.index(cached.jobs.name) > cleanup.TABLES.index(tokens.epochs.name)
    assert cleanup.TABLES.index(cached.jobs.name) > cleanup.TABLES.index(records.records.name)


def publish_for_test(model):
    """Synthetic gate only: the full wave-report family is NOT promotable yet."""
    with model.engine.begin() as connection:
        current = rm.state(connection)
        rm._store(connection, current, 'ui/wave-report', 1, current['version'], {'wave_id': 1})
        rm._upsert(connection, rm.routes, dict(tenant_id=rm.route_owner(current), route='wave-report', scope_id=1,
            enabled=True, verified_version=current['version'], verified_at=rm.now()), ('tenant_id', 'route', 'scope_id'),
            ('enabled', 'verified_version', 'verified_at'))


def test_detail_http_reads_only_existing_publication_and_current_owner(model, monkeypatch):
    from fastapi import HTTPException
    def forbidden(*_, **__): pytest.fail('HTTP tried to compose or consolidate')
    monkeypatch.setattr(composer, 'page', forbidden)
    monkeypatch.setattr(rm, 'consume', forbidden)
    with Session(model.engine) as session:
        with pytest.raises(HTTPException) as error: main.wave_restore_attempt_diagnosis(1, 1, session)
    assert error.value.status_code == 503
    publish_for_test(model)
    statements = []
    def record(_c, _cu, sql, *_): statements.append(' '.join(sql.lower().split()))
    with model.engine.begin() as connection:
        if connection.dialect.name == 'postgresql': connection.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(connection, 'before_cursor_execute', record)
        try:
            with Session(bind=connection) as session:
                result = main.wave_restore_attempt_diagnosis(1, 1, session)
                with pytest.raises(HTTPException) as error: main.wave_restore_attempt_diagnosis(1, 2, session)
                assert error.value.status_code == 404
        finally: event.remove(connection, 'before_cursor_execute', record)
    assert result['freshness']['state'] == 'READY' and result['report_publication']['computed_at']
    assert all(sql.startswith('select ') for sql in statements)
    assert not any('payload_json' in sql for sql in statements if ' from console_read_snapshots ' in sql)
    assert not any(token in sql for sql in statements for token in ('count(', 'sum(', ' from restore_object_results ', ' from objects '))
    assert 'wave-report' in panels.READERS and 'wave-report' not in panels.FAMILIES
    with model.engine.begin() as connection:
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id == 1).values(wave_id=2))
    with Session(model.engine) as session:
        with pytest.raises(HTTPException) as error: main.wave_restore_attempt_diagnosis(1, 1, session)
    assert error.value.status_code == 404  # Even before the applied document catches up.


def test_authenticated_viewer_can_read_diagnosis_without_write_privileges(model, monkeypatch):
    if model.engine.dialect.name != 'postgresql': pytest.skip('ASGI sync isolated PostgreSQL')
    from app.web_auth import ConsoleRole, load_web_auth_settings
    from sqlalchemy.orm import sessionmaker
    publish_for_test(model)
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({'RAIJIN_WEB_AUTH_MODE': 'local',
        'RAIJIN_WEB_BIND_HOST': '127.0.0.1', 'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED': 'false'}))
    monkeypatch.setattr(main, 'SessionLocal', sessionmaker(bind=model.engine))
    with Session(model.engine) as session:
        viewer = main.ConsoleUser(username='diagnostic-viewer', password_hash='fixture', role=ConsoleRole.VIEWER)
        session.add(viewer); session.flush(); now = main.utcnow()
        session.add(main.ConsoleSession(user_id=viewer.id, token_hash=main.hash_opaque_token('diagnostic-viewer-token'),
            csrf_hash=main.hash_opaque_token('csrf'), last_seen_at=now, idle_expires_at=now+timedelta(minutes=5),
            expires_at=now+timedelta(hours=1)))
        session.commit()
    def request_session():
        with Session(model.engine) as session: yield session
    previous = dict(main.app.dependency_overrides)
    main.app.dependency_overrides[main.get_session] = request_session
    async def requests():
        import httpx
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://testserver') as client:
            path = '/api/waves/1/restore-attempts/1/diagnosis'
            denied = await client.get(path)
            client.cookies.set(main.CONSOLE_SESSION_COOKIE, 'diagnostic-viewer-token')
            return denied, await client.get(path), await client.get('/api/waves/1/restore-attempts/2/diagnosis')
    try: denied, valid, other = asyncio.run(requests())
    finally:
        main.app.dependency_overrides.clear(); main.app.dependency_overrides.update(previous)
    assert denied.status_code == 401 and other.status_code == 404
    assert valid.status_code == 200 and valid.json()['freshness']['state'] == 'READY'
    assert valid.headers['Cache-Control'] == 'no-store'


def test_namespace_cutover_during_read_is_rejected_not_presented_as_fresh(model, monkeypatch):
    original = cached._metadata
    def changed(connection, current, attempt):
        value = original(connection, current, attempt)
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(generation='changed-generation'))
        return value
    monkeypatch.setattr(cached, '_metadata', changed)
    with pytest.raises(rm.ProjectionUnavailable, match='geração mudou'):
        read(model)


def test_derived_revision_change_during_read_never_yields_ready_mixed_evidence(model, monkeypatch):
    original = cached._metadata
    def changed(connection, current, attempt):
        value = original(connection, current, attempt)
        connection.execute(update(cached.bootstrap).where(cached.bootstrap.c.tenant_id == current['tenant_id'])
            .values(revision='f'*32))
        return value
    monkeypatch.setattr(cached, '_metadata', changed)
    assert read(model)['freshness']['state'] == 'STALE'


def test_final_seed_tracking_mismatch_cannot_be_accepted_with_an_unchanged_revision(model, monkeypatch):
    original = cached._seed
    seen = 0
    def changed(connection, current):
        nonlocal seen
        value = original(connection, current)
        seen += 1
        return dict(value, tracking='f'*32) if seen == 2 else value
    monkeypatch.setattr(cached, '_seed', changed)
    assert read(model)['freshness']['state'] == 'STALE'


def test_seed_deadline_persists_only_the_ids_actually_enqueued(model, monkeypatch):
    with model.engine.begin() as connection:
        current = dict(rm.state(connection), version=0)  # A seed-first reserved turn.
        row = dict(connection.execute(select(records.records).where(records.records.c.entity_type == 'restore_attempts',
            records.records.c.entity_id == 1)).mappings().one())
        connection.execute(insert(records.records), [dict(row, entity_id=i) for i in (3, 4)])
        connection.execute(delete(cached.jobs))
        connection.execute(update(cached.bootstrap).values(cursor_id=0, done=False))
        clock = SimpleNamespace(value=0)
        monkeypatch.setattr(cached, 'time', SimpleNamespace(monotonic=lambda: clock.value))
        original = cached.request
        def request(*args):
            original(*args)
            clock.value = 20
        monkeypatch.setattr(cached, 'request', request)
        assert cached.advance(connection, current, rm.now(), 50, deadline=10) == 1
        seed = cached._seed(connection, current)
        assert seed['cursor_id'] == 1 and not seed['done']
        assert list(connection.scalars(select(cached.jobs.c.attempt_id))) == [1]


def test_one_entity_reserved_turn_publishes_despite_continuous_copy_traffic(model):
    before = read(model)['publication']['version']
    with model.engine.begin() as connection:
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id == 1).values(job_status='Complete'))
    for progress in range(96):
        with model.engine.begin() as connection:
            connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(transfer_progress_bytes=progress+1))
        step = rm.consume(model.engine, batch_size=1, budget_seconds=30)
        assert step['processed']+step['inventory_processed'] <= 1
        with model.engine.connect() as connection:
            row = connection.execute(select(cached.entries.c.source_version).where(cached.entries.c.attempt_id == 1)).first()
            if row and row.source_version > before:
                break
    else: pytest.fail('Copy traffic starved the diagnostic publisher')
    assert read(model)['publication']['version'] > before
