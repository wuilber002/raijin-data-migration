"""Collection revisions/signatures and readonly public detail continuations."""

import asyncio
from datetime import timedelta
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from sqlalchemy import delete, event, insert, select, text, update
from sqlalchemy.orm import Session

from app import main, console_read_models as rm, console_read_panels as panels
from app import console_report_records as records, console_report_history_pages as pages
from app import console_report_page_tokens as tokens
from app.web_auth import ConsoleRole, load_web_auth_settings
from test_restored_transfer_priority import session


@pytest.fixture
def model(session):
    """Synthetic applied records/publication, not an administrative rollout."""
    engine = session.bind
    session.add(main.Source(id=1, name='history', s3_bucket='source', destination_bucket='dest', aws_region='us-east-1'))
    session.flush()
    session.add_all([main.Wave(id=i, source_id=1, name='wave-'+str(i), max_bytes=100, restore_days=7, restore_tier='BULK') for i in (1, 2)])
    session.commit()
    with engine.begin() as connection:
        rm.install(connection)
        current = rm.state(connection)
        packet = records.encode('tasks', dict(kind='POLL_RESTORE', state='READY', attempts=0, error=None))
        records.sync(connection, current['tenant_id'], {('tasks', i): dict(packet, w=1) for i in range(1, 8)})
        rm._store(connection, current, 'ui/wave-report', 1, current['version'], {'wave_id': 1})
        rm._upsert(connection, rm.routes, dict(tenant_id=rm.route_owner(current), route='wave-report', scope_id=1,
            enabled=True, verified_version=current['version'], verified_at=rm.now()), ('tenant_id', 'route', 'scope_id'),
            ('enabled', 'verified_version', 'verified_at'))
        cursor = pages.issue(connection, current, 1, 'tasks', {'id': 6})
    return SimpleNamespace(engine=engine, tenant=current['tenant_id'], current=current, cursor=cursor)


def stamp(model, wave=1, kind='tasks'):
    with model.engine.connect() as connection:
        return pages.fingerprint(connection, rm.state(connection), wave, kind)


def read(model, cursor=None):
    with Session(model.engine) as session:
        return main.wave_report_history_page(1, 'tasks', cursor=cursor or model.cursor, limit=2, session=session)


def test_other_root_work_does_not_break_history_but_real_collection_changes_do(model):
    before = stamp(model)
    with model.engine.begin() as connection:
        connection.execute(update(rm.control).values(version=rm.control.c.version+500))
    assert stamp(model) == before
    assert read(model)['items']
    with model.engine.begin() as connection:
        connection.execute(update(records.records).where(records.records.c.entity_id == 7).values(wave_id=2))
    with pytest.raises(HTTPException) as error: read(model)
    assert error.value.status_code == 409
    assert stamp(model) != before
    current = stamp(model)
    with model.engine.begin() as connection:
        connection.execute(update(rm.control).values(version=rm.control.c.version+500))
        connection.execute(update(records.records).where(records.records.c.wave_id == 2).values(record_kind='OTHER'))
    assert stamp(model) == current


def test_unchanged_replay_and_transaction_rollback_preserve_cursor_revision(model):
    before = stamp(model)
    with model.engine.begin() as connection:
        connection.execute(update(records.records).values(payload_json=records.records.c.payload_json))
    assert stamp(model) == before
    with pytest.raises(RuntimeError, match='crash'):
        with model.engine.begin() as connection:
            connection.execute(delete(records.records).where(records.records.c.entity_id == 1))
            assert pages.fingerprint(connection, rm.state(connection), 1, 'tasks') != before
            raise RuntimeError('crash')
    assert stamp(model) == before


def test_move_invalidates_old_and_new_owners_and_deletion_keeps_tombstone(model):
    before, other = stamp(model), stamp(model, 2)
    with model.engine.begin() as connection:
        connection.execute(update(records.records).where(records.records.c.entity_id == 7).values(wave_id=2))
    assert stamp(model) != before and stamp(model, 2) != other
    with model.engine.begin() as connection:
        connection.execute(delete(records.records))
    assert stamp(model)['epoch'] is not None and stamp(model, 2)['epoch'] is not None


def test_readonly_continuation_never_loads_document_or_operational_history_or_runs_builder(model, monkeypatch):
    def forbidden(*_args, **_options): pytest.fail('Request started consolidation')
    monkeypatch.setattr(rm, 'consume', forbidden)
    monkeypatch.setattr(records, 'page', forbidden)  # The private builder coverage gate is not a reader job.
    statements = []
    def capture(_c, _cu, sql, *_): statements.append(' '.join(sql.lower().split()))
    with model.engine.begin() as connection:
        if connection.dialect.name == 'postgresql': connection.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            with Session(bind=connection) as session:
                result = main.wave_report_history_page(1, 'tasks', cursor=model.cursor, limit=2, session=session)
        finally: event.remove(connection, 'before_cursor_execute', capture)
    assert [row['id'] for row in result['items']] == [5, 4] and result['next']
    assert set(result['publication']) == {'generation', 'version', 'computed_at'}
    assert all(sql.startswith('select ') for sql in statements)
    assert not any(' from '+kind+' ' in sql or ' join '+kind+' ' in sql for sql in statements
        for kind in (*records.KINDS, 'objects', 'transfer_queue_items', 'restore_object_results'))
    assert not any('payload_json' in sql for sql in statements if ' from console_read_snapshots ' in sql)
    assert not any(token in sql for sql in statements for token in ('count(', 'sum(', 'group by'))
    assert 'wave-report' in panels.READERS and 'wave-report' not in panels.FAMILIES


@pytest.mark.parametrize('missing', ['route', 'publication'])
def test_missing_publication_never_falls_back_to_history_or_fabricates_empty(model, missing):
    with model.engine.begin() as connection:
        connection.execute(delete(rm.routes) if missing == 'route' else delete(rm.snapshots))
    with pytest.raises(HTTPException) as error: read(model)
    assert error.value.status_code == 503


def test_changed_evidence_is_409_but_tampering_and_cross_protocol_tokens_are_400(model):
    with pytest.raises(HTTPException) as error: read(model, model.cursor[:-1]+'z')
    assert error.value.status_code == 400
    with model.engine.connect() as connection:
        signature = tokens.signing_key(connection)
        raw = pages.seal(stamp(model), {'id': 6}, signature)
        payload = raw.split('.')[0]
        forged = payload+'.'+tokens._sign(payload, signature)  # Batch namespace, not history namespace.
    with pytest.raises(HTTPException) as error: read(model, forged)
    assert error.value.status_code == 400
    with model.engine.begin() as connection:
        connection.execute(delete(records.records).where(records.records.c.entity_id == 1))
    with pytest.raises(HTTPException) as error: read(model)
    assert error.value.status_code == 409


def test_change_during_page_read_is_not_returned_as_a_mixed_revision(model, monkeypatch):
    original = records._page_rows
    def changed(connection, *args, **options):
        result = original(connection, *args, **options)
        connection.execute(delete(records.records).where(records.records.c.entity_id == 1))
        return result
    monkeypatch.setattr(records, '_page_rows', changed)
    with pytest.raises(HTTPException) as error: read(model)
    assert error.value.status_code == 409


def test_missing_trigger_closes_reads_and_repair_does_not_scan_history(model):
    before = stamp(model)
    with model.engine.begin() as connection:
        if connection.dialect.name == 'postgresql': connection.execute(text('DROP TRIGGER '+pages.TRIGGER+' ON '+records.records.name))
        else: connection.execute(text('DROP TRIGGER '+pages.TRIGGER+'_update'))
    with pytest.raises(HTTPException) as error: read(model)
    assert error.value.status_code == 503
    statements = []
    def capture(_c, _cu, sql, *_): statements.append(' '.join(sql.lower().split()))
    event.listen(model.engine, 'before_cursor_execute', capture)
    try:
        with model.engine.begin() as connection: assert pages.install(connection)
    finally: event.remove(model.engine, 'before_cursor_execute', capture)
    assert stamp(model)['tracking'] != before['tracking']
    assert not any(' from '+kind+' ' in sql for sql in statements for kind in (*records.KINDS, records.records.name))
    with pytest.raises(HTTPException) as error: read(model)
    assert error.value.status_code == 409


def test_future_protocol_is_not_downgraded_and_disabled_trigger_not_reenabled(model):
    with model.engine.begin() as connection:
        connection.execute(update(pages.control).values(protocol=999))
        assert pages.install(connection) is False
        assert connection.scalar(select(pages.control.c.protocol)) == 999
        connection.execute(update(pages.control).values(protocol=pages.VERSION))
        if connection.dialect.name == 'postgresql':
            connection.execute(text('ALTER TABLE '+records.records.name+' DISABLE TRIGGER '+pages.TRIGGER))
            assert pages.install(connection) is False
            assert not pages.ready(connection)


def test_history_continuation_is_an_authenticated_viewer_get(monkeypatch):
    path = '/api/waves/1/report/history/tasks'
    assert main.auth_route_requirement(path, 'GET') == ConsoleRole.VIEWER
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({'RAIJIN_WEB_AUTH_MODE': 'local',
        'RAIJIN_WEB_BIND_HOST': '127.0.0.1', 'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED': 'false'}))
    async def request():
        import httpx
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://testserver') as client:
            return await client.get(path, params={'cursor': 'x'})
    assert asyncio.run(request()).status_code == 401


def test_temporal_signed_cursor_keeps_timestamp_id_order_and_other_collections_stable(model):
    from datetime import datetime, timezone
    at = datetime(2026, 12, 3, tzinfo=timezone.utc)
    old = stamp(model)
    values = {key: 0 if key in records.NUMERIC_FIELDS else None for key in records.FIELDS['transfer_lane_segments']}
    with model.engine.begin() as connection:
        payloads = {('transfer_lane_segments', identity): dict(records.encode('transfer_lane_segments',
            dict(values, started_at=at+timedelta(seconds=identity))), w=1) for identity in range(100, 105)}
        records.sync(connection, model.tenant, payloads)
        current = rm.state(connection)
        cursor = pages.issue(connection, current, 1, 'transfer_lane_segments', dict(id=104, at=(at+timedelta(seconds=104)).isoformat()))
        result = pages.continuation(connection, current, 1, 'transfer_lane_segments', cursor, limit=2)
        assert [item['id'] for item in result['items']] == [103, 102]
        following = pages.continuation(connection, current, 1, 'transfer_lane_segments', result['next'], limit=2)
        assert [item['id'] for item in following['items']] == [101, 100] and following['next'] is None
    assert stamp(model) == old


def test_signed_cursor_cannot_cross_namespace_generation_wave_or_kind(model):
    original = stamp(model)
    with model.engine.connect() as connection:
        key = tokens.signing_key(connection)
    for mutation in (dict(tenant='other'), dict(generation='other'), dict(wave=2), dict(kind='restore_attempts')):
        with pytest.raises(tokens.PageChanged): pages.resume(model.cursor, original | mutation, key)


def test_authenticated_viewer_and_fastapi_limits_for_history_and_text(model, monkeypatch):
    if model.engine.dialect.name != 'postgresql': pytest.skip('ASGI sync connections use isolated PostgreSQL')
    from sqlalchemy.orm import sessionmaker
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({'RAIJIN_WEB_AUTH_MODE': 'local',
        'RAIJIN_WEB_BIND_HOST': '127.0.0.1', 'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED': 'false'}))
    monkeypatch.setattr(main, 'SessionLocal', sessionmaker(bind=model.engine))
    with Session(model.engine) as session:
        viewer = main.ConsoleUser(username='viewer', password_hash='fixture', role=ConsoleRole.VIEWER)
        session.add(viewer); session.flush(); now = main.utcnow()
        session.add(main.ConsoleSession(user_id=viewer.id, token_hash=main.hash_opaque_token('history-viewer'),
            csrf_hash=main.hash_opaque_token('csrf'), last_seen_at=now, idle_expires_at=now+timedelta(minutes=5),
            expires_at=now+timedelta(hours=1)))
        session.add(main.Task(id=20, wave_id=1, kind='POLL_RESTORE', error='text'))
        session.commit()
    def request_session():
        with Session(model.engine) as session: yield session
    previous = dict(main.app.dependency_overrides)
    main.app.dependency_overrides[main.get_session] = request_session
    async def requests():
        import httpx
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://testserver') as client:
            client.cookies.set(main.CONSOLE_SESSION_COOKIE, 'history-viewer')
            history = '/api/waves/1/report/history/tasks'
            body = '/api/waves/1/report/text/tasks/20/error'
            return (await client.get(history, params={'cursor': model.cursor, 'limit': 2}),
                await client.get(history, params={'cursor': model.cursor, 'limit': 101}),
                await client.get(body, params={'offset': 0, 'limit': 2}),
                await client.get(body, params={'offset': -1}), await client.get(body, params={'limit': 8193}))
    try:
        # Bounded, persisted history and explicit text chunks need no aggregate slot.
        from app import console_read_admission as admission
        with Session(model.engine) as first, Session(model.engine) as second:
            assert admission.try_admit(first, 'operations', 1)
            assert admission.try_admit(second, 'operations', 2)
            valid, large, chunk, negative, oversized = asyncio.run(requests())
    finally:
        main.app.dependency_overrides.clear(); main.app.dependency_overrides.update(previous)
    assert valid.status_code == 200 and len(valid.json()['items']) == 2
    assert chunk.status_code == 200 and chunk.json()['text'] == 'te' and chunk.json()['next_offset'] == 2
    assert large.status_code == negative.status_code == oversized.status_code == 422
    assert valid.headers['Cache-Control'] == chunk.headers['Cache-Control'] == 'no-store'


def test_schema56_installs_only_empty_tracking_metadata_and_no_history_rebuild(model):
    from app import production_migrations as migrations
    migrations.migrate(model.engine, main.Base.metadata)
    with model.engine.begin() as connection:
        if connection.dialect.name == 'postgresql': connection.execute(text('DROP TRIGGER '+pages.TRIGGER+' ON '+records.records.name))
        else:
            for operation in ('insert', 'update', 'delete'): connection.execute(text('DROP TRIGGER '+pages.TRIGGER+'_'+operation))
        pages.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=58'))
        before = {table.name: list(connection.execute(select(table))) for table in (rm.control, rm.cells, rm.ledger, records.records)}
    statements = []
    def capture(_c, _cu, sql, *_): statements.append(' '.join(sql.lower().split()))
    event.listen(model.engine, 'before_cursor_execute', capture)
    try:
        assert migrations.migrate(model.engine, main.Base.metadata) == migrations.PRODUCTION_SCHEMA_VERSION
        assert migrations.migrate(model.engine, main.Base.metadata) == migrations.PRODUCTION_SCHEMA_VERSION
    finally: event.remove(model.engine, 'before_cursor_execute', capture)
    with model.engine.connect() as connection:
        assert pages.ready(connection) and not connection.execute(select(pages.epochs)).first()
        for table in (rm.control, rm.cells, rm.ledger, records.records): assert list(connection.execute(select(table))) == before[table.name]
    assert not any(' from '+kind+' ' in sql or ' join '+kind+' ' in sql for sql in statements
        for kind in (*records.KINDS, records.records.name, 'objects', 'restore_object_results', 'transfer_queue_items'))
    # Later revisions requeue bounded metadata cursors, not history rows.
    assert not any(sql.startswith(('update console_read_', 'insert into console_read_changes ', 'insert into console_report_records '))
                   and not sql.startswith(('update console_read_facts_bootstrap set cursor_id=',
                                           'update console_read_panel_bootstrap set source_cursor=',
                                           'update console_read_panel_bootstrap set wave_cursor=')) for sql in statements)


def test_cleanup_removes_history_tombstones_after_records_without_resurrection(model):
    from app import console_generation_cleanup as cleanup
    assert cleanup.TABLES.index(records.records.name) < cleanup.TABLES.index(pages.epochs.name)
    with pytest.raises(ValueError): cleanup._table(pages.control.name)
    with model.engine.begin() as connection:
        original = dict(connection.execute(select(records.records).limit(1)).mappings().one())
        generation = connection.scalar(select(pages.control.c.generation))
        connection.execute(insert(records.records), [dict(original, tenant_id='old-metadata', entity_id=i) for i in range(1, 5)])
        cursor = []
        for _ in range(3):
            removed, cursor = cleanup._page(connection, records.records, 'old-metadata', cursor, 2)
            assert len(removed) <= 2
        assert not connection.execute(select(records.records).where(records.records.c.tenant_id == 'old-metadata')).first()
        assert connection.execute(select(pages.epochs).where(pages.epochs.c.tenant_id == 'old-metadata')).first()
        cleanup._page(connection, pages.epochs, 'old-metadata', [], 2)
        assert not connection.execute(select(pages.epochs).where(pages.epochs.c.tenant_id == 'old-metadata')).first()
        assert connection.execute(select(records.records).where(records.records.c.tenant_id == model.tenant)).first()
        assert connection.scalar(select(pages.control.c.generation)) == generation


def test_v13_cleanup_contract_stays_frozen_and_only_known_live_cursors_translate(model):
    from app import console_generation_cleanup as cleanup
    assert cleanup.V13_TABLE_CONTRACT == '29a86720d761a8e1e3bcfa5f2434dc44c2d361636e1ca88ffbce51b526eb090e'
    count = len(cleanup.NAMESPACE_TABLES_V13)
    cases = [(0, '[7]', 'WORKING', True), (1, '["wave",7]', 'PENDING', True), (2, '[]', 'WORKING', True),
        (2, '[7]', 'WORKING', False), (3, '[7]', 'WORKING', False), (4, '[]', 'WORKING', False),
        (0, '[]', 'DONE', False), (0, '[]', 'FUTURE', False)]
    with model.engine.begin() as connection:
        for identity, (offset, cursor, state, _translate) in enumerate(cases):
            connection.execute(insert(cleanup.checkpoints), dict(execution_id='history-'+str(identity), namespace='retired',
                purpose='CANCEL', state=state, table_index=count+offset, cursor_json=cursor,
                table_contract=cleanup.V13_TABLE_CONTRACT, not_before=rm.now(), created_at=rm.now(), updated_at=rm.now()))
        cleanup.migrate_v13_checkpoints(connection)
        rows = list(connection.execute(select(cleanup.checkpoints).order_by(cleanup.checkpoints.c.execution_id)).mappings())
        for row, (offset, cursor, _state, translate) in zip(rows, cases):
            assert row['table_index'] == count+offset+int(translate) and row['cursor_json'] == cursor
            assert row['table_contract'] == (cleanup.V14_TABLE_CONTRACT if translate else cleanup.V13_TABLE_CONTRACT)
        cleanup.migrate_v13_checkpoints(connection)
        assert list(connection.execute(select(cleanup.checkpoints).order_by(cleanup.checkpoints.c.execution_id)).mappings()) == rows


def test_fingerprint_large_history_uses_one_natural_epoch_primary_key_seek(model):
    if model.engine.dialect.name != 'postgresql': pytest.skip('PostgreSQL natural READ ONLY plan')
    with model.engine.begin() as connection:
        connection.execute(insert(pages.epochs), [dict(tenant_id=model.tenant, wave_id=i, entity_type='tasks', epoch='a'*32) for i in range(100, 20100)])
        connection.execute(text('ANALYZE console_report_history_epochs'))
    queries = []
    def capture(_c, _cu, sql, params, *_):
        if ' from console_report_history_epochs ' in ' '.join(sql.lower().split()): queries.append((sql, params))
    with model.engine.begin() as connection:
        connection.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(connection, 'before_cursor_execute', capture)
        try: assert pages.fingerprint(connection, rm.state(connection), 1, 'tasks')['epoch']
        finally: event.remove(connection, 'before_cursor_execute', capture)
        assert len(queries) == 1
        sql, params = queries[0]
        plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql, params).scalar()[0]['Plan']
        assert plan['Node Type'] in {'Index Scan', 'Index Only Scan'} and plan['Actual Rows'] == 1
        assert plan.get('Rows Removed by Filter', 0) == 0
        assert plan.get('Shared Hit Blocks', 0)+plan.get('Shared Read Blocks', 0) < 20
