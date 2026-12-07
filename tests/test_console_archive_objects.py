"""Exact archived-object pages over the existing Root, never original bodies."""
import asyncio
from datetime import timedelta
import json
import time

import pytest
from fastapi import HTTPException
from sqlalchemy import delete, event, select, text, update
from sqlalchemy.orm import Session, sessionmaker

from app import main, console_read_models as rm, console_read_panels as panels
from app import console_archive_objects as objects, console_archive_reads as reads
from app import console_archive_index as index, console_recovery_fragments as fragments
from test_console_archive_index import captured, indexed, finish, session
from test_console_wave_report_publication import enable_saved, enable_reader_for_test
from test_console_batch_driver import isolated_database_advisory_key


def guard(statements):
    def record(_connection, _cursor, statement, *_args):
        sql = ' '.join(statement.lower().split())
        statements.append(sql)
        assert not sql.startswith(('insert ', 'update ', 'delete ', 'create ', 'alter ')), sql
        assert not any(' from ' + table + ' ' in sql for table in ('objects', 'tasks', 'transfer_queue_items'))
        if ' from wave_recovery_snapshots ' in sql:
            assert not any(field in sql for field in fragments.FIELDS), sql
        assert not any(token in sql for token in ('count(', 'sum(', 'group by'))
    return record


def publish_for_test(value):
    """Real Root parent, synthetic rollout flag; the independent gate is tested below."""
    enable_saved(value)
    enable_reader_for_test(value.engine)


def test_slices_match_the_complete_saved_array_and_read_only_selected_spans(indexed):
    expected = json.loads(indexed.bodies['objects_json'])
    statements = []
    with indexed.engine.begin() as connection:
        if connection.dialect.name == 'postgresql':
            connection.execute(text('SET TRANSACTION READ ONLY'))
        observe = guard(statements)
        event.listen(connection, 'before_cursor_execute', observe)
        try:
            for limit, offset in ((1, 0), (2, 1), (1000, 0), (50, 2), (2, 11), (2, 12), (2, 2**62)):
                with reads.View(connection, rm.state(connection), 1) as view:
                    assert objects.page(view, limit=limit, offset=offset) == dict(
                        items=expected[offset:offset + limit], total=len(expected), limit=limit, offset=offset)
        finally:
            event.remove(connection, 'before_cursor_execute', observe)
    assert any('member_index >' in sql and 'order by' in sql and 'limit' in sql for sql in statements)
    assert not any('console_read_snapshots.payload_json' in sql or 'body_json' in sql for sql in statements)
    # The exact ledger PK supplies only the immutable bundle descriptor, not
    # the original bodies. Its bounded payload_json is required by View.
    packets = [sql for sql in statements if 'console_read_contributions.payload_json' in sql]
    assert packets and all('substr(' in sql for sql in packets)
    if indexed.engine.dialect.name == 'postgresql':
        assert not any(' offset ' in sql for sql in statements)


def test_long_unicode_keys_unknown_fields_and_duplicate_members_are_exact_not_previews(captured):
    name = 'files/' + 'á😀\\"\n' * 1900
    extra = dict(nested=[dict(sequence=n, note='preserved') for n in range(15)], nil=None, precise=2**60 + 7)
    item = '{"id":1,"key":' + json.dumps(name) + ',"extra":false,"extra":' + json.dumps(extra) + '}'
    tail = ','.join(json.dumps(dict(id=n, key='saved-' + str(n))) for n in range(2, 63))
    bodies = dict(captured.bodies, objects_json='[' + item + ',' + tail + ']')
    with captured.engine.begin() as connection:
        connection.execute(update(main.WaveRecoverySnapshot).values(**bodies))
        fragments.record(connection, 1, bodies, rm.now())
    rm.start_bootstrap(captured.engine, source_id=1)
    finish(captured)
    with captured.engine.begin() as connection, reads.View(connection, rm.state(connection), 1) as view:
        result = objects.page(view, limit=100)
    assert result['items'] == json.loads(bodies['objects_json'])
    assert result['items'][0]['key'] == name and result['items'][0]['extra'] == extra
    assert set(result) == {'items', 'total', 'limit', 'offset'}


def test_invalid_or_expired_budget_runs_no_sql(indexed):
    with indexed.engine.begin() as connection:
        view = reads.View(connection, rm.state(connection), 1)
        statements = []
        observe = guard(statements)
        event.listen(connection, 'before_cursor_execute', observe)
        try:
            for options in (dict(limit=True), dict(limit=0), dict(limit=1001), dict(offset=-1),
                            dict(offset=True), dict(offset=2**63), dict(max_bytes=True),
                            dict(max_bytes=0), dict(max_bytes=objects.MAX_BYTES + 1),
                            dict(deadline=True), dict(deadline=float('nan')), dict(deadline=float('inf')),
                            dict(deadline=10**1000)):
                with pytest.raises(ValueError):
                    objects.page(view, **options)
            with pytest.raises(rm.ArchivePending):
                objects.page(view, deadline=time.monotonic() - 1)
            assert not statements
        finally:
            event.remove(connection, 'before_cursor_execute', observe)


def test_physical_output_budget_is_explicit_and_does_not_read_oversize_members(indexed):
    with indexed.engine.begin() as connection:
        view = reads.View(connection, rm.state(connection), 1)
        statements = []
        observe = guard(statements)
        event.listen(connection, 'before_cursor_execute', observe)
        try:
            with pytest.raises(rm.ArchivePending):
                objects.page(view, limit=1, max_bytes=20)
        finally:
            event.remove(connection, 'before_cursor_execute', observe)
    assert not any(' from console_recovery_fragments ' in sql for sql in statements)


def test_missing_member_and_wrong_kind_are_not_silent_short_pages(indexed):
    with indexed.engine.begin() as connection:
        current = rm.state(connection)
        with reads.View(connection, current, 1) as view:
            artifact = view.document('objects_json')['artifact_id']
        base = (index.nodes.c.tenant_id == current['tenant_id'], index.nodes.c.artifact_id == artifact)
        for damage in ('member', 'kind'):
            transaction = connection.begin_nested()
            try:
                if damage == 'member':
                    connection.execute(delete(index.nodes).where(*base, index.nodes.c.parent_id == 1,
                                                                 index.nodes.c.member_index == 1))
                else:
                    connection.execute(update(index.nodes).where(*base, index.nodes.c.node_id == 1)
                                       .values(kind='object'))
                with reads.View(connection, current, 1) as view, pytest.raises(rm.ArchivePending):
                    objects.page(view, limit=3)
            finally:
                transaction.rollback()


def test_public_route_verifies_bounded_parent_and_never_reads_original_bodies(indexed, monkeypatch):
    publish_for_test(indexed)  # Synthetic parent gate; real rollout is tested separately.
    monkeypatch.setattr(rm, 'consume', lambda *_a, **_k: pytest.fail('GET consolidated'))
    statements = []
    observe = guard(statements)
    event.listen(indexed.engine, 'before_cursor_execute', observe)
    try:
        with Session(indexed.engine) as session:
            result = main.wave_objects(1, limit=2, offset=1, session=session)
            assert result == dict(items=json.loads(indexed.bodies['objects_json'])[1:3], total=12, limit=2, offset=1)
            if indexed.engine.dialect.name == 'postgresql':
                assert session.connection().get_isolation_level() == 'REPEATABLE READ'
                assert session.scalar(text('SHOW transaction_read_only')) == 'on'
    finally:
        event.remove(indexed.engine, 'before_cursor_execute', observe)
    parents = [sql for sql in statements if 'console_read_snapshots.payload_json' in sql]
    assert len(parents) == 1 and 'substr(' in parents[0]
    assert not any('body_json' in sql for sql in statements)
    assert not any(sql.startswith(('insert ', 'update ', 'delete ')) for sql in statements)


def test_enabled_missing_parent_or_index_never_falls_back_to_saved_blob(indexed):
    publish_for_test(indexed)
    with indexed.engine.connect() as connection:
        parent = dict(connection.execute(select(rm.snapshots).where(
            rm.snapshots.c.scope_type == 'ui/wave-report', rm.snapshots.c.scope_id == 1)).mappings().one())
    for damage in ('parent', 'index'):
        with indexed.engine.begin() as connection:
            current = rm.state(connection)
            if damage == 'parent':
                connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == 'ui/wave-report'))
            else:
                connection.execute(delete(index.heads).where(index.heads.c.tenant_id == current['tenant_id']))
        if damage == 'index':
            # Restore only the saved parent removed in the previous branch.
            # A GET must not repair the deliberately missing archive index.
            with indexed.engine.begin() as connection:
                connection.execute(rm.snapshots.insert().values(**parent))
        statements = []
        observe = guard(statements)
        event.listen(indexed.engine, 'before_cursor_execute', observe)
        try:
            with Session(indexed.engine) as session, pytest.raises(HTTPException) as error:
                main.wave_objects(1, limit=2, session=session)
            assert error.value.status_code == 503 and error.value.headers['Retry-After'] == '5'
        finally:
            event.remove(indexed.engine, 'before_cursor_execute', observe)
        assert not any(' from console_recovery_fragments ' in sql for sql in statements)


def test_explicit_parent_rollback_restores_original_dto_without_resetting_caller(indexed):
    publish_for_test(indexed)
    with indexed.engine.begin() as connection:
        connection.execute(update(rm.routes).where(rm.routes.c.route == 'wave-report').values(enabled=False))
    with Session(indexed.engine) as session:
        # An inherited transaction must never be rolled back by the probe.
        session.execute(text('SELECT 1'))
        transaction = session.get_transaction()
        assert objects.read(session, 1, limit=2, offset=0) is None
        assert session.get_transaction() is transaction
        assert main.wave_objects(1, limit=2, offset=1, session=session) == dict(
            items=json.loads(indexed.bodies['objects_json'])[1:3], total=12, limit=2, offset=1)
    if indexed.engine.dialect.name == 'postgresql':
        with Session(indexed.engine) as session:
            assert objects.read(session, 1, limit=2, offset=0) is None
            assert not session.in_transaction()
            assert session.connection().get_isolation_level() == 'READ COMMITTED'
            assert session.scalar(text('SHOW transaction_read_only')) == 'off'


def test_private_reference_bypasses_child_reader_without_any_query(indexed):
    with indexed.engine.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view:
        assert objects.read(view.session, 1, limit=2, offset=0) is None
    with Session(indexed.engine) as session:
        session.info['console_projection_validation'] = True
        assert objects.read(session, 1, limit=2, offset=0) is None and not session.in_transaction()


def test_real_saved_report_gate_enables_exact_child_and_inherited_rollback_wins(indexed):
    from app import console_wave_report_gate as gate
    from test_console_wave_report_publication import enable_saved
    enable_saved(indexed)
    approved = gate.configure_reader(indexed.engine, 1, promote=True)
    assert approved['matches'] and approved['promoted'] and approved['reference']['kind'] == 'SAVED'
    with Session(indexed.engine) as session:
        assert main.wave_objects(1, limit=3, offset=9, session=session) == dict(
            items=json.loads(indexed.bodies['objects_json'])[9:12], total=12, limit=3, offset=9)
    gate.configure_source(indexed.engine, 1)
    gate.configure_reader(indexed.engine, 1, demote=True)
    with Session(indexed.engine) as session:
        assert objects.read(session, 1, limit=2, offset=0) is None


@pytest.mark.parametrize('session', ['postgres'], indirect=True)
def test_actual_array_seek_plan_ignores_large_other_history(indexed, session):
    with indexed.engine.begin() as connection:
        current = rm.state(connection)
        with reads.View(connection, current, 1) as view:
            artifact = view.document('objects_json')['artifact_id']
        connection.execute(text('INSERT INTO console_archive_nodes '
            '(tenant_id,artifact_id,node_id,parent_id,member_index,kind,start,"end",items,chars) '
            "SELECT :tenant,:artifact,100000+id,50000,id,'number',0,1,NULL,NULL "
            'FROM generate_series(1,20000) id'), dict(tenant=current['tenant_id'], artifact=artifact))
        connection.execute(text('ANALYZE console_archive_nodes'))
    with indexed.engine.begin() as connection:
        connection.execute(text('SET TRANSACTION READ ONLY'))
        queries = []

        def record(_connection, _cursor, sql, parameters, *_args):
            if 'console_archive_nodes.member_index >' in sql:
                queries.append((sql, parameters))

        event.listen(connection, 'before_cursor_execute', record)
        try:
            with reads.View(connection, rm.state(connection), 1) as view:
                result = objects.page(view, limit=2, offset=9)
                assert result['items'] == json.loads(indexed.bodies['objects_json'])[9:11]
        finally:
            event.remove(connection, 'before_cursor_execute', record)
        assert len(queries) == 1
        for sql, parameters in queries:
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) ' + sql,
                                               parameters).scalar_one()[0]['Plan']
            assert sum(plan.get('Shared ' + name + ' Blocks', 0) for name in ('Hit', 'Read')) < 30
            while plan['Node Type'] == 'Limit':
                plan = plan['Plans'][0]
            assert plan['Node Type'] in {'Index Scan', 'Index Only Scan'}
            assert plan['Actual Rows'] <= 3 and plan.get('Rows Removed by Filter', 0) == 0


@pytest.mark.parametrize('session', ['postgres'], indirect=True)
def test_inherited_read_committed_is_not_reset_and_snapshot_accepts_concurrent_publication(indexed, session):
    publish_for_test(indexed)
    with Session(indexed.engine) as inherited:
        inherited.execute(text('SELECT 1'))
        transaction = inherited.get_transaction()
        with pytest.raises(HTTPException) as error:
            main.wave_objects(1, limit=2, session=inherited)
        assert error.value.status_code == 503
        assert inherited.get_transaction() is transaction
        assert inherited.connection().get_isolation_level() == 'READ COMMITTED'
    with Session(indexed.engine) as reader:
        reader.connection(execution_options=dict(isolation_level='REPEATABLE READ', postgresql_readonly=True))
        first = main.wave_objects(1, limit=2, session=reader)
        with indexed.engine.begin() as writer:
            writer.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type == 'ui/wave-report')
                           .values(version=rm.state(writer)['version'] + 1))
        assert main.wave_objects(1, limit=2, session=reader) == first
    with Session(indexed.engine) as fresh, pytest.raises(HTTPException) as error:
        main.wave_objects(1, limit=2, session=fresh)
    assert error.value.status_code == 503


@pytest.mark.parametrize('session', ['postgres'], indirect=True)
def test_authenticated_viewer_reads_exact_existing_route_without_write_permission(indexed, session, monkeypatch):
    from app.web_auth import load_web_auth_settings
    publish_for_test(indexed)
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({
        'RAIJIN_WEB_AUTH_MODE': 'local', 'RAIJIN_WEB_BIND_HOST': '127.0.0.1',
        'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED': 'false'}))
    monkeypatch.setattr(main, 'SessionLocal', sessionmaker(bind=indexed.engine))
    with Session(indexed.engine) as writer:
        user = main.ConsoleUser(username='object-viewer', password_hash='dummy', role='VIEWER')
        writer.add(user); writer.flush(); now = main.utcnow()
        writer.add(main.ConsoleSession(user_id=user.id, token_hash=main.hash_opaque_token('object-viewer'),
            csrf_hash=main.hash_opaque_token('csrf'), last_seen_at=now,
            idle_expires_at=now + timedelta(minutes=5), expires_at=now + timedelta(hours=1)))
        writer.commit()

    def request_session():
        with Session(indexed.engine) as reader:
            yield reader

    previous = dict(main.app.dependency_overrides)
    main.app.dependency_overrides[main.get_session] = request_session

    async def requests():
        import httpx
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://testserver') as client:
            path = '/api/waves/1/objects?limit=2&offset=1'
            anonymous = await client.get(path)
            client.cookies.set(main.CONSOLE_SESSION_COOKIE, 'object-viewer')
            return anonymous, await client.get(path), await client.get('/api/waves/999/objects?limit=2')

    try:
        anonymous, valid, missing = asyncio.run(requests())
    finally:
        main.app.dependency_overrides.clear(); main.app.dependency_overrides.update(previous)
    assert anonymous.status_code == 401 and missing.status_code == 404
    assert valid.status_code == 200, valid.text
    assert valid.json() == dict(items=json.loads(indexed.bodies['objects_json'])[1:3], total=12, limit=2, offset=1)
    assert valid.headers['Cache-Control'] == 'no-store'
