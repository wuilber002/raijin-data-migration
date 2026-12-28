"""Bounded local PostgreSQL plan checks; synthetic metadata, no provider calls."""
import json
from datetime import timedelta
from types import SimpleNamespace

import pytest
from fastapi.responses import Response
from sqlalchemy import event, insert, select, text, update
from sqlalchemy.orm import sessionmaker

from test_maintenance_http import http_runtime  # Initializes isolated application settings.
from app import main, console_read_models as rm, console_read_panels as panels, console_project_summary_pages as project_pages
from test_console_pipeline_statistics import pipeline_postgres, pricing_postgres


def test_managed_import_at_key_limit_uses_one_narrow_read_per_batch(pricing_postgres,record_property):
    from time import perf_counter

    engine=pricing_postgres
    main.Base.metadata.create_all(engine)
    factory=sessionmaker(bind=engine)
    count=main.PRIORITIZED_WAVE_IMPORT_MAX_ITEMS
    with factory.begin() as session:
        session.add(main.Source(id=34,name='load-preview',s3_bucket='preview',
            destination_bucket='dest',aws_region='us-east-1'))
        session.flush()
        for start in range(0,count,1000):
            session.execute(insert(main.ObjectRecord.__table__),[
                dict(id=i+1,source_id=34,object_key=f'key-{i}',size_bytes=8,state='DISCOVERED')
                for i in range(start,min(count,start+1000))])
        session.execute(text('ANALYZE objects'))
    payload=main.PrioritizedWaveImport(content='\n'.join(f's3://preview/key-{i}' for i in range(count)),
        max_bytes=8000,restore_days=3,restore_tier='BULK')
    with engine.connect() as connection:
        connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        queries=[]
        def capture(_conn,_cursor,sql,*_args):
            queries.append(' '.join(sql.lower().split()))
        event.listen(connection,'before_cursor_execute',capture)
        with factory(bind=connection) as session:
            started=perf_counter()
            result=main.preview_prioritized_wave_import(34,payload,session=session,managed_read=True)
            record_property('import_seconds',round(perf_counter()-started,3))
            record_property('import_sql',len(queries))
            assert result['objects']==count and result['bytes']==8*count
            assert result['estimated_waves']==(count+999)//1000
            assert not any(isinstance(item,main.ObjectRecord) for item in session.identity_map.values())
        batches=[sql for sql in queries if ' from objects ' in sql]
        assert len(batches)==(count+499)//500
        assert all('objects.destination_object_key' not in sql and 'import_discovery_holds' in sql
                   and 'import_pipeline_items' in sql for sql in batches)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_publication_switch_is_one_read_and_never_reuses_previous_owner(backend, request):
    from sqlalchemy import create_engine
    engine = (request.getfixturevalue('pricing_postgres') if backend == 'postgres'
              else create_engine('sqlite+pysqlite:///:memory:'))
    with engine.begin() as connection:
        rm.control.create(connection)
        rm.routes.create(connection)
        statements = []
        event.listen(connection, 'before_cursor_execute',
                     lambda _conn, _cursor, sql, *_: statements.append(sql))

        def check(expected):
            statements.clear()
            assert rm.enabled_wave_sources(connection, [24, 25]) == expected
            assert len(statements) == 1
            for identity in (24, 25):
                statements.clear()
                assert rm.route_enabled(connection, 'waves', identity, fallback_global=True) == (identity in expected)
                assert len(statements) == 1

        check(set())
        connection.execute(insert(rm.control).values(id=1, tenant_id='initial', capture_enabled=True,
            baseline_complete=True, state='SHADOW', generation=1, version=1,
            updated_at=rm.now(), consecutive_failures=0))
        connection.execute(insert(rm.routes), [
            dict(tenant_id=owner, route='waves', scope_id=scope, enabled=enabled,
                 verified_version=1, verified_at=rm.now())
            for owner, scope, enabled in [('initial', 0, True), ('initial', 24, False), ('next', 24, True)]])
        check({25})
        assert not rm.route_enabled(connection, 'waves', 25)
        connection.execute(update(rm.control).values(capture_tenant_id='next'))
        check({24})
        assert rm.route_enabled(connection, 'waves', 24)
        connection.execute(update(rm.control).values(capture_tenant_id=''))
        check({25})


def test_project_wave_page_many_sources(pricing_postgres):
    from statistics import median
    from time import perf_counter

    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        rm.install(connection)
    factory = sessionmaker(bind=engine)
    with factory.begin() as session:
        project = main.MigrationProject(name='many')
        sources = [main.Source(name=f's-{i:04d}', s3_bucket=f'b-{i}', aws_region='us-east-1',
                               destination_bucket='dest', migration_project=project) for i in range(250)]
        session.add_all([main.RuntimeSettings(id=1), *sources])
        session.flush()
        pid = project.id
        ids = [source.id for source in sources[:200]]
        session.add_all([main.Wave(source_id=i, name=f'w-{i}', max_bytes=100,
                                   restore_days=1, restore_tier='BULK') for i in reversed(ids)])
    times = []
    for _ in range(4):
        with factory.begin() as session:
            session.execute(text('SET TRANSACTION READ ONLY'))
            queries = []
            event.listen(session.connection(), 'before_cursor_execute',
                         lambda conn, cursor, sql, *args: queries.append(sql.lower()))
            start = perf_counter()
            page = main.list_project_waves(pid, operational=True, managed_read=True, limit=100, session=session)
            times.append((perf_counter()-start)*1000)
            assert [row['source_id'] for row in page['waves']] == ids[:100]
            assert page['statistics_unavailable_sources'] == ids[:100]
            assert all(row['objects'] is None for row in page['waves'])
            assert len(page['sources']) == 200
            assert not any('from objects' in sql for sql in queries)
    print(f'PROJECT_PAGE queries={len(queries)} median_ms={median(times[1:]):.2f}')
    assert len(queries) <= 10
    with factory.begin() as session:
        session.execute(text('SET TRANSACTION READ ONLY'))
        last = main.list_project_waves(pid, operational=True, managed_read=True, limit=100,
                                       session=session, **page['next_page'])
        assert [row['source_id'] for row in last['waves']] == ids[100:]
        assert last['next_page'] is None
    with engine.begin() as connection:
        current = rm.state(connection)
        for scope, enabled in [(0, True), (ids[0], False)]:
            rm._upsert(connection, rm.routes, dict(tenant_id=rm.route_owner(current), route='waves',
                scope_id=scope, enabled=enabled, verified_version=current['version'], verified_at=rm.now()),
                ('tenant_id', 'route', 'scope_id'), ('enabled', 'verified_version', 'verified_at'))
        assert rm.enabled_wave_sources(connection, ids[:2]) == {ids[1]}
        connection.execute(update(rm.control).values(baseline_complete=True))
        for row in page['waves']:
            rm._store(connection, current, 'ui/waves', row['source_id'], current['version'],
                      {'items': [dict(id=row['id'], objects=row['id'], bytes=10)]})
    times = []
    for _ in range(4):
        with factory.begin() as session:
            session.execute(text('SET TRANSACTION READ ONLY'))
            queries = []
            event.listen(session.connection(), 'before_cursor_execute',
                         lambda conn, cursor, sql, *args: queries.append(sql.lower()))
            start = perf_counter()
            published = main.list_project_waves(pid, operational=True, managed_read=True, limit=100, session=session)
            times.append((perf_counter()-start)*1000)
            assert published['statistics_unavailable_sources'] == ids[:1]
            assert published['waves'][0]['objects'] is None
            assert [row['objects'] for row in published['waves'][1:]] == [row['id'] for row in page['waves'][1:]]
            assert not any('from objects' in sql for sql in queries)
    print(f'PROJECT_PUBLISHED queries={len(queries)} median_ms={median(times[1:]):.2f}')
    assert len(queries) <= 24
    with engine.begin() as connection:
        tenant = current['tenant_id']
        rm.membership.prepare(connection, tenant)
        connection.execute(update(rm.membership.checkpoint).where(
            rm.membership.checkpoint.c.tenant_id == tenant).values(ready=True))
        connection.execute(insert(rm.membership.pending).values(tenant_id=tenant, entity_id=12345,
            source_id=ids[1], previous_source_id=ids[2], queued_at=rm.now()))
        connection.execute(insert(rm.facts.panel_jobs).values(tenant_id=tenant, family='waves',
            scope_id=ids[3], queued_at=rm.now(), due_at=rm.now(), attempts=1,
            error_code='ARCHIVE_PENDING', requested_version=current['version']))
    with factory.begin() as session, panels.observe_http_reads() as reads:
        session.execute(text('SET TRANSACTION READ ONLY'))
        main.list_project_waves(pid, operational=True, managed_read=True, limit=100, session=session)
        assert len(reads) == 99
        assert all('MEMBERSHIP_CHANGES_PENDING' in info['reason_codes'] for info in reads[:2])
        assert 'ARCHIVE_PENDING' in reads[2]['reason_codes']
        assert 'MEMBERSHIP_CHANGES_PENDING' not in reads[2]['reason_codes']
        assert 'ARCHIVE_PENDING' not in reads[3]['reason_codes']
    with factory.begin() as session:
        extra = main.Wave(source_id=ids[1], name='second', max_bytes=100,
                          restore_days=1, restore_tier='BULK')
        session.add(extra)
        session.flush()
        expected = [page['waves'][1]['id'], extra.id]
        rm._store(session.connection(), current, 'ui/waves', ids[1], current['version'],
                  {'items': [dict(id=i, objects=i, bytes=10) for i in expected]})
    with factory.begin() as session:
        session.execute(text('SET TRANSACTION READ ONLY'))
        mixed = main.list_project_waves(pid, operational=True, managed_read=True, limit=4, session=session)
        assert [w['objects'] for w in mixed['waves']] == [None, *expected, page['waves'][2]['id']]
        second = main.list_project_waves(pid, operational=True, managed_read=True, limit=2,
                                        after_source=ids[1], after_id=expected[0], session=session)
        assert [w['objects'] for w in second['waves']] == [expected[1], page['waves'][2]['id']]

    revoked = []
    def revoke(_conn, _cursor, sql, *_args):
        if 'AS body' in sql and 'console_read_snapshots' in sql and not revoked:
            with engine.begin() as writer:
                writer.execute(insert(rm.routes).values(tenant_id=rm.route_owner(current), route='waves',
                    scope_id=ids[1], enabled=False, verified_version=current['version'], verified_at=rm.now()))
            revoked.append(True)
    with factory.begin() as session:
        session.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(session.connection(), 'after_cursor_execute', revoke)
        waiting = main.list_project_waves(pid, operational=True, managed_read=True, limit=4, session=session)
        assert revoked and waiting.status_code == 202
    with factory.begin() as session:
        refreshed = main.list_project_waves(pid, operational=True, managed_read=True, limit=4, session=session)
        assert [w['objects'] for w in refreshed['waves']] == [None, None, None, page['waves'][2]['id']]


def test_project_wave_large_points(pricing_postgres):
    """Project GET across indexed publications, including the last partial block."""
    from statistics import median
    from time import perf_counter

    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        rm.install(connection)
    factory = sessionmaker(bind=engine)
    with factory.begin() as session:
        project = main.MigrationProject(name='large')
        session.add_all([project, main.RuntimeSettings(id=1)])
        session.flush()
        pid = project.id
        conn = session.connection()
        conn.execute(update(rm.control).values(baseline_complete=True))
        current = rm.state(conn)
        conn.execute(insert(rm.routes).values(tenant_id=rm.route_owner(current), route='waves',
            scope_id=0, enabled=True, verified_version=current['version'], verified_at=rm.now()))
        for source in (24, 25):
            session.add(main.Source(id=source, name=f's-{source}', migration_project_id=pid,
                s3_bucket=f's-{source}', destination_bucket='dest', aws_region='us-east-1'))
            session.flush()
            base = (source-24)*10037
            items = [dict(id=i, objects=3*i, bytes=i*32768, transferred_objects=i,
                          transferred_bytes=i*4096, status='TRANSFER_DRAINING',
                          restore_timing=dict(restore_elapsed_seconds=i))
                     for i in range(base+1, base+10038)]
            for start in range(0, len(items), 1000):
                session.execute(insert(main.Wave), [dict(id=w['id'], source_id=source,
                    name=str(w['id']), max_bytes=1, restore_days=1, restore_tier='BULK')
                    for w in items[start:start+1000]])
            rm._store(conn, current, 'ui/waves', source, current['version'], {'items': items})
        conn.execute(text('CREATE INDEX test_wave_page ON waves(source_id,id)'))
        conn.execute(text('ANALYZE waves'))
    for after in (9850, 9950):
        times = []
        for _ in range(4):
            with factory.begin() as session:
                session.execute(text('SET TRANSACTION READ ONLY'))
                queries = []
                event.listen(session.connection(), 'before_cursor_execute',
                             lambda conn, cursor, sql, *args: queries.append(sql.lower()))
                start = perf_counter()
                page = main.list_project_waves(pid, operational=True, managed_read=True, limit=100,
                                               after_source=24, after_id=after, session=session)
                times.append((perf_counter()-start)*1000)
                assert [(w['id'], w['objects']) for w in page['waves']] == [
                    (i, 3*i) for i in range(after+1, after+101)]
                assert page['next_page'] == dict(after_source=24 if after == 9850 else 25, after_id=after+100)
                assert not any('from objects' in sql for sql in queries)
                assert all('substr(' in sql for sql in queries if 'console_read_snapshots.payload_json' in sql)
        print(f'PROJECT_LARGE after={after} queries={len(queries)} median_ms={median(times[1:]):.2f}')
        assert len(queries) <= (28 if after == 9850 else 25)
        assert sum('substr(console_read_snapshots.payload_json' in sql and 'case when' not in sql
                   for sql in queries) == (1 if after == 9850 else 2)

    # Replace both sources after selection but before reading the first indexed body.
    fired = []
    def replace(_conn, _cur, sql, *_args):
        if fired or 'substr(console_read_snapshots.payload_json' not in sql or 'CASE WHEN' in sql:
            return
        fired.append(True)
        with engine.begin() as writer:
            version = current['version']+1
            writer.execute(update(rm.control).where(rm.control.c.id == 1).values(version=version))
            for source in (24, 25):
                base = (source-24)*10037
                rm._store(writer, rm.state(writer), 'ui/waves', source, version,
                          {'items': [dict(id=i, objects=5*i) for i in range(base+1, base+10038)]})

    with factory.begin() as session:
        session.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(session.connection(), 'before_cursor_execute', replace)
        page = main.list_project_waves(pid, operational=True, managed_read=True, limit=100,
                                       after_source=24, after_id=9950, session=session)
        assert fired
        assert [row['objects'] for row in page['waves']] == [5*i for i in range(9951, 10051)]


def _nodes(node):
    yield node
    for child in node.get('Plans',[]):
        yield from _nodes(child)


def test_operations_fixed_windows_and_task_roles(pricing_postgres, monkeypatch):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    monkeypatch.setattr(main.console_read_admission, 'read_projection', lambda *_a, **_kw: None)
    fixed = rm.now()
    monkeypatch.setattr(main, 'utcnow', lambda: fixed)
    threshold = 16 * 1024**2
    with factory.begin() as session:
        session.add(main.RuntimeSettings(id=1))
        for idx in (1, 2):
            source = main.Source(name=f's-{idx}', s3_bucket=f'b-{idx}', destination_bucket='dest',
                aws_region='us-east-1', migration_project=main.MigrationProject(id=idx, name=f'p-{idx}'))
            wave = main.Wave(source=source, name=f'w-{idx}', max_bytes=100, restore_days=1, restore_tier='BULK')
            session.add(wave)
            session.flush()
            for kind, state in [('POLL_RESTORE','RUNNING'), ('SUBMIT_BATCH_RESTORE','RUNNING'),
                                ('VERIFY_WAVE','RUNNING'), ('VERIFY_WAVE','READY')]:
                session.add(main.Task(wave_id=wave.id, kind=kind, state=state))
            for n, (age, size) in enumerate([(15, threshold), (1, threshold+1), (15.001, 7000),
                                              (300, 8000), (300.001, 9000)]):
                session.add(main.ObjectRecord(source_id=source.id, wave_id=wave.id, object_key=f'k-{n}',
                    state='TRANSFERRED', size_bytes=size, transferred_at=fixed-timedelta(seconds=age)))
    for project_id, factor in [(1,1), (None,2)]:
        with factory.begin() as session:
            session.execute(text('SET TRANSACTION READ ONLY'))
            result = main.operations_overview(session, project_id)
            activity = result['activity']
            assert activity['transfer_files'] == 4*factor
            assert activity['transfer_bytes'] == (2*threshold+15001)*factor
            assert activity['transfer_live_mbps'] == round(threshold*factor*8/15/1_000_000, 2)
            roles = result['workers']['raikou']['roles']
            assert roles['restore']['busy'] == 2*factor and roles['audit']['busy'] == factor
            assert result['tasks']['RUNNING'] == 3*factor and result['tasks']['READY'] == factor


def test_discovery_builder_bounds_head_and_history_across_sources(pricing_postgres, monkeypatch):
    from fastapi.encoders import jsonable_encoder

    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    stamp = rm.now()
    monkeypatch.setattr(main, 'utcnow', lambda: stamp)
    with engine.begin() as connection:
        rm.facts.facts.create(connection, checkfirst=True)
        connection.execute(insert(main.MigrationProject), [dict(id=n, name=f'p-{n}') for n in (1, 2)])
        connection.execute(insert(main.Source), [
            dict(id=n, name=f's-{n}', s3_bucket=f'b-{n}', aws_region='us-east-1',
                 destination_bucket='dest', migration_project_id=1 if n <= 100 else 2)
            for n in range(1, 103)])
        connection.execute(insert(main.DiscoveryJob), [
            dict(id=n*1000+i, source_id=n, available_at=stamp, created_at=stamp,
                 state=('FAILED' if i != 200 else 'RUNNING' if n in (99, 101) else
                        'READY' if n in (8, 17) else 'SUCCEEDED'))
            for n in range(1, 102) for i in range(1, 201)])
        connection.execute(text("""INSERT INTO console_read_facts
            (tenant_id, entity_type, entity_id, source_id, attempted, pending, scheduled, expiry_accounted)
            SELECT 'test','discovery_jobs',id,source_id,false,false,false,false FROM discovery_jobs"""))
        connection.execute(text('ANALYZE console_read_facts'))
        connection.execute(text('ANALYZE discovery_jobs'))
    for scope in (None, 1, 2):
        with factory() as session:
            expected = main.discovery_queue(session=session, project_id=scope)
        with engine.connect() as connection:
            statements = []
            def record(_conn, _cur, sql, params, *_args):
                statements.append((sql, params))
            with panels.building(connection, 'test') as view:
                event.listen(connection, 'before_cursor_execute', record)
                actual = main.discovery_queue(session=view.session, project_id=scope)
                event.remove(connection, 'before_cursor_execute', record)
            assert jsonable_encoder(actual) == jsonable_encoder(expected)
            assert all(len(row['history']) == 20 for row in actual)
            print(f'discovery scope={scope} sql={len(statements)}')
            assert len(statements) <= 2 + int(scope is not None)
            for sql, params in statements:
                if 'console_read_facts' not in sql:
                    continue
                plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, FORMAT JSON) '+sql, params).scalar_one()
                scans = [node for node in _nodes(plan[0]['Plan'])
                         if node.get('Relation Name') in ('console_read_facts', 'discovery_jobs')]
                assert scans and all(node['Node Type'] in ('Index Scan', 'Index Only Scan')
                                     and node['Actual Rows'] <= 20 for node in scans), scans
    # Ownership can change while the captured fact still points to the old
    # source. Neither a top-level row nor a history detail may leak across it.
    with engine.begin() as connection:
        connection.execute(update(main.DiscoveryJob).where(main.DiscoveryJob.id.in_([99200, 8199]))
                           .values(source_id=101, error='foreign detail'))
        with panels.building(connection, 'test') as view:
            actual = main.discovery_queue(session=view.session, project_id=1)
            assert 99 not in {item['source_id'] for item in actual}
            assert 8 in {item['source_id'] for item in actual}
            assert 'foreign detail' not in json.dumps(jsonable_encoder(actual))


def test_dashboard_reader_switch_same_workload_and_rollback(pipeline_postgres, monkeypatch, record_property):
    """Measure endpoint work, not HTTP latency. No production routes participate."""
    from time import perf_counter
    from fastapi.encoders import jsonable_encoder
    from test_console_read_models import settle
    from test_console_transfer_read_model import seed

    engine, factory, project, source = pipeline_postgres
    now = rm.now()
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    wave_id = seed(factory, project, source, now)
    with factory.begin() as session:
        session.add(main.DiscoveryJob(source_id=source, state='RUNNING', created_at=now))
        session.add(main.Task(wave_id=wave_id, kind='VERIFY_WAVE', state='RUNNING',
                              created_at=now, available_at=now))
        session.execute(insert(main.ObjectRecord.__table__), [
            dict(source_id=source, wave_id=wave_id, object_key=f'sample-{n}', size_bytes=n+1,
                 storage_class='STANDARD', state='DISCOVERED') for n in range(64)])
    settle(engine, max_turns=200)
    readers = {'operations': main.operations_route, 'transfer-queue': main.transfer_queue,
               'active-operations': main.active_operations, 'discovery-queue': main.discovery_queue,
               'deep-audits': main.deep_audits, 'observability': main.observability}
    assert set(readers) == set(panels.GLOBAL_OPERATIONAL_PANELS)

    def measure(family, mode, count):
        timings, queries = [], []
        previous = None
        for turn in range(count + 1):
            request = SimpleNamespace(state=SimpleNamespace())
            with engine.connect() as connection:
                connection.exec_driver_sql('SET TRANSACTION READ ONLY')
                statements = []
                def capture(_conn, _cur, sql, *_args):
                    statements.append(' '.join(sql.lower().split()))
                event.listen(connection, 'before_cursor_execute', capture)
                with factory(bind=connection) as session:
                    start = perf_counter()
                    response = readers[family](session=session, managed_read=True, request=request)
                    result = jsonable_encoder(response)
                    elapsed = (perf_counter() - start) * 1000
            assert request.state.raijin_reader_mode == mode, family
            assert request.state.raijin_reader_scope == 'GLOBAL'
            if mode == 'PERSISTED':
                assert len(statements) <= {
                    'operations': 11, 'transfer-queue': 10, 'active-operations': 8,
                    'discovery-queue': 7, 'deep-audits': 10, 'observability': 11,
                }[family], (family, statements)
                if family != 'discovery-queue':  # This endpoint returns the list, not the envelope.
                    assert result.pop('read_model')['availability'] == 'AVAILABLE'
                assert not any(token in sql for sql in statements for token in (
                    'from objects ', 'join objects ', 'from tasks ', 'from transfer_queue_items ',
                    'from events ', 'from console_read_cells ')), (family, statements)
            if family in ('operations', 'observability'):
                assert result.pop('disk')
            if family == 'operations':
                assert 'raijin_uptime' in result
                result.pop('raijin_uptime')  # Monotonic runtime is independent of panel ownership.
            if turn:
                assert result == previous, family
                timings.append(elapsed)
                queries.append(len(statements))
            previous = result
        if count >= 20:
            from math import ceil
            p95 = round(sorted(timings)[ceil(.95 * count) - 1], 2)
            record_property(f'{family}_{mode}_p95_ms', p95)
            record_property(f'{family}_{mode}_max_sql', max(queries))
            print(f'{family} {mode}: n={count} p95_ms={p95} max_sql={max(queries)}')
        # PostgreSQL may return the same instant with a different UTC offset.
        return panels._canonical(previous)

    for family in readers:
        expected = measure(family, 'LEGACY', 20)
        proof = panels.configure_reader(engine, family, 0)
        assert proof['matches'] and not proof['promoted'], family
        assert panels.configure_reader(engine, family, 0, promote=True)['promoted']
        assert measure(family, 'PERSISTED', 20) == expected, family
        assert not panels.configure_reader(engine, family, 0, demote=True)['enabled']
        assert measure(family, 'LEGACY', 1) == expected, family


def test_queue_groups_restore_timing_across_live_waves(pricing_postgres, monkeypatch):
    from test_console_transfer_read_model import seed
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(main.console_read_admission, "read_projection", lambda *_a, **_kw: None)
    fixed = rm.now()
    monkeypatch.setattr(main, "utcnow", lambda: fixed)
    with factory.begin() as session:
        project = main.MigrationProject(name="queue-project")
        source = main.Source(name="queue-source", s3_bucket="queue-test", aws_region="us-east-1",
                             destination_bucket="dest", migration_project=project)
        session.add_all([source, main.RuntimeSettings(id=1)])
        session.flush()
    seed(factory, project.id, source.id, fixed)
    with factory.begin() as session:
        for n in range(10):
            owner = main.Source(name=f"queue-{n}", s3_bucket=f"queue-{n}", aws_region="us-east-1",
                                destination_bucket="dest", migration_project_id=project.id)
            wave = main.Wave(source=owner, name=f"empty-{n}", max_bytes=100,
                             restore_days=3, restore_tier="BULK", status="RESTORING")
            session.add(wave)
            session.flush()
            session.add(main.Task(wave_id=wave.id, kind="POLL_RESTORE", state="READY", available_at=fixed))
    statements = []
    def capture(_connection, _cursor, sql, *_args):
        statements.append(" ".join(sql.lower().split()))
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            session.execute(text('SET TRANSACTION READ ONLY'))
            result = main.transfer_queue(session=session)
            queue_count = len(statements)
            sources = [sql for sql in statements if 'from sources where sources.id =' in sql]
            overview = main.operations_overview(session=session)
            print(f'QUEUE queries={queue_count} individual_sources={len(sources)} OPERATIONS queries={len(statements)-queue_count}')
            assert not sources
            assert queue_count <= 32 and len(statements)-queue_count <= 12
            assert sum('from restore_attempts' in sql for sql in statements) == 1
            assert sum('group by transfer_queue_items.source_id, transfer_queue_items.state' in sql
                       for sql in statements) == 1
            controls = result['transfer_controls']
            assert controls['projects'][str(project.id)]['active_items'] == 3
            assert controls['sources'][str(source.id)]['active_items'] == 3
            assert controls['sources'][str(source.id)]['failed_items'] == 1
            assert sum(row['failed_items'] for row in controls['sources'].values()) == 1
            assert sum(w['restore']['batch_progress']['expected'] for w in result['waves']) == 5
            assert overview['sources'] == 11
            assert {w['source_name'] for w in result['waves']} == {'queue-source', *(f'queue-{n}' for n in range(10))}
            del statements[queue_count:]
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert sorted(w["restore"]["requested_objects"] for w in result["waves"]) == [0]*10 + [6]
    assert result["continuous_lane"]["handoff_reservations"] == 1
    assert sum("min(objects.restore_requested_at)" in sql for sql in statements) == 1
    # The per-wave snapshot excludes paused waves; it cannot share the global scope.
    waits = [sql for sql in statements if "min(transfer_queue_items.available_at)" in sql]
    assert len(waits) == 2
    assert sum("group by transfer_queue_items.wave_id" in sql for sql in waits) == 1
    assert sum("group by transfer_queue_items.priority_band" in sql for sql in waits) == 1


def test_source_without_validation_skips_change_history_in_postgres(pricing_postgres, monkeypatch):
    engine=pricing_postgres
    main.Base.metadata.create_all(engine)
    factory=sessionmaker(bind=engine,expire_on_commit=False)
    monkeypatch.setattr(main.console_read_admission,'read_projection',lambda *_args,**_kwargs:None)
    with factory.begin() as session:
        source=main.Source(name='no-validation',s3_bucket='source',aws_region='us-east-1',destination_bucket='dest')
        session.add(source);session.flush();source_id=source.id
        session.execute(insert(main.DiscoveryChange),[dict(source_id=source_id,object_key=f'key-{i}',change_type='MODIFIED') for i in range(2000)])
    statements=[]
    def capture(_connection,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        with factory() as session:
            result=main.source_summary(source_id,session,operational=True)
            assert result['destination_validation']['current_for_modified_changes'] is False
    finally:
        event.remove(engine,'before_cursor_execute',capture)
    assert not any('from discovery_changes' in sql for sql in statements)


def test_managed_source_change_read_is_bounded_and_unknown_if_truncated(pricing_postgres, monkeypatch):
    engine=pricing_postgres
    main.Base.metadata.create_all(engine)
    factory=sessionmaker(bind=engine,expire_on_commit=False)
    monkeypatch.setattr(main.console_read_admission,'read_projection',lambda *_args,**_kwargs:None)
    monkeypatch.setattr(main.console_read_admission,'try_admit',lambda *_args,**_kwargs:True)
    monkeypatch.setattr(main.console_read_panels,'current',lambda *_args:None)
    now=main.utcnow()
    with factory.begin() as session:
        source=main.Source(name='bounded-changes',s3_bucket='source',aws_region='us-east-1',
            destination_bucket='dest',destination_validation_at=now)
        session.add(source);session.flush();source_id=source.id
        session.execute(insert(main.DiscoveryChange),[dict(source_id=source_id,object_key=f'key-{i}',
            change_type='MODIFIED' if i==0 else 'ADDED',detected_at=now-timedelta(seconds=5000-i)) for i in range(5000)])
    statements=[]
    def capture(_connection,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        with factory() as session:
            session.info['console_projection_validation']=True
            result=main.source_summary(source_id,session,operational=True,managed_read=True)
            assert result['destination_validation']['current_for_modified_changes'] is None
    finally:
        event.remove(engine,'before_cursor_execute',capture)
    assert any('from discovery_changes' in sql and 'limit' in sql for sql in statements)
    assert not any('max(discovery_changes.detected_at)' in sql for sql in statements)
    with engine.begin() as connection:
        connection.execute(text('SET LOCAL enable_seqscan=off'))
        connection.execute(text('SET LOCAL enable_bitmapscan=off'))
        plan=connection.execute(text('EXPLAIN (ANALYZE, FORMAT JSON) SELECT change_type,reprocessed_object_id,detected_at '
            'FROM discovery_changes WHERE source_id>=:source AND source_id<=:source '
            'ORDER BY source_id DESC,detected_at DESC LIMIT 257'), {'source':source_id}).scalar_one()
        nodes=list(_nodes(plan[0]['Plan']))
        assert any(node.get('Node Type')=='Index Scan' and node.get('Index Name')=='ix_discovery_changes_source_detected' for node in nodes)
        assert nodes[0]['Actual Rows']==257


def test_pending_change_fact_uses_partial_index_under_nonpending_history(pricing_postgres):
    from app import console_read_facts as facts
    engine=pricing_postgres
    facts.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(text("""INSERT INTO console_read_facts
            (tenant_id,entity_type,entity_id,source_id,attempted,pending,scheduled,expiry_accounted,observed_at)
            SELECT 'test','discovery_changes',n,1,false,false,false,false,now()-n*interval '1 second'
            FROM generate_series(1,5000) AS n"""))
        connection.execute(text("""INSERT INTO console_read_facts
            (tenant_id,entity_type,entity_id,source_id,attempted,pending,scheduled,expiry_accounted,observed_at)
            VALUES ('test','discovery_changes',5001,1,false,true,false,false,now()-interval '1 day')"""))
        connection.execute(text('ANALYZE console_read_facts'))
        assert facts.edge(connection,'test','discovery_changes','source',1,'observed_at',last=True,pending=True) is not None
        plan=connection.execute(text("""EXPLAIN (ANALYZE, FORMAT JSON) SELECT observed_at FROM console_read_facts
            WHERE tenant_id='test' AND entity_type='discovery_changes' AND source_id=1
            AND observed_at IS NOT NULL AND pending IS TRUE ORDER BY observed_at DESC LIMIT 1""")).scalar_one()
        nodes=list(_nodes(plan[0]['Plan']))
        assert any(node.get('Index Name')=='ix_console_facts_pending_change' for node in nodes)
        assert nodes[0]['Actual Rows']==1


def test_legacy_wave_list_single_inventory_pass_matches_tier_forecast(pricing_postgres):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    stamp = main.utcnow()
    with factory.begin() as session:
        session.add(main.Source(id=24, name='mixed', s3_bucket='source', destination_bucket='dest', aws_region='us-east-1'))
        session.flush()
        for identity, tier, status in [(1,'BULK','RESTORED'), (2,'BULK','COMPLETED'),
                                       (3,'STANDARD','RESTORING'), (4,'STANDARD','VERIFIED'),
                                       (5,'STANDARD','PLANNED'), (6,'STANDARD','TRANSFER_DRAINING')]:
            session.add(main.Wave(id=identity, source_id=24, name=f'wave-{identity}', status=status,
                                  max_bytes=1000, restore_days=1, restore_tier=tier))
        session.flush()
        for index, (wave, request, restored) in enumerate([
                (1,0,None), (1,10,20), (1,None,70), (2,0,None), (2,10,5),
                (3,0,10), (4,0,10), (6,1,4), (6,1,7)]):
            session.add(main.ObjectRecord(source_id=24, wave_id=wave, object_key=f'key-{index}',
                size_bytes=10, state=main.ObjectState.RESTORED,
                restore_requested_at=stamp+timedelta(seconds=request) if request is not None else None,
                restored_at=stamp+timedelta(seconds=restored) if restored is not None else None))
    with factory() as session:
        connection = session.connection()
        connection.execute(text('SET TRANSACTION READ ONLY'))
        expected = {tier:main.observed_restore_forecast_seconds(session,24,tier)[2]
                    for tier in ('BULK','STANDARD')}
        assert expected == {'BULK':1,'STANDARD':2}
        queries = []
        def capture(_conn, _cur, sql, *_args):
            if 'FROM objects ' in sql or 'JOIN objects ' in sql:
                queries.append(sql)
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            rows = main.list_waves(24, session)
        finally:
            event.remove(connection, 'before_cursor_execute', capture)
        assert len(queries) == 1
        assert len(rows) == 6
        assert all(row['restore_forecast_samples']==expected[row['restore_tier']] for row in rows)
        assert rows[0]['restore_timing']['restore_elapsed_seconds'] == 20
        assert rows[4]['restore_timing'] == {} and rows[4]['can_delete']
        assert not rows[0]['can_delete'] and rows[0]['objects'] == 3


def test_wave_builder_batches_indexed_dates_and_preserves_calibration(pricing_postgres, record_property):
    from time import perf_counter
    from app import console_read_facts as facts
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    with factory.begin() as session:
        session.add(main.Source(id=24, name='dates', s3_bucket='source', destination_bucket='dest', aws_region='us-east-1'))
        session.flush()
        session.execute(insert(main.Wave), [dict(id=i, source_id=24, name=f'wave-{i}', status='RESTORED',
            max_bytes=10, restore_days=1, restore_tier='BULK') for i in range(1, 102)])
    with engine.begin() as connection:
        rm.install(connection)
        tenant = rm.state(connection)['tenant_id']
        connection.execute(text("""INSERT INTO console_read_facts
            (tenant_id,entity_type,entity_id,source_id,wave_id,attempted,pending,scheduled,expiry_accounted,
             started_at,completed_at,requested_at,restored_at,expires_at,available_requested_at)
            SELECT :tenant,'objects',n,24,1+n%100,false,false,false,false,
                now(),now()+n*interval '1 second',now()-interval '1 day',now()+n*interval '1 second',
                now()+n*interval '1 hour',now()-interval '1 day' FROM generate_series(1,20000) n"""), {'tenant':tenant})
        connection.execute(text('ANALYZE console_read_facts'))
        queries, wave_scans = [], []
        def capture(_conn, _cur, sql, params, *_args):
            if 'console_read_facts' in sql:
                queries.append((sql, params))
            # Source-wide metadata reads only. The two bounded wave ID
            # batches also select FROM waves and are checked separately.
            if 'FROM waves' in sql and 'WHERE waves.source_id =' in sql:
                wave_scans.append(sql)
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            with panels.building(connection, tenant) as view:
                started = perf_counter()
                rows = main.list_waves(24, view.session)
                record_property('wave_build_ms', round((perf_counter()-started)*1000, 2))
                assert len(rows) == 101 and rows[-1]['restore_timing'] == {}
                assert all(row['restore_forecast_samples'] == 100 for row in rows)
                assert len(wave_scans) == 1
                assert len(queries) == 2
                expected = {i:view.cache['wave-edges',i] for i in range(1,102)}
        finally:
            event.remove(connection, 'before_cursor_execute', capture)
        sql, params = queries[0]
        plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, FORMAT JSON) '+sql, params).scalar_one()
        scans = [node for node in _nodes(plan[0]['Plan']) if node.get('Relation Name') == 'console_read_facts']
        assert len(scans) == 8 and all(node.get('Index Name','').startswith('ix_console_facts_wave_')
            and node['Actual Rows'] <= 1 and node['Actual Loops'] == 100 for node in scans)
        started = perf_counter()
        batches = {}
        for start in (1, 101):
            batches.update(facts.wave_edges(connection, tenant, list(range(start, min(start+100, 102)))))
        record_property('batched_probes_ms', round((perf_counter()-started)*1000, 2))
        assert batches == expected
        started = perf_counter()
        for identity, values in expected.items():
            for (field, last), stamp in values.items():
                assert stamp == facts.edge(connection, tenant, 'objects', 'wave', identity, field, last=last)
        record_property('individual_probes_ms', round((perf_counter()-started)*1000, 2))


def test_wave_page_publication_race_retries_only_verified_changes(pricing_postgres):
    from fastapi import HTTPException
    from app import console_wave_list_pages as pages

    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    with factory.begin() as session:
        session.add(main.Source(id=24, name='racing', s3_bucket='source', destination_bucket='dest', aws_region='us-east-1'))

    def publish(version):
        with engine.begin() as writer:
            writer.execute(update(rm.control).where(rm.control.c.id==1).values(version=version, baseline_complete=True))
            current = rm.state(writer)
            rm._store(writer, current, 'ui/waves', 24, version,
                      {'items':[dict(id=i, objects=version) for i in range(1, 251)]})

    with engine.begin() as connection:
        rm.install(connection)
        current = rm.state(connection)
        rm._upsert(connection, rm.routes, dict(tenant_id=rm.route_owner(current), route='waves', scope_id=24,
            enabled=True, verified_version=1, verified_at=rm.now()), ('tenant_id','route','scope_id'),
            ('enabled','verified_version','verified_at'))
    publish(1)

    def request(session, managed=True):
        return main.list_waves(24, session, published_only=True, managed_read=managed, after_id=75, limit=100)

    for version, marker in enumerate(('FROM console_read_snapshots', 'FROM console_read_cells',
                                      'substr(console_read_snapshots.payload_json', 'FROM console_read_cells'), 2):
        fired = []
        def replace(_conn, _cur, sql, *_args):
            if marker in sql and not fired:
                fired.append(True)
                publish(version)
        with factory() as session:
            connection = session.connection()
            connection.execute(text('SET TRANSACTION READ ONLY'))
            event.listen(connection, 'before_cursor_execute', replace)
            try:
                if version == 5:
                    with pytest.raises(HTTPException) as conflict:
                        request(session, managed=False)
                    assert conflict.value.status_code == 409
                else:
                    pending = request(session)
                    assert pending.status_code == 202 and pending.headers['Cache-Control'] == 'no-store'
                    assert json.loads(pending.body)['raijin_async_read']['state'] == 'WAITING'
                assert fired
            finally:
                event.remove(connection, 'before_cursor_execute', replace)
        with factory() as session:
            assert request(session) == [dict(id=i, objects=version) for i in range(76, 176)]

    # Hold a replacement open across a cross-block read. A valid old page
    # must not wait on the writer or expose uncommitted offsets or values.
    with engine.begin() as writer:
        writer.execute(update(rm.control).where(rm.control.c.id==1).values(version=6))
        rm._store(writer, rm.state(writer), 'ui/waves', 24, 6,
                  {'items':[dict(id=i, objects=6, name='temporary') for i in range(1, 251)]})
        with factory() as session:
            session.execute(text('SET TRANSACTION READ ONLY'))
            session.execute(text("SET LOCAL lock_timeout='500ms'"))
            assert request(session) == [dict(id=i, objects=5) for i in range(76, 176)]
        writer.rollback()
    with factory() as session:
        assert request(session) == [dict(id=i, objects=5) for i in range(76, 176)]

    # A stable bad index is not a concurrency conflict or a pending job.
    with engine.begin() as writer:
        writer.execute(update(rm.cells).where(rm.cells.c.scope_type==pages.SCOPE).values(metrics_json='broken'))
    with factory() as session:
        with pytest.raises(HTTPException) as invalid:
            request(session)
        assert invalid.value.status_code == 503
        assert invalid.value.headers['X-Raijin-Error-Code'] == 'PROJECTION_PREPARATION_UNAVAILABLE'
        assert invalid.value.headers['Cache-Control'] == 'no-store'
        assert 'Retry-After' not in invalid.value.headers

    # A duplicate writer that detected damaged offsets for v5 cannot
    # replace the v6 offsets committed before it locked the parent.
    with engine.begin() as connection:
        current = rm.state(connection)
        repaired = []
        def race(_conn, _cur, sql, *_args):
            if 'FOR UPDATE' in sql and 'console_read_snapshots' in sql and not repaired:
                repaired.append(True)
                publish(6)
        event.listen(connection, 'before_cursor_execute', race)
        try:
            rm._store(connection, current, 'ui/waves', 24, 5,
                      {'items':[dict(id=i, objects=5) for i in range(1, 251)]})
        finally:
            event.remove(connection, 'before_cursor_execute', race)
        assert repaired
    with factory() as session:
        assert request(session) == [dict(id=i, objects=6) for i in range(76, 176)]

    # A source-specific rollback after the index read overrides global ON.
    with engine.begin() as writer:
        writer.execute(rm.routes.insert().values(tenant_id=rm.route_owner(rm.state(writer)), route='waves',
            scope_id=0, enabled=True, verified_version=6, verified_at=rm.now()))
    revoked = []
    def revoke(_connection, _cursor, sql, *_args):
        if not revoked and 'FROM console_read_cells' in sql:
            with engine.begin() as writer:
                writer.execute(update(rm.routes).where(rm.routes.c.route=='waves',
                    rm.routes.c.scope_id==24).values(enabled=False))
            revoked.append(True)
    with factory() as session:
        connection = session.connection()
        connection.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(connection, 'after_cursor_execute', revoke)
        pending = request(session)
        assert revoked and getattr(pending, 'status_code', None) == 202
    with factory() as session:
        with pytest.raises(HTTPException) as disabled:
            request(session)
        assert disabled.value.headers['X-Raijin-Error-Code'] == 'WAVE_TOTALS_DISABLED'


def test_wave_heads_skew_and_viewer_burst(pricing_postgres, monkeypatch, record_property):
    import os
    from math import ceil
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier, Event
    from time import perf_counter
    from sqlalchemy.orm import Session
    from app import console_read_admission as admission
    from app.web_auth import load_web_auth_settings
    from test_maintenance_http import client_for

    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(main, 'SessionLocal', factory)
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({
        'RAIJIN_WEB_AUTH_MODE':'local', 'RAIJIN_WEB_BIND_HOST':'127.0.0.1',
        'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED':'false'}))
    with factory.begin() as session:
        for source in (24, 25, 26):
            session.add(main.Source(id=source, name=f'burst-{source}', s3_bucket=f'source-{source}',
                                    destination_bucket='dest', aws_region='us-east-1'))
        for i in range(6):
            user = main.ConsoleUser(username=f'viewer-{i}', role='VIEWER', password_hash='unused', must_change_password=False)
            session.add(user); session.flush()
            session.add(main.ConsoleSession(user_id=user.id, token_hash=main.hash_opaque_token(f'viewer-{i}'),
                csrf_hash=main.hash_opaque_token('csrf'), idle_expires_at=main.utcnow()+timedelta(hours=1),
                expires_at=main.utcnow()+timedelta(hours=1)))
        for start in range(1, 13001, 1000):
            session.execute(insert(main.Wave), [dict(id=i, source_id=24 if i<=12000 else 25, name=f'wave-{i}',
                max_bytes=10, restore_days=1, restore_tier='BULK') for i in range(start, start+1000)])
    with engine.begin() as connection:
        connection.execute(text('ANALYZE waves'))
        rm.install(connection)
        current = rm.state(connection)
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(baseline_complete=True))
        for source, ids in ((24,range(1,12001)), (25,range(12001,13001))):
            rm._store(connection,current,'ui/waves',source,current['version'],
                      {'items':[dict(id=i, name=f'wave-{i}', objects=i) for i in ids]})
            rm._upsert(connection,rm.routes,dict(tenant_id=rm.route_owner(current),route='waves',scope_id=source,
                enabled=True,verified_version=current['version'],verified_at=rm.now()),('tenant_id','route','scope_id'),
                ('enabled','verified_version','verified_at'))
    with factory() as session:
        connection = session.connection()
        queries = []
        def capture(_conn, _cursor, sql, params, *_args):
            if 'FROM waves' in sql:
                queries.append((sql, params))
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            assert main.list_wave_heads(25, session, limit=101)[0]['id'] == 12001
        finally:
            event.remove(connection, 'before_cursor_execute', capture)
        assert len(queries) == 1
        sql, params = queries[0]
        def explain():
            return connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql, params).scalar_one()[0]
        prior = explain()
        assert any(node.get('Relation Name') == 'waves' for node in _nodes(prior['Plan']))
        for node in _nodes(prior['Plan']):
            if node.get('Relation Name') == 'waves':
                record_property('prior_index', node.get('Index Name','none'))
                record_property('prior_rows', node['Actual Rows'])
                record_property('prior_removed', node.get('Rows Removed by Filter',0))
                record_property('prior_blocks', node['Shared Hit Blocks']+node['Shared Read Blocks'])
                assert node.get('Index Name') == 'ix_waves_source_id'
                assert node['Actual Rows'] <= 1000 and not node.get('Rows Removed by Filter',0)
        # Explicit preparation is confined to the disposable test schema.
        connection.execute(text('CREATE INDEX ix_console_batch_wave_owner ON waves(source_id,id)'))
        queries.clear()
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            assert main.list_wave_heads(25, session, limit=101)[0]['id'] == 12001
        finally:
            event.remove(connection, 'before_cursor_execute', capture)
        assert len(queries) == 1
        sql, params = queries[0]
        plan = explain()
        scans = [node for node in _nodes(plan['Plan']) if node.get('Relation Name') == 'waves']
        assert len(scans) == 1
        scan = scans[0]
        record_property('head_index', scan.get('Index Name','none'))
        record_property('head_rows', scan['Actual Rows'])
        record_property('head_removed', scan.get('Rows Removed by Filter',0))
        record_property('head_blocks', scan['Shared Hit Blocks']+scan['Shared Read Blocks'])
        session.commit()
    barrier = Barrier(6, timeout=15)
    writing = os.getenv('RAIJIN_TEST_WAVE_WRITER') == '1'
    interruptions = os.getenv('RAIJIN_TEST_WAVE_ROLLBACK') == '1'
    assert not interruptions or writing
    duplicate_ms, commit_ms = [], []
    stop = Event()
    def publish():
        count = 0
        while not stop.is_set():
            count += 1
            payload = {'items':[dict(id=i, name=f'wave-{i}', objects=i+count) for i in range(1,12001)]}
            started = perf_counter()
            with engine.begin() as writer:
                writer.execute(update(rm.control).where(rm.control.c.id==1).values(version=current['version']+count))
                state = rm.state(writer)
                rm._store(writer, state, 'ui/waves', 24, state['version'], payload)
            commit_ms.append((perf_counter()-started)*1000)
            if interruptions:
                with engine.begin() as writer:
                    started = perf_counter()
                    rm._store(writer, state, 'ui/waves', 24, state['version']+1, payload)
                    duplicate_ms.append((perf_counter()-started)*1000)
                    assert writer.scalar(select(rm.snapshots.c.version).where(
                        rm.snapshots.c.tenant_id==state['tenant_id'], rm.snapshots.c.scope_type=='ui/waves',
                        rm.snapshots.c.scope_id==24)) == state['version']
                    writer.execute(update(rm.control).where(rm.control.c.id==1).values(version=state['version']+1))
                    # The uncommitted body and its replacement offsets must never surface.
                    for item in payload['items']:
                        item['objects'] = item['id']-count
                    rm._store(writer, state, 'ui/waves', 24, state['version']+1, payload)
                    writer.rollback()
            stop.wait(.25)
        return count

    def exercise(i):
        offsets = []
        source = 24+i%2
        path = f'/api/sources/{source}/waves'
        client = client_for(f'viewer-{i}')
        barrier.wait()
        cursors = [0, 11900 if source==24 else 12900]
        if interruptions:
            cursors.insert(1, 9850 if source==24 else 12450)
        for after in cursors:
            heads = client.get(path+'/heads', params={'after_id':after,'limit':101})
            assert heads.status_code==200 and heads.headers['X-Raijin-Waves-Read-Mode']=='published'
            data = client.get(path, params={'managed_read':'true','published_only':'true','after_id':after,'limit':100})
            if writing and source==24 and not stop.is_set() and data.status_code==202:
                assert data.json()['raijin_async_read']['state']=='WAITING'
                assert data.headers['Cache-Control']=='no-store'
                continue
            assert data.status_code == 200 and len(data.json()) == 100
            versions = {row['objects']-row['id'] for row in data.json()}
            assert len(versions)==1
            assert int(data.headers['X-Raijin-Read-Version']) == current['version'] + next(iter(versions))
            if source==24:
                offsets.append(versions.pop())
            else:
                assert versions=={0}
            expected = max(after, 12000 if source==25 else 0)
            assert [row['id'] for row in heads.json()[:100]] == [row['id'] for row in data.json()] == list(range(expected+1,expected+101))
        assert client.get('/api/sources/26/waves?managed_read=true').status_code == 202
        client.close()
        assert offsets == sorted(offsets)
        return offsets
    with Session(engine) as first, Session(engine) as second:
        assert admission.try_admit(first,'operations',1) and admission.try_admit(second,'operations',2)
        rounds = int(os.getenv('RAIJIN_TEST_WAVE_ROUNDS', '1'))
        assert 1 <= rounds <= 100
        durations = []
        observed = []
        with ThreadPoolExecutor(max_workers=7) as executor:
            writer = executor.submit(publish) if writing else None
            try:
                for _ in range(rounds):
                    started = perf_counter()
                    batch = list(executor.map(exercise, range(6)))
                    durations.append(perf_counter()-started)
                    observed.extend(v for offsets in batch for v in offsets)
            finally:
                stop.set()
            if writer:
                published = writer.result()
                assert published and observed and min(observed)>=0 and max(observed)<=published
                if rounds>=10:
                    assert len(set(observed))>1
                per_source = 3 if interruptions else 2
                assert list(executor.map(exercise, range(6))) == [[published]*per_source,[]]*3
                record_property('publications', published)
                record_property('versions_seen', len(set(observed)))
                record_property('wave_pending', 3*per_source*rounds-len(observed))
                if interruptions:
                    assert len(duplicate_ms)==len(commit_ms)==published
                    record_property('duplicate_p95_ms', round(sorted(duplicate_ms)[ceil(.95*published)-1],3))
                    record_property('commit_p95_ms', round(sorted(commit_ms)[ceil(.95*published)-1],3))
        record_property('burst_seconds', round(durations[0],3))
        record_property('wave_rounds', rounds)
        record_property('round_p95_seconds', round(sorted(durations)[ceil(.95*rounds)-1],3))
        record_property('rounds_total_seconds', round(sum(durations),3))
    assert engine.pool.checkedout() == 0
    assert scan.get('Index Name') == 'ix_console_batch_wave_owner'
    assert scan['Actual Rows']==101 and not scan.get('Rows Removed by Filter',0)


def test_wave_worker_bounds_previous_payload_on_unchanged_and_changed_pages(pricing_postgres, monkeypatch, record_property):
    from statistics import median
    from time import perf_counter
    from app import console_wave_list_pages as pages
    engine = pricing_postgres
    notices = []
    monkeypatch.setattr(rm, '_notify_publication', lambda _c, scope, identity, version:
                        notices.append((scope, identity, version)))
    current = dict(tenant_id='test', generation='b'*32, version=12)
    items = [dict(id=i, name=f'onda {i} 日本語', objects=i, note='a'*165) for i in range(1, 10001)]
    payload = {'items':items}
    raw = rm.dumps(payload)
    with engine.begin() as connection:
        rm.cells.create(connection)
        rm.snapshots.create(connection)
        rm._store(connection, current, 'ui/waves', 24, 12, payload)
        previous = connection.execute(select(rm.snapshots)).mappings().one()
        assert previous['payload_json'] == raw
        durations = []
        reads = []
        def capture(_conn, _cursor, sql, params, *_args):
            if sql.startswith('SELECT') and 'FROM console_read_snapshots' in sql:
                reads.append((sql, params))
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            for _ in range(6):
                started = perf_counter()
                rm._store(connection, current, 'ui/waves', 24, 13, payload)
                durations.append((perf_counter()-started)*1000)
        finally:
            event.remove(connection, 'before_cursor_execute', capture)
        assert len(reads) == 6
        sql, params = reads[0]
        returned = connection.exec_driver_sql(sql, params).first()[0]
        record_property('wave_duplicate_ms', round(median(durations[1:]), 3))
        record_property('wave_previous_bytes', len(returned))
        assert len(returned) <= 64
        assert all(len(str(v)) < 128 for v in params.values())
        # Compare database execution including decompression and digest CPU
        # against end-to-end transfer; elapsed times are not CI thresholds.
        baseline = select(rm.snapshots.c.payload_json, rm.snapshots.c.generation,
            rm.snapshots.c.contract_version, rm.snapshots.c.version, rm.snapshots.c.computed_at).where(
                rm.snapshots.c.tenant_id=='test', rm.snapshots.c.scope_type=='ui/waves', rm.snapshots.c.scope_id==24)
        compiled = baseline.compile(dialect=connection.dialect)
        for name, query, arguments in [('full', str(compiled), compiled.params), ('digest', sql, params)]:
            elapsed, server = [], []
            for _ in range(6):
                started = perf_counter()
                value = connection.exec_driver_sql(query, arguments).one()[0]
                elapsed.append((perf_counter()-started)*1000)
                assert value == (raw if name=='full' else returned)
                plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+query, arguments).scalar_one()[0]
                server.append(plan['Execution Time'])
            record_property(name+'_read_ms', round(median(elapsed[1:]), 3))
            record_property(name+'_plan_ms', round(median(server[1:]), 3))
        connection.execute(update(rm.cells).where(rm.cells.c.dimension==pages._key(10000))
                           .values(metrics_json='broken'))
        rm._store(connection, current, 'ui/waves', 24, 13, payload)
        assert pages.read(connection, previous, 9970, 30)['items'] == items[-30:]
        pages.discard(connection, 'test', 24)
        with pytest.raises(ValueError, match='requires a page index'):
            pages.read(connection, previous, 9970, 30)
        rm._store(connection, current, 'ui/waves', 24, 13, payload)
        assert connection.execute(select(rm.snapshots)).mappings().one() == previous
        assert pages.read(connection, previous, 9970, 30)['items'] == items[-30:]
        assert len(notices) == 1
        items[-1]['objects'] = 10001
        rm._store(connection, current, 'ui/waves', 24, 13, payload)
        latest = connection.execute(select(rm.snapshots)).mappings().one()
        assert latest['version'] == 13 and latest['payload_json'] == rm.dumps(payload)
        assert pages.read(connection, latest, 9970, 30)['items'] == items[-30:]
        assert notices == [('ui/waves', 24, 12), ('ui/waves', 24, 13)]


def test_compressed_wave_page_io_and_publication_cost(pricing_postgres, record_property):
    """Compare like-for-like reads; timings are observations, not CI thresholds."""
    from statistics import median
    from time import perf_counter
    from app import console_wave_list_pages as pages

    engine = pricing_postgres
    items = [dict(id=i, name=f"migração-{i}", status="TRANSFER_DRAINING",
                  restore_timing=dict(requested_at="2026-12-01T00:00:00Z", restore_elapsed_seconds=i),
                  transferred_bytes=i*4096, bytes=i*16384, objects=i*10, transferred_objects=i)
             for i in range(1, 10001)]
    snapshot = dict(tenant_id='test', scope_type='ui/waves', scope_id=24, generation='b'*32,
                    contract_version=rm.CONTRACT_VERSION, version=12, computed_at=rm.now())
    raw, offsets = pages.encode({'items':items})
    assert len(offsets) == 100 and raw == rm.dumps({'items':items})
    with engine.begin() as connection:
        rm.cells.create(connection)
        rm.snapshots.create(connection)
        connection.execute(insert(rm.snapshots), dict(snapshot, payload_json=raw))
        stored = connection.scalar(text('SELECT pg_column_size(payload_json) FROM console_read_snapshots'))
        assert stored < len(raw)
        record_property('raw_bytes', len(raw))
        record_property('compressed_bytes', stored)
        durations = []
        for _ in range(6):
            started = perf_counter()
            pages.publish(connection, snapshot, offsets)
            durations.append((perf_counter()-started)*1000)
        record_property('replace_offsets_ms', round(median(durations[1:]), 3))
        count, size = connection.execute(text('SELECT count(*), sum(pg_column_size(c)) FROM console_read_cells c')).one()
        assert count == 100
        record_property('offset_tuple_bytes', int(size))
        connection.execute(text('ANALYZE console_read_cells'))

    with engine.begin() as connection:
        connection.execute(text('SET TRANSACTION READ ONLY'))
        verification_sql = []
        def observe(_conn, _cur, sql, *_args):
            verification_sql.append(sql.lower())
        event.listen(connection, 'before_cursor_execute', observe)
        started = perf_counter()
        try:
            pages.verify_pages(connection, 'test', 24, {'items':items})
        finally:
            event.remove(connection, 'before_cursor_execute', observe)
        record_property('verify_all_offsets_ms', round((perf_counter()-started)*1000, 3))
        assert len(verification_sql) == 4
        assert sum('sha256(convert_to(' in sql for sql in verification_sql) == 1
        assert not any('substr(console_read_snapshots.payload_json' in sql for sql in verification_sql)
        for name, after in [('first',0), ('tail',9900), ('cross',9850), ('empty',10000)]:
            statements = []
            def capture(_conn, _cur, sql, params, *_args):
                statements.append((sql, params))
            durations = []
            for i in range(6):
                if i == 0:
                    event.listen(connection, 'before_cursor_execute', capture)
                try:
                    started = perf_counter()
                    result = pages.read(connection, snapshot, after, 100)
                    durations.append((perf_counter()-started)*1000)
                finally:
                    if i == 0:
                        event.remove(connection, 'before_cursor_execute', capture)
                assert result['items'] == items[after:after+100]
            blocks, elapsed = 0, 0
            for sql, params in statements:
                assert sql.lower().startswith('select')
                plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql, params).scalar_one()[0]
                blocks += plan['Plan']['Shared Hit Blocks'] + plan['Plan']['Shared Read Blocks']
                elapsed += plan['Execution Time']
            record_property(name+'_ms', round(median(durations[1:]), 3))
            record_property(name+'_server_ms', round(elapsed, 3))
            record_property(name+'_blocks', blocks)
            record_property(name+'_queries', len(statements))
        durations = []
        for _ in range(6):
            started = perf_counter()
            full = json.loads(connection.scalar(select(rm.snapshots.c.payload_json).where(
                rm.snapshots.c.tenant_id=='test', rm.snapshots.c.scope_type=='ui/waves', rm.snapshots.c.scope_id==24)),
                parse_float=rm._finite_json_float, parse_constant=rm._reject_json_constant)['items']
            result = [item for item in full if item['id'] > 9850][:100]
            durations.append((perf_counter()-started)*1000)
            assert result == items[9850:9950]
        record_property('full_ms', round(median(durations[1:]), 3))


def test_wave_head_pages_bound_transfer_and_keep_source_ownership(pricing_postgres, record_property):
    from fastapi import HTTPException
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    with factory.begin() as session:
        for source in (24, 25):
            session.add(main.Source(id=source, name=f'page-{source}', s3_bucket=f'source-{source}',
                                    destination_bucket='dest', aws_region='us-east-1'))
        session.flush()
        session.execute(insert(main.Wave), [dict(id=i, source_id=24+i%2, name=f'wave-{i}',
            max_bytes=10, restore_days=1, restore_tier='BULK') for i in range(1, 4001)])
    with factory() as session:
        legacy = main.list_wave_heads(24, session)
        page = main.list_wave_heads(24, session, after_id=3000, limit=101)
        assert len(legacy) == 2000 and page == legacy[1500:1601]
        assert main.list_wave_heads(24, session, after_id=3998, limit=101) == legacy[-1:]
        assert main.list_wave_heads(24, session, after_id=4000, limit=101) == []
        record_property('all_bytes', len(json.dumps(legacy)))
        record_property('page_bytes', len(json.dumps(page)))
        for options in ({'after_id': -1}, {'limit': 102}, {'after_id': 2**63, 'limit': 1}, {'after_id': 1}):
            with pytest.raises(HTTPException) as error:
                main.list_wave_heads(24, session, **options)
            assert error.value.status_code == 422
    with engine.begin() as connection:
        rm.install(connection)
        current = rm.state(connection)
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(baseline_complete=True))
        rm._store(connection, current, 'ui/waves', 24, current['version'], {'items': legacy})
        rm._upsert(connection, rm.routes, dict(tenant_id=rm.route_owner(current), route='waves', scope_id=24,
            enabled=True, verified_version=current['version'], verified_at=rm.now()), ('tenant_id','route','scope_id'),
            ('enabled','verified_version','verified_at'))
    with factory() as session:
        reads = []
        def capture(_conn, _cursor, sql, *_args):
            if 'console_read_snapshots.payload_json' in sql:
                reads.append(sql.lower())
        event.listen(engine, 'before_cursor_execute', capture)
        try:
            assert main.list_waves(24, session, published_only=True, after_id=3000, limit=100) == page[:100]
            assert main.list_waves(24, session, published_only=True, after_id=3001, limit=100) == page[:100]
            assert main.list_waves(24, session, published_only=True, after_id=3002, limit=100) == page[1:]
            assert main.list_waves(24, session, published_only=True, after_id=4000, limit=100) == []
        finally:
            event.remove(engine, 'before_cursor_execute', capture)
        assert len(reads) == 4 and all('substr(console_read_snapshots.payload_json' in sql for sql in reads)
        with pytest.raises(HTTPException) as error:
            main.list_waves(24, session, limit=100)
        assert error.value.status_code == 422


def test_source_24_worker_publishes_waves_and_history_after_incremental_transfer(pricing_postgres, record_property):
    """Use only domain writes and the actual worker; no direct projection seeding."""
    from time import perf_counter
    from test_console_pipeline_statistics import seed
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with engine.begin() as connection:
        rm.install(connection)
    with factory.begin() as session:
        session.add(main.RuntimeSettings(id=1))
        project = main.MigrationProject(name='worker')
        session.add(project)
        session.flush()
        session.add(main.Source(id=24, name='worker', s3_bucket='source', destination_bucket='dest',
                                migration_project_id=project.id, aws_region='us-east-1', status='DISCOVERED'))
    run, _, wave, *_ = seed(factory, 24)
    with factory.begin() as session:
        session.execute(insert(main.ObjectRecord), [dict(source_id=24, wave_id=wave, object_key=f'small-{i}',
            size_bytes=256, state='RESTORED', is_current_revision=True) for i in range(1000)])
    rm.start_bootstrap(engine)

    def drain(phase):
        started = perf_counter()
        for turn in range(120):
            result = rm.consume(engine, batch_size=250)
            if phase == 'incremental' and turn == 0:
                # Discard the worker connection between committed turns.
                engine.dispose()
            if result['state'] == 'SHADOW' and not any(result.get(k) for k in (
                    'inventory_pending', 'facts_pending', 'panels_pending', 'cost_publication_pending')):
                with engine.connect() as connection:
                    if not rm.capture_namespace.pending(connection, rm.state(connection)['tenant_id']):
                        record_property(phase+'_turns', turn + 1)
                        record_property(phase+'_ms', round((perf_counter()-started)*1000, 2))
                        return
        pytest.fail(f'Worker did not drain: {result}')

    drain('baseline')
    for family in ('waves', 'pipeline-history'):
        assert panels.configure_reader(engine, family, 24, promote=True)['matches']

    def read_page(phase):
        queries = []
        with factory() as session:
            connection = session.connection()
            connection.execute(text('SET TRANSACTION READ ONLY'))
            event.listen(connection, 'before_cursor_execute',
                         lambda _c, _cur, sql, *_: queries.append(' '.join(sql.lower().split())))
            started = perf_counter()
            waves = main.list_waves(24, session, published_only=True, managed_read=True, limit=100)
            history = main.source_pipeline_history(24, session, operational=True, managed_read=True, limit=20)
            record_property(phase+'_read_ms', round((perf_counter()-started)*1000, 2))
            record_property(phase+'_read_sql', len(queries))
        assert not history.get('partial')
        assert not any('from objects ' in sql or 'join objects ' in sql or 'from transfer_queue_items ' in sql
                       for sql in queries)
        return next(w for w in waves if w['id'] == wave), next(r for r in history['items'] if r['id'] == run)

    before, previous = read_page('baseline')
    assert before['objects'] == 1003 and before['transferred_objects'] == 3
    with factory.begin() as session:
        session.execute(update(main.ObjectRecord).where(main.ObjectRecord.source_id == 24,
            main.ObjectRecord.state == 'RESTORED').values(state='TRANSFERRED',
                transferred_at=rm.facts.timestamp(previous['last_transfer_at']) + timedelta(seconds=1)))
    drain('incremental')
    after, latest = read_page('incremental')
    assert rm.facts.timestamp(latest['last_transfer_at']) > rm.facts.timestamp(previous['last_transfer_at'])
    assert after['transferred_objects'] == 1003
    assert after['transferred_bytes'] - before['transferred_bytes'] == 256000
    assert latest['waves'] == previous['waves'] == 2
    for family in ('waves', 'pipeline-history'):
        assert panels.configure_reader(engine, family, 24)['matches']


def test_source24_automatic_totals_constrain_objects_and_keep_empty_waves(pricing_postgres, record_property):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    with factory.begin() as session:
        for source in (24, 25):
            session.add(main.Source(id=source, name=f's-{source}', s3_bucket=f'b-{source}',
                destination_bucket=f'd-{source}', aws_region='us-east-1', status='DISCOVERED',
                discovery_inventory_objects=15227))
        session.flush()
        session.execute(insert(main.Wave), [dict(id=i, source_id=24 if i<=3 else 25,
            name=f'w-{i}', max_bytes=100000, restore_days=2, restore_tier='BULK',
            status='COMPLETED') for i in range(1, 104)])
        for start in range(0, 165227, 5000):
            session.execute(insert(main.ObjectRecord), [
                dict(source_id=24 if i<15227 else 25, wave_id=1+i%2 if i<15227 else 4+i%100,
                     object_key=f'obj-{i}', size_bytes=2, state='TRANSFERRED', is_current_revision=True)
                for i in range(start, min(start+5000,165227))])
    with engine.begin() as connection:
        rm.install(connection)
        connection.execute(text('ANALYZE objects'))
        connection.execute(text('ANALYZE waves'))
    results = []
    for automatic in (False, True):
        captured = []
        def capture(_conn, _cursor, sql, params, *_args):
            if 'LEFT OUTER JOIN objects' in sql:
                captured.append((sql,params))
        with factory() as session:
            connection = session.connection()
            connection.execute(text('SET TRANSACTION READ ONLY'))
            event.listen(connection,'before_cursor_execute',capture)
            results.append(main.list_waves(24, session, managed_read=True, automatic_totals=automatic))
            event.remove(connection,'before_cursor_execute',capture)
            [(sql,params)] = captured
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql,params).scalar_one()[0]
            def nodes(node):
                yield node
                for child in node.get('Plans', []):
                    yield from nodes(child)
            scans = [n for n in nodes(plan['Plan']) if n.get('Relation Name')=='objects']
            visited = sum((n['Actual Rows']+n.get('Rows Removed by Filter',0))*n['Actual Loops'] for n in scans)
            label = 'automatic' if automatic else 'legacy'
            record_property(label+'_ms', plan['Execution Time'])
            record_property(label+'_rows', visited)
            record_property(label+'_buffers', plan['Plan']['Shared Hit Blocks']+plan['Plan']['Shared Read Blocks'])
            if automatic:
                assert 'objects.wave_id IN' in sql
                assert scans and visited <= 15230
    assert results[0] == results[1]
    assert [w['objects'] for w in results[1]] == [7614,7613,0]
    assert sum(w['transferred_bytes'] for w in results[1]) == 30454


def test_automatic_wave_totals_bound_history_across_concurrent_creation(pricing_postgres):
    from fastapi import HTTPException
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    def wave(i):
        return main.Wave(source_id=24, name=f'wave-{i}', max_bytes=100, restore_days=2, restore_tier='BULK')
    with factory.begin() as session:
        session.add(main.Source(id=24, name='small', s3_bucket='source', destination_bucket='dest',
                                aws_region='us-east-1', discovery_inventory_objects=10, status='DISCOVERED'))
        session.flush()
        session.add_all(wave(i) for i in range(100))
    with engine.begin() as connection:
        rm.install(connection)
    statements = []
    def observe(_conn, _cursor, sql, *_args):
        statements.append(' '.join(sql.lower().split()))
        if 'from tasks join waves' in statements[-1] and not created:
            created.append(True)
            with factory.begin() as other:
                other.add(wave(100))
    created = []
    with factory() as session:
        event.listen(session.connection(), 'before_cursor_execute', observe)
        rows = main.list_waves(24, session, automatic_totals=True)
        assert created and len(rows) == 100
    statements.clear()
    with factory() as session:
        event.listen(session.connection(), 'before_cursor_execute', observe)
        with pytest.raises(HTTPException) as failure:
            main.list_waves(24, session, automatic_totals=True)
        assert failure.value.headers['X-Raijin-Error-Code'] == 'WAVE_AUTOMATIC_TOTALS_UNAVAILABLE'
        assert not any('join objects ' in sql or 'from objects ' in sql or 'from tasks ' in sql
                       or 'from transfer_queue_items ' in sql for sql in statements)


def test_wave_demotion_never_aggregates_inventory_on_published_refresh(pricing_postgres, record_property):
    """A heads response cannot authorize a later, unbounded legacy read."""
    from time import perf_counter
    from fastapi import HTTPException
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory.begin() as session:
        session.add(main.Source(id=24, name='large', s3_bucket='source', destination_bucket='dest', aws_region='us-east-1'))
        session.flush()
        run = main.DynamicPipelineRun(source_id=24)
        session.add(run); session.flush()
        wave = main.Wave(source_id=24, pipeline_run_id=run.id, name='bulk', max_bytes=50000, restore_days=3, restore_tier='BULK')
        session.add(wave); session.flush()
        for start in range(0, 20000, 1000):
            session.execute(insert(main.ObjectRecord), [dict(source_id=24, wave_id=wave.id, object_key=f'file-{i}',
                size_bytes=2, state='TRANSFERRED', is_current_revision=True) for i in range(start, start+1000)])
    with engine.begin() as connection:
        rm.install(connection)
        current = rm.state(connection)
        rm._upsert(connection, rm.routes, dict(tenant_id=rm.route_owner(current), route='waves', scope_id=24,
            enabled=True, verified_version=current['version'], verified_at=rm.now()), ('tenant_id','route','scope_id'),
            ('enabled','verified_version','verified_at'))
    with factory() as session:
        response = Response()
        assert main.list_wave_heads(24, session, response)[0]['id'] == wave.id
        assert response.headers['X-Raijin-Waves-Read-Mode'] == 'published'
    with engine.begin() as connection:
        connection.execute(update(rm.routes).where(rm.routes.c.route=='waves', rm.routes.c.scope_id==24).values(enabled=False))

    statements = []
    def capture(_conn, _cursor, sql, *_args):
        statements.append(' '.join(sql.lower().split()))

    def measure(label, read):
        statements.clear()
        with factory() as session:
            started = perf_counter()
            result = read(session)
            record_property(label+'_ms', round((perf_counter()-started)*1000, 2))
        inventory = sum('from objects ' in sql or 'join objects ' in sql for sql in statements)
        record_property(label+'_inventory_queries', inventory)
        return result, inventory

    def guarded(session):
        with pytest.raises(HTTPException) as exc:
            main.list_waves(24, session, managed_read=True, published_only=True)
        assert exc.value.status_code == 409 and exc.value.headers['X-Raijin-Error-Code'] == 'WAVE_TOTALS_DISABLED'

    event.listen(engine, 'before_cursor_execute', capture)
    try:
        rows, accesses = measure('legacy', lambda s: main.list_waves(24, s, managed_read=True))
        assert rows[0]['objects'] == 20000 and accesses > 0
        assert measure('guarded', guarded)[1] == 0
        def automatic(session):
            return main.list_waves(24, session, automatic_totals=True)

        def unknown_inventory(session):
            with pytest.raises(HTTPException) as exc:
                automatic(session)
            assert exc.value.status_code == 409
            assert exc.value.headers['X-Raijin-Error-Code'] == 'WAVE_AUTOMATIC_TOTALS_UNAVAILABLE'

        assert measure('automatic_unknown', unknown_inventory)[1] == 0
        with factory.begin() as session:
            session.get(main.Source,24).discovery_inventory_objects=20000
        small, accesses = measure('automatic_small', automatic)
        assert small[0]['objects'] == 20000 and accesses > 0
        # Isolate read cost, not production of the snapshot: freeze the same
        # legacy payload and verify that a successful read preserves all fields.
        with engine.begin() as connection:
            rm._store(connection, current, 'ui/waves', 24, current['version'],
                      {'items': main.jsonable_encoder(rows)})
            connection.execute(update(rm.routes).where(rm.routes.c.route=='waves', rm.routes.c.scope_id==24).values(enabled=True))
        def incomplete(session):
            with pytest.raises(HTTPException) as exc:
                main.list_waves(24, session, managed_read=True, published_only=True)
            assert exc.value.status_code == 503
            assert exc.value.headers['X-Raijin-Error-Code'] == 'PROJECTION_PREPARATION_UNAVAILABLE'

        assert measure('incomplete', incomplete)[1] == 0
        with engine.begin() as connection:
            connection.execute(update(rm.control).where(rm.control.c.id==1).values(baseline_complete=True))
        published, accesses = measure('published', lambda s: main.list_waves(24, s, managed_read=True, published_only=True))
        assert published == main.jsonable_encoder(rows) and accesses == 0
        promoted, accesses = measure('automatic_promoted', automatic)
        assert promoted == published and accesses == 0
        history, accesses = measure('history', lambda s: main.source_pipeline_history(24, s, operational=True, managed_read=True))
        assert len(history['items']) == 1 and accesses == 0
    finally:
        event.remove(engine, 'before_cursor_execute', capture)


def test_source_chart_memory_tracks_overlap_not_history_length(record_property):
    import tracemalloc
    now = main.utcnow()
    def measure(n):
        intervals = ((now+timedelta(seconds=i), now+timedelta(seconds=i+2), 1000000)
                     for i in range(n))
        measurements = ((now+timedelta(seconds=i/2), 18., 2) for i in range(n))
        tracemalloc.start()
        try:
            result = main._source_chart(24, 10, 24, n, n, now, now+timedelta(seconds=n+1),
                                        intervals, measurements)
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        assert len(result['points']) == 24
        assert result['points'][0]['average_mbps'] == 18
        assert result['points'][-1]['average_mbps'] <= 10
        assert all(point['maximum_active_raijus'] == 2 for point in result['points'])
        record_property(f'python_peak_bytes_{n}', peak)
        return peak
    small = measure(1000)
    assert measure(30000) < small + 256*1024


def test_preview_lane_profile_matches_retries_and_overlaps(pricing_postgres):
    engine=pricing_postgres
    main.Base.metadata.create_all(engine)
    factory=sessionmaker(bind=engine)
    with factory.begin() as session:
        session.add(main.RuntimeSettings(id=1))
        session.add(main.Source(id=24,name='lane',s3_bucket='test',destination_bucket='dest',aws_region='us-east-1',
                                completion_estimate_json='{"link_mbps":0.001}'))
        session.flush()
        session.add(main.Wave(id=1,source_id=24,name='lane',max_bytes=1,restore_days=1,restore_tier='BULK'))
        session.flush()
        items=range(1,1010)
        session.execute(insert(main.ObjectRecord),[dict(id=i,source_id=24,wave_id=1,object_key=str(i),
            size_bytes=1,state='TRANSFERRED') for i in items])
        session.execute(insert(main.TransferQueueItem),[dict(id=i,source_id=24,wave_id=1,object_id=i,size_bytes=1)
                                                       for i in items])
        now=main.utcnow()
        def segment(item,left,right,size):
            return dict(source_id=24,wave_id=1,queue_item_id=item,started_at=now+timedelta(seconds=left),
                        completed_at=now+timedelta(seconds=right) if right is not None else None,
                        bytes_transferred=size)
        session.execute(insert(main.TransferLaneSegment),[
            segment(1,0,5,100),segment(1,0,6,200),segment(2,2,4,30),segment(3,6,7,40),
            segment(3,9,12,0),segment(4,0,1,10),segment(4,1,None,20),segment(5,4,4,90),
            *[segment(i,2*i,2*i+1,1) for i in range(6,1010)]])
    with factory() as session:
        session.execute(text('SET TRANSACTION READ ONLY'))
        assert main._preview_lane_totals(session,24)==(1011.,1274)
        assert main.hierarchical_lane_capacity_profile(session,24,100,preview=True)==main.hierarchical_lane_capacity_profile(session,24,100)
    with factory.begin() as session:
        session.execute(insert(main.TransferLaneMeasurement), [
            dict(source_id=24, observed_at=now+timedelta(seconds=i//2), aggregate_mbps=10+i%8, active_workers=1+i%4)
            for i in range(1100)])
    with factory() as session:
        connection = session.connection()
        connection.execute(text('SET TRANSACTION READ ONLY'))
        expected = main.source_throughput_samples(24, 180, session)
        streams = []
        def capture(_conn, cursor, sql, _params, ctx, _many):
            if 'FROM transfer_lane_' in sql:
                streams.append((ctx.execution_options.get('yield_per'), bool(cursor.name)))
        event.listen(connection, 'before_cursor_execute', capture)
        result = main.source_throughput_samples(24, 180, session, managed_read=True)
        assert streams == [(512, True), (512, True)]
        assert result == expected
        assert result['measurement_samples'] == 1100 and result['samples'] == 1008
        assert result['points'][0]['maximum_active_raijus'] == 4
        assert result['points'][-1]['maximum_active_raijus'] == 1
        assert result['coverage']['reconstructed_points'] > 0


def test_dynamic_preview_profiles_match_worker_and_bound_history(pricing_postgres, record_property):
    from statistics import median
    from time import perf_counter
    engine=pricing_postgres
    main.Base.metadata.create_all(engine)
    factory=sessionmaker(bind=engine)
    mib=1024**2
    sizes=(0,mib,mib+1,16*mib,16*mib+1,256*mib,256*mib+1,512*mib-1,512*mib)
    with factory.begin() as session:
        for source in (24,25):
            session.add(main.Source(id=source,name=f's-{source}',s3_bucket=f's-{source}',
                                    destination_bucket='dest',aws_region='us-east-1'))
        session.add(main.RuntimeSettings(id=1,multipart_part_size_mib=512))
        session.flush()
        for start in range(0,30000,1000):
            session.execute(insert(main.ObjectRecord),[
                dict(source_id=24,object_key=f'h-{i}',size_bytes=sizes[i%len(sizes)],
                     transferred_at=main.utcnow(),transfer_elapsed_seconds=(i%103+1)/11,
                     state='VERIFIED' if i%2 else 'TRANSFERRED')
                for i in range(start,start+1000)])
        for i,(state,elapsed,source,dated) in enumerate([
                ('FAILED',100,24,True),('TRANSFERRED',0,24,True),('TRANSFERRED',1,24,False),
                ('TRANSFERRED',float('nan'),24,True),('TRANSFERRED',500,25,True)]):
            session.add(main.ObjectRecord(source_id=source,object_key=f'other-{i}',size_bytes=mib,
                        state=state,transfer_elapsed_seconds=elapsed,transferred_at=main.utcnow() if dated else None))
        session.execute(insert(main.ObjectRecord),[dict(source_id=24,object_key=f'd-{i}',size_bytes=size,
                        state='DISCOVERED') for i,size in enumerate(sizes)])
    with factory() as session:
        session.execute(text('SET TRANSACTION READ ONLY'))
        for source,part in [(24,512),(24,16),(24,1),(25,512)]:
            reference=main.transfer_history_profiles(session,source,part)
            actual=main.preview_history_profiles(session,source,part)
            assert actual==reference
            if (source,part)==(24,512):
                assert len(actual)==5 and sum(row['samples'] for row in actual.values())==30001
                timings={'worker':[], 'preview':[]}
                readers=[('worker',main.transfer_history_profiles),('preview',main.preview_history_profiles)]
                for _ in range(6):
                    readers.reverse()
                    for key,read in readers:
                        start=perf_counter()
                        assert read(session,source,part)==reference
                        timings[key].append((perf_counter()-start)*1000)
                for key,values in timings.items():
                    record_property(key+'_median_ms',round(median(values),2))
        def plan(managed):
            return main.dynamic_wave_plan(session,24,1024*mib,86400,3,read_only=managed)
        expected=plan(False)
        queries=[]
        def capture(_conn,cursor,sql,*_args):
            if 'FROM objects' in sql:
                queries.append((sql,cursor.rowcount,getattr(cursor,'name',None)))
        connection=session.connection()
        event.listen(connection,'after_cursor_execute',capture)
        try:
            assert plan(True)==expected and expected['waves']
        finally:
            event.remove(connection,'after_cursor_execute',capture)
        assert any('percentile_disc' in sql and count==5 for sql,count,_ in queries)
        assert any('ORDER BY objects.object_key' in sql and name for sql,_,name in queries)


def test_inventory_console_page_skips_full_count_in_postgres(pricing_postgres):
    engine=pricing_postgres
    main.Base.metadata.create_all(engine)
    factory=sessionmaker(bind=engine,expire_on_commit=False)
    with factory.begin() as session:
        source=main.Source(name='inventory-load',s3_bucket='test-bucket',aws_region='us-east-1',destination_bucket='test-dest')
        session.add(source);session.flush();identity=source.id
        session.execute(insert(main.ObjectRecord),[dict(source_id=identity,object_key=f'object-{i:05}',size_bytes=1,
            storage_class='STANDARD',state='DISCOVERED',is_current_revision=True) for i in range(5000)])
    statements=[]
    def capture(_connection,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        with factory() as session:
            page=main.list_inventory(identity,request=SimpleNamespace(headers={}),response=Response(),
                limit=10,offset=0,after_key='',after_id=0,search='',session=session,include_total=False)
    finally:
        event.remove(engine,'before_cursor_execute',capture)
    assert page['total'] is None and len(page['items'])==10 and page['next_cursor'] is not None
    assert not any('count(' in sql for sql in statements)
    with factory() as session:
        legacy=main.list_inventory(identity,request=SimpleNamespace(headers={}),response=Response(),
            limit=10,offset=0,after_key='',after_id=0,search='',session=session)
    assert legacy['total']==5000


def test_project_operational_summary_transfers_counters_not_wave_entities(pricing_postgres):
    engine=pricing_postgres
    main.Base.metadata.create_all(engine)
    factory=sessionmaker(bind=engine,expire_on_commit=False)
    with factory.begin() as session:
        project=main.MigrationProject(name='synthetic-project')
        source=main.Source(name='synthetic-source',s3_bucket='test-bucket',aws_region='us-east-1',
            destination_bucket='test-dest',migration_project=project,status='DISCOVERED',
            discovery_inventory_objects=5000,discovery_size_bytes=5000)
        session.add(source);session.flush();project_id=project.id;source_id=source.id
        session.execute(insert(main.Wave),[dict(source_id=source.id,name=f'wave-{i:05}',max_bytes=100,
            restore_days=3,restore_tier='BULK',status='RESTORING' if i%2 else 'COMPLETED') for i in range(5000)])
    statements=[]
    def capture(_connection,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        with factory() as session:
            project=session.get(main.MigrationProject,project_id)
            result=main.migration_project_operational_summary(session,project)
            assert not any(isinstance(item,main.Wave) for item in session.identity_map.values())
    finally:
        event.remove(engine,'before_cursor_execute',capture)
    assert result['waves']=={'total':5000,'by_status':{'COMPLETED':2500,'RESTORING':2500}}
    assert any('count(waves.id)' in sql and 'group by waves.status' in sql for sql in statements)
    assert not any('from objects' in sql or 'join objects' in sql for sql in statements)
    statements.clear()
    event.listen(engine,'before_cursor_execute',capture)
    try:
        with factory() as session:
            project=session.get(main.MigrationProject,project_id)
            bounded=main.migration_project_operational_summary(session,project,managed_read=True)
            assert not any(isinstance(item,main.Wave) for item in session.identity_map.values())
    finally:
        event.remove(engine,'before_cursor_execute',capture)
    assert bounded['waves']=={'total':None,'by_status':None}
    assert bounded['status']=='UNKNOWN'
    assert not any('count(waves.id)' in sql or 'group by waves.status' in sql for sql in statements)
    assert any('from waves' in sql and 'limit' in sql for sql in statements)
    assert not any('from objects' in sql or 'join objects' in sql for sql in statements)
    with engine.begin() as connection:
        connection.execute(text('SET LOCAL enable_seqscan=off'))
        connection.execute(text('SET LOCAL enable_bitmapscan=off'))
        plan=connection.execute(text('EXPLAIN (ANALYZE, FORMAT JSON) '
            'SELECT status FROM waves WHERE source_id=:source LIMIT 257'), {'source':source_id}).scalar_one()
        nodes=list(_nodes(plan[0]['Plan']))
        assert any(node.get('Node Type')=='Index Scan' and node.get('Index Name')=='ix_waves_source_id' for node in nodes)
        assert nodes[0]['Actual Rows']==257


def test_project_wave_checkpoint_survives_connection_replacement(pricing_postgres,monkeypatch):
    engine=pricing_postgres
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        assert not project_pages.wave_index_ready(connection)
        with pytest.raises(project_pages.AccessPathUnavailable):
            project_pages.advance_checkpoint(connection,{'tenant_id':'test-checkpoint','generation':'a'*32},7,1,requested_version=3)
        connection.execute(text("CREATE INDEX test_wave_partial ON waves (source_id, id) WHERE status='COMPLETED'"))
        connection.execute(text('CREATE INDEX test_wave_reversed ON waves (id, source_id)'))
        assert not project_pages.wave_index_ready(connection)
        connection.execute(text('CREATE INDEX test_wave_source_id ON waves (source_id, id)'))
        assert project_pages.wave_index_ready(connection)
    factory=sessionmaker(bind=engine,expire_on_commit=False)
    with factory.begin() as session:
        source=main.Source(name='checkpoint-source',s3_bucket='test-bucket',aws_region='us-east-1',destination_bucket='test-dest')
        other=main.Source(name='other-source',s3_bucket='other-bucket',aws_region='us-east-1',destination_bucket='other-dest')
        session.add_all([source,other]);session.flush();identity=source.id
        session.execute(insert(main.Wave),[dict(source_id=other.id,name=f'other-{i:05}',max_bytes=100,
            restore_days=3,restore_tier='BULK',status='COMPLETED') for i in range(10000)])
        session.execute(insert(main.Wave),[dict(source_id=identity,name=f'wave-{i:04}',max_bytes=100,
            restore_days=3,restore_tier='BULK',status='RESTORING' if i%2 else 'COMPLETED') for i in range(513)])
    with engine.begin() as connection:
        connection.execute(text('ANALYZE waves'))
    current={'tenant_id':'test-checkpoint','generation':'a'*32}
    captured=[]
    def capture(_connection,_cursor,sql,params,_context,_many):
        if 'from waves' in sql.lower():captured.append((sql,params))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        with engine.begin() as connection:
            original=connection.execute(text("SELECT current_setting('enable_seqscan'),current_setting('enable_bitmapscan')")).one()
            first=project_pages.advance_checkpoint(connection,current,7,identity,requested_version=3,limit=256)
            assert not first['done'] and sum(first['counts'].values())==256
            assert connection.execute(text("SELECT current_setting('enable_seqscan'),current_setting('enable_bitmapscan')")).one()==original
    finally:
        event.remove(engine,'before_cursor_execute',capture)
    assert len(captured)==2 and 'limit' in captured[0][0].lower()
    with engine.connect() as connection:
        connection.execute(text('SET LOCAL enable_seqscan=off'))
        connection.execute(text('SET LOCAL enable_bitmapscan=off'))
        plan=connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+captured[0][0],captured[0][1]).scalar_one()
        metadata_plan=connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+captured[1][0],captured[1][1]).scalar_one()
    if isinstance(plan,str):plan=json.loads(plan)
    nodes=list(_nodes(plan[0]['Plan']))
    assert any(node.get('Index Name')=='test_wave_source_id' for node in nodes), json.dumps(plan)
    if isinstance(metadata_plan,str):metadata_plan=json.loads(metadata_plan)
    metadata_nodes=list(_nodes(metadata_plan[0]['Plan']))
    assert any(node.get('Index Name')=='waves_pkey' for node in metadata_nodes), json.dumps(metadata_plan)
    assert not any(node['Node Type']=='Seq Scan' for node in metadata_nodes)
    with engine.begin() as connection:
        original=connection.execute(text("SELECT current_setting('enable_seqscan'),current_setting('enable_bitmapscan')")).one()
        with pytest.raises(ValueError):
            with project_pages._bounded_planner(connection):
                raise ValueError('synthetic failure')
        assert connection.execute(text("SELECT current_setting('enable_seqscan'),current_setting('enable_bitmapscan')")).one()==original
    engine.dispose()
    with engine.begin() as connection:
        second=project_pages.advance_checkpoint(connection,current,7,identity,requested_version=3,limit=256)
        assert not second['done'] and sum(second['counts'].values())==512
    with engine.begin() as connection:
        final=project_pages.advance_checkpoint(connection,current,7,identity,requested_version=3,limit=256)
        assert final['done'] and final['counts']=={'COMPLETED':257,'RESTORING':256}
    fences=iter([True,False])
    monkeypatch.setattr(project_pages,'wave_fence_unchanged',lambda *_args:next(fences))
    with engine.begin() as connection:
        with pytest.raises(project_pages.CheckpointChanged):
            project_pages.advance_fenced_checkpoint(connection,current,8,identity,requested_version=3,
                receipt={'source_id':identity,'marker':'synthetic'},limit=256)
        assert connection.scalar(select(rm.snapshots.c.scope_id).where(rm.snapshots.c.tenant_id==current['tenant_id'],
            rm.snapshots.c.scope_type=='build/pwc/8')) is None


def test_global_recovery_plans_bound_each_metadata_page(pipeline_postgres):
    engine,factory,project,_source=pipeline_postgres
    with factory() as session:
        projects=[main.MigrationProject(name=f'load-project-{i:04}') for i in range(1024)]
        sources=[main.Source(name=f'load-source-{i:04}',s3_bucket=f'load-source-{i:04}',
            aws_region='us-east-1',destination_bucket=f'load-source-{i:04}',migration_project_id=project,
            status='DISCOVERED') for i in range(1024)]
        session.add_all(projects+sources);session.flush()
        project_ids=[row.id for row in projects];source_ids=[row.id for row in sources];session.commit()
    with engine.begin() as connection:
        control=rm.state(connection);tenant=control['tenant_id'];owner=rm.route_owner(control);stamp=rm.now()
        for family,identities in (('operations',project_ids),('source-summary',source_ids)):
            rm._upsert(connection,rm.snapshots,[dict(tenant_id=tenant,scope_type='ui/'+family,scope_id=identity,
                contract_version=rm.CONTRACT_VERSION,generation=control['generation'],version=control['version'],
                payload_json='{}',computed_at=stamp) for identity in identities],
                ('tenant_id','scope_type','scope_id'),('payload_json',))
        connection.execute(rm.routes.insert().values(tenant_id=owner,route='operations',scope_id=0,
            enabled=True,verified_version=control['version'],verified_at=stamp))
    measurements=[]
    for family in ('operations','source-summary'):
        if family=='source-summary':
            with engine.begin() as connection:
                connection.execute(update(rm.routes).where(rm.routes.c.tenant_id==owner,
                    rm.routes.c.route=='operations',rm.routes.c.scope_id==0).values(enabled=False))
                connection.execute(rm.routes.insert().values(tenant_id=owner,route=family,scope_id=0,
                    enabled=True,verified_version=control['version'],verified_at=stamp))
        with panels._repair_lock:panels._global_repair_cursors.pop(engine,None)
        captured=[]
        def capture(_connection,_cursor,sql,params,_context,_many):
            if 'has_snapshot' in sql and 'has_job' in sql:captured.append((sql,params))
        event.listen(engine,'before_cursor_execute',capture)
        try:
            with engine.begin() as connection:
                assert panels.enqueue_missing_global_panel(connection,rm.state(connection),control['version']+1)==0
        finally:
            event.remove(engine,'before_cursor_execute',capture)
        assert len(captured)==1
        sql,params=captured[0]
        assert 'objects' not in sql.lower() and 'transfer_queue_items' not in sql.lower()
        with engine.connect() as connection:
            document=connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql,params).scalar_one()
        if isinstance(document,str):document=json.loads(document)
        report=document[0];nodes=list(_nodes(report['Plan']))
        limits=[node for node in nodes if node['Node Type']=='Limit']
        assert limits and all(node['Actual Rows']<=32 for node in limits)
        assert not any(node.get('Relation Name') in {'objects','transfer_queue_items'} for node in nodes)
        measurements.append((family,round(report['Execution Time'],3),report['Plan'].get('Shared Hit Blocks',0),
                             report['Plan'].get('Shared Read Blocks',0)))
    print('synthetic_global_recovery_ms_hit_read=',measurements)
