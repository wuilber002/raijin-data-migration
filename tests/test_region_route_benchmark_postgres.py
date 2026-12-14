"""Optional synthetic benchmark; requires a disposable local PostgreSQL 16."""
import json
import os
from concurrent.futures import ThreadPoolExecutor
from statistics import median
from threading import Event
from time import monotonic

import pytest
from sqlalchemy import and_, event, insert, select, text
from sqlalchemy.dialects import postgresql
from sqlalchemy.orm import sessionmaker

from app import main, real_worker
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.skipif(os.environ.get('RAIJIN_REG01_BENCHMARK') != '1', reason='Explicit synthetic benchmark only')
def test_synthetic_per_object_route_check(pricing_postgres):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        account = main.AwsConnection(id=200, label='benchmark', secret_ocid='benchmark',
            aws_account_id='123456789012', default_region='us-east-1', control_bucket='legacy')
        profile = main.AwsConnectionRegion(id=200, aws_connection=account, aws_region='us-east-1',
            control_bucket='control', active=True, s3_addressing_style='auto')
        source = main.Source(id=200, name='benchmark', s3_bucket='benchmark', destination_bucket='destination',
            aws_region='us-east-1', aws_bucket_region='us-east-1', aws_connection=account,
            aws_connection_region=profile)
        main.freeze_source_endpoint_configuration(source, account)
        session.add(source)
        session.flush()
        source_id = source.id
    timings = []
    with Session() as session:
        for _ in range(20):
            assert real_worker.persisted_source_region_ready(session, source_id)
        for _ in range(500):
            started = monotonic()
            assert real_worker.persisted_source_region_ready(session, source_id)
            timings.append((monotonic() - started) * 1000)
    ordered = sorted(timings)
    print('REG01_SYNTHETIC_DISPATCH_GUARD '+json.dumps({'samples': len(ordered),
        'median_ms': round(median(ordered), 3), 'p95_ms': round(ordered[474], 3),
        'max_ms': round(ordered[-1], 3)}, sort_keys=True))


@pytest.mark.skipif(os.environ.get('RAIJIN_REG01_BENCHMARK') != '1', reason='Explicit synthetic benchmark only')
def test_synthetic_persisted_source_panel_region_overlay(pricing_postgres, monkeypatch):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    endpoints = dict(sts_endpoint_url=None, s3_endpoint_url=None, s3control_endpoint_url=None,
                     s3_addressing_style='auto', tls_ca_bundle_path=None)
    with engine.begin() as connection:
        connection.execute(insert(main.AwsConnectionRegion).values(id=200, aws_connection_id=1,
            aws_region='us-east-1', control_bucket='control', active=True, **endpoints))
        connection.execute(insert(main.Source), [dict(id=i, name=f'source-{i}', s3_bucket=f'bucket-{i}',
            destination_bucket='destination', aws_connection_id=1, aws_connection_region_id=200,
            aws_region='us-east-1', aws_bucket_region='us-east-1',
            aws_endpoint_snapshot_json=json.dumps(endpoints, sort_keys=True)) for i in range(1, 1001)])
    monkeypatch.setattr(main.console_read_panels, 'read', lambda *_: {'items':[
        {'id':i, 'name':f'source-{i}'} for i in range(1, 1001)]})
    timings, statements, query_counts = [], [], []
    def capture(_conn, _cursor, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        for _ in range(6):
            with sessionmaker(bind=engine)() as session:
                before = len(statements)
                started = monotonic()
                rows = main.list_sources(session)
                timings.append((monotonic() - started) * 1000)
                queries = statements[before:]
                query_counts.append(len(queries))
                assert len(rows) == 1000 and all(row['aws_region_alignment']['ready'] for row in rows)
                assert len(queries) <= 5 and not any(' from objects ' in query for query in queries)
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
    print('REG01_SYNTHETIC_PANEL_OVERLAY '+json.dumps({'sources':1000,
        'median_ms':round(median(timings[1:]), 3),
        'samples_ms':[round(value, 3) for value in timings[1:]],
        'max_queries':max(query_counts)}, sort_keys=True))


@pytest.mark.skipif(os.environ.get('RAIJIN_REG01_BENCHMARK') != '1', reason='Explicit synthetic benchmark only')
def test_synthetic_restore_queue_route_gate(pricing_postgres):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    endpoints = dict(sts_endpoint_url=None, s3_endpoint_url=None, s3control_endpoint_url=None,
                     s3_addressing_style='auto', tls_ca_bundle_path=None)
    snapshot = json.dumps(endpoints, sort_keys=True)
    with engine.begin() as connection:
        connection.execute(insert(main.AwsConnectionRegion), [dict(id=1, aws_connection_id=1,
            aws_region='us-east-1', control_bucket='control-bucket', active=True, **endpoints)])
        connection.execute(insert(main.Source), [dict(id=i, name=f'source-{i}', s3_bucket=f'bucket-{i}',
            destination_bucket='destination', aws_connection_id=1, aws_connection_region_id=1,
            aws_region='us-east-1', aws_bucket_region='us-east-1',
            aws_endpoint_snapshot_json='{}' if i <= 500 else snapshot) for i in range(1, 1001)])
        connection.execute(insert(main.Wave), [dict(id=i, source_id=i, name=f'wave-{i}', max_bytes=1,
            restore_days=3, restore_tier='BULK', status='READY_FOR_RESTORE') for i in range(1, 1001)])
        connection.execute(insert(main.Task), [dict(id=i, wave_id=(i-1)//10+1, kind='SUBMIT_BATCH_RESTORE',
            state='READY') for i in range(1, 10001)])
        connection.execute(text('ANALYZE sources'))
        connection.execute(text('ANALYZE waves'))
        connection.execute(text('ANALYZE tasks'))
    base = (select(main.Task.id).join(main.Wave).join(main.Source)
            .where(main.Task.state == 'READY', main.Task.kind == 'SUBMIT_BATCH_RESTORE')
            .order_by(main.Task.available_at, main.Task.id).limit(64)
            .with_for_update(skip_locked=True, of=main.Task))
    from app.region_route_guard import FIELDS, route_matches
    prior_guard = and_(
        select(main.AwsConnection.id).where(main.AwsConnection.id == main.Source.aws_connection_id,
            main.AwsConnection.archived_at.is_(None)).exists(),
        main.Source.aws_bucket_region.is_not(None), main.Source.aws_bucket_region != '',
        main.Source.aws_region == main.Source.aws_bucket_region,
        select(main.AwsConnectionRegion.id).where(
            main.AwsConnectionRegion.id == main.Source.aws_connection_region_id,
            main.AwsConnectionRegion.aws_connection_id == main.Source.aws_connection_id,
            main.AwsConnectionRegion.aws_region == main.Source.aws_bucket_region,
            main.AwsConnectionRegion.active.is_(True),
            route_matches(main.Source.aws_endpoint_snapshot_json,
                *(getattr(main.AwsConnectionRegion, field) for field in FIELDS))).exists())
    from sqlalchemy.sql import visitors
    from app.region_bucket_guard import valid_control_bucket
    current_guard = main.source_region_aligned_condition()
    regex_guard = visitors.replacement_traverse(current_guard, {}, lambda node:
        list(node.clauses)[0].regexp_match(r'^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$')
        if isinstance(node, valid_control_bucket) else None)
    queries = {'baseline': base, 'prior_regional_guard': base.where(prior_guard),
               'regex_regional_guard': base.where(regex_guard), 'regional_guard': base.where(current_guard)}
    timings, plans = {}, {}
    with engine.connect() as connection:
        compiled = {name: str(query.compile(dialect=postgresql.dialect(), compile_kwargs={'literal_binds': True}))
                    for name, query in queries.items()}
        assert 'translate(' not in compiled['regex_regional_guard'].lower()
        measured = {name: [] for name in queries}
        for iteration in range(8):
            order = list(queries) if iteration % 2 == 0 else list(reversed(queries))
            for name in order:
                sql = compiled[name]
                plan = connection.execute(text('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql)).scalar_one()
                if name != 'baseline' and iteration == 7:
                    def summarize(node):
                        return {'node':node['Node Type'], 'relation':node.get('Relation Name'),
                                'loops':node.get('Actual Loops'), 'rows':node.get('Actual Rows'),
                                'children':[summarize(child) for child in node.get('Plans', [])]}
                    plans[name] = summarize(plan[0]['Plan'])
                measured[name].append(plan[0]['Execution Time'])
                connection.rollback()
        for name, samples in measured.items():
            timings[name] = {'median_ms': round(median(samples[1:]), 3),
                             'samples_ms': [round(value, 3) for value in samples[1:]]}
        selected = list(connection.scalars(queries['regional_guard']))
        assert len(selected) == 64 and all(value > 5000 for value in selected)
        assert list(connection.scalars(queries['prior_regional_guard'])) == selected
        assert list(connection.scalars(queries['regex_regional_guard'])) == selected
    locked, release = Event(), Event()
    def first_consumer():
        with engine.begin() as connection:
            started = monotonic()
            ids = list(connection.scalars(queries['regional_guard']))
            elapsed = monotonic() - started
            locked.set()
            assert release.wait(15)
            return ids, elapsed
    def second_consumer():
        assert locked.wait(15)
        try:
            with engine.begin() as connection:
                started = monotonic()
                ids = list(connection.scalars(queries['regional_guard']))
                return ids, monotonic() - started
        finally:
            release.set()
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(first_consumer)
        second = pool.submit(second_consumer)
        first_ids, first_elapsed = first.result(timeout=20)
        second_ids, second_elapsed = second.result(timeout=20)
    assert len(first_ids) == len(second_ids) == 64 and not set(first_ids).intersection(second_ids)
    assert min(first_ids + second_ids) > 5000
    print('REG01_SYNTHETIC_QUEUE_BENCHMARK '+json.dumps({'sources':1000, 'tasks':10000,
        'blocked_first_tasks':5000, 'limit':64, 'timings':timings, 'plans':plans,
        'concurrent_consumers':2, 'concurrent_ms':[round(first_elapsed*1000, 3), round(second_elapsed*1000, 3)]}, sort_keys=True))


@pytest.mark.skipif(os.environ.get('RAIJIN_REG01_BENCHMARK') != '1', reason='Explicit synthetic benchmark only')
def test_synthetic_global_transfer_selection_gate(pricing_postgres, monkeypatch):
    from sqlalchemy import true
    from test_restored_transfer_priority import queued
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    # The shared synthetic fixture inserts connection #1 explicitly.
    with engine.begin() as connection:
        connection.execute(text("SELECT setval(pg_get_serial_sequence('aws_connections', 'id'), "
                                "(SELECT max(id) FROM aws_connections), true)"))
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session() as session:
        ids = {queued(session, f'bench-{number}', restored=number % 3 == 0)[0].id
               for number in range(30)}
    original = main.source_region_aligned_condition
    samples = {'without_gate': [], 'with_gate': []}
    selected = {}
    for iteration in range(6):
        order = list(samples) if iteration % 2 == 0 else list(reversed(samples))
        for name in order:
            monkeypatch.setattr(main, 'source_region_aligned_condition', original if name == 'with_gate' else true)
            with Session() as session:
                start = monotonic()
                item = main.select_global_transfer_lane_candidate(session, ids, record_decision=False)
                samples[name].append((monotonic() - start) * 1000)
                assert item is not None
                selected[name] = item.id
    monkeypatch.setattr(main, 'source_region_aligned_condition', original)
    assert selected['without_gate'] == selected['with_gate']
    print('REG01_SYNTHETIC_TRANSFER_GATE '+json.dumps({'sources':len(ids),
        'selected_item':selected['with_gate'], 'timings':{name:{
            'median_ms':round(median(values[1:]), 3),
            'samples_ms':[round(value, 3) for value in values[1:]]} for name, values in samples.items()}}, sort_keys=True))
