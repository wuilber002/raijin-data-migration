"""Exact board milestones, compensated Root inputs and bounded indexed reads."""
from datetime import datetime, timedelta, timezone
import json
import time

import pytest
from sqlalchemy import case, delete, event, func, select, text, update

from app import main, console_flight_board_inputs as board
from app import console_read_models as rm, console_read_panels as panels
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_cost_pricing_reads_postgres import pricing_postgres


def seed(factory, source):
    at = datetime(2026, 10, 1, 1, 2, 3, 456789, tzinfo=timezone.utc)
    with factory() as session:
        waves = [main.Wave(source_id=source, name='board-'+name, status='RESTORING',
            planner_mode='DYNAMIC', max_bytes=100, restore_days=3, restore_tier='BULK') for name in ('first', 'other')]
        session.add_all(waves); session.flush()
        rows = [
            main.ObjectRecord(source_id=source, wave_id=waves[0].id, object_key='historical-no-request',
                state='DISCOVERED', size_bytes=10, is_current_revision=False,
                restored_at=at, restore_expires_at=at+timedelta(days=4)),
            main.ObjectRecord(source_id=source, wave_id=waves[0].id, object_key='state-without-timestamp',
                state='TRANSFERRED', size_bytes=20, restore_requested_at=at+timedelta(hours=1),
                restore_expires_at=at+timedelta(days=5)),
            main.ObjectRecord(source_id=source, wave_id=waves[0].id, object_key='timestamp-despite-failed-state',
                state='FAILED', size_bytes=30, restore_requested_at=at+timedelta(hours=2),
                restored_at=at+timedelta(hours=3), transfer_started_at=at+timedelta(hours=4),
                transferred_at=at+timedelta(hours=5), restore_expires_at=at+timedelta(days=1)),
            main.ObjectRecord(source_id=source, wave_id=waves[0].id, object_key='another-without-timestamp',
                state='RESTORED', size_bytes=40),
        ]
        session.add_all(rows); session.commit()
        return [wave.id for wave in waves], [row.id for row in rows], at


def reference(factory, wave):
    o = main.ObjectRecord
    with factory() as session:
        total, restored, transferred, requested, first, last, started, completed, expiry = session.execute(select(
            func.count(o.id), func.count(o.restored_at), func.count(o.transferred_at),
            func.min(o.restore_requested_at), func.min(o.restored_at), func.max(o.restored_at),
            func.min(o.transfer_started_at), func.max(o.transferred_at),
            func.min(case((o.transferred_at.is_(None), o.restore_expires_at), else_=None)))
            .where(o.wave_id == wave)).one()
    return dict(total_objects=total, restored_objects=restored, transferred_objects=transferred,
        restore_requested_at=rm.facts.timestamp(requested), first_available_at=rm.facts.timestamp(first),
        last_available_at=rm.facts.timestamp(last) if total and restored==total else None,
        transfer_started_at=rm.facts.timestamp(started),
        transfer_completed_at=rm.facts.timestamp(completed) if total and transferred==total else None,
        nearest_pending_expiry_at=rm.facts.timestamp(expiry))


def point(engine, wave):
    with engine.connect() as connection:
        value = rm.published_payload(connection, board.SCOPE, wave)
    times = dict(value['object_times'])
    for field in board.TIMES:
        times[field] = rm.facts.timestamp(times[field])
    return value, times


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_root_point_matches_timestamp_truth_not_states_or_current_revision(request, backend):
    engine, factory, _project, source = request.getfixturevalue('fixture' if backend=='sqlite' else 'pipeline_postgres')
    waves, objects, at = seed(factory, source); settle(engine)
    value, times = point(engine, waves[0])
    assert times == reference(factory, waves[0])
    assert (times['total_objects'], times['restored_objects'], times['transferred_objects']) == (4, 2, 1)
    assert times['first_available_at'] == at and times['nearest_pending_expiry_at'] == at+timedelta(days=4)
    assert times['last_available_at'] is times['transfer_completed_at'] is None
    assert (value['protocol'], value['source_id'], value['wave_id']) == (board.VERSION, source, waves[0])
    assert point(engine, waves[1])[1] == reference(factory, waves[1])
    # These report extrema intentionally remain request-filtered.
    with engine.connect() as connection:
        current = rm.state(connection)
        assert rm.facts.edge(connection, current['tenant_id'], 'objects', 'wave', waves[0], 'restored_at') == at+timedelta(hours=3)
    with factory() as session:
        for index, identity in enumerate(objects):
            row = session.get(main.ObjectRecord, identity)
            row.restored_at = at+timedelta(hours=10+index)
            row.transferred_at = at+timedelta(hours=20+index)
        session.commit()
    settle(engine)
    times = point(engine, waves[0])[1]
    assert times == reference(factory, waves[0])
    assert times['last_available_at'] == at+timedelta(hours=13)
    assert times['transfer_completed_at'] == at+timedelta(hours=23)
    assert times['nearest_pending_expiry_at'] is None
    with factory() as session:
        session.get(main.ObjectRecord, objects[0]).wave_id = waves[1]
        session.delete(session.get(main.ObjectRecord, objects[-1])); session.commit()
    settle(engine)
    assert point(engine, waves[0])[1] == reference(factory, waves[0])
    assert point(engine, waves[1])[1] == reference(factory, waves[1])
    # Alias/counter replacements subtract the old owner, not add another copy.
    with factory() as session:
        row = session.get(main.ObjectRecord, objects[0]); row.wave_id = None; session.commit()
    settle(engine)
    assert point(engine, waves[1])[1] == reference(factory, waves[1])


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_wave_builder_is_readonly_bounded_and_does_not_scan_domain_history(request, backend):
    engine, factory, _project, source = request.getfixturevalue('fixture' if backend=='sqlite' else 'pipeline_postgres')
    waves, _objects, _at = seed(factory, source); settle(engine)
    statements = []
    def guard(_c, _cursor, statement, parameters, _context, _many):
        sql = ' '.join(statement.lower().split()); statements.append(sql)
        assert not sql.startswith(('insert ', 'update ', 'delete ', 'create ', 'alter '))
        assert not any(token in sql for token in ('count(', 'sum(', 'group by', 'select *'))
        if ' offset ' in sql:
            # SQLite compiles every LIMIT with an implicit OFFSET 0. No
            # caller-controlled/deep offset is allowed; PostgreSQL has none.
            assert backend=='sqlite' and parameters[-1]==0
        assert not any('from '+name in sql or 'join '+name in sql for name in (
            'objects', 'tasks', 'restore_attempts', 'transfer_queue_items', 'transfer_lane_segments'))
    with engine.begin() as connection:
        if backend=='postgres': connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        current = rm.state(connection)
        event.listen(connection, 'before_cursor_execute', guard)
        try:
            with panels.building(connection, current['tenant_id']) as view:
                value = board.build(view, waves[0])
        finally: event.remove(connection, 'before_cursor_execute', guard)
    assert value['object_times'] == reference(factory, waves[0])
    edges = [sql for sql in statements if 'from console_read_facts ' in sql and 'order by' in sql]
    assert len(edges) == 5 and all('limit' in sql and 'wave_id =' in sql for sql in edges)
    assert len([sql for sql in edges if 'substr(' in sql and 'state' in sql]) == 1
    heads = [sql for sql in statements if 'from console_report_records ' in sql]
    assert len(heads) == 1 and 'payload_json' not in heads[0] and 'limit' in heads[0]
    cells = [sql for sql in statements if 'from console_read_cells ' in sql]
    assert len(cells) == 4 and all('substr(' in sql for sql in cells)
    assert any('dimension >=' in sql and 'dimension <' in sql and 'limit' in sql for sql in cells)


def test_upgrade_only_rewinds_active_checkpoints_without_inventory_or_flags(fixture):
    engine, _factory, _project, _source = fixture
    with engine.begin() as connection:
        active = rm.state(connection)
        other = dict(active, id=2, tenant_id='inactive-board', capture_enabled=False)
        connection.execute(rm.control.insert().values(**other))
        for owner in (active['tenant_id'], other['tenant_id'], 'retired-board'):
            connection.execute(delete(rm.facts.checkpoint).where(rm.facts.checkpoint.c.tenant_id==owner))
            connection.execute(rm.facts.checkpoint.insert(), [dict(tenant_id=owner, entity_type=kind,
                cursor_id=777, done=True) for kind in ('objects', 'waves', 'tasks')])
            connection.execute(delete(rm.facts.panel_bootstrap).where(rm.facts.panel_bootstrap.c.tenant_id==owner))
            connection.execute(rm.facts.panel_bootstrap.insert().values(tenant_id=owner, source_cursor=51,
                project_cursor=52, sources_done=True, projects_done=True, wave_cursor=53, waves_done=True))
        controls = list(connection.execute(select(rm.control))); routes = list(connection.execute(select(rm.routes)))
        statements = []
        def guard(_c, _cursor, statement, *_args): statements.append(' '.join(statement.lower().split()))
        event.listen(connection, 'before_cursor_execute', guard)
        try: board.prepare_upgrade(connection)
        finally: event.remove(connection, 'before_cursor_execute', guard)
        assert len(statements)==3
        assert not any('from objects' in sql or 'from console_read_contributions' in sql for sql in statements)
        for row in connection.execute(select(rm.facts.checkpoint)).mappings():
            assert (row['cursor_id'], row['done']) == (777,True)
        for row in connection.execute(select(rm.facts.panel_bootstrap)).mappings():
            assert (row['source_cursor'], row['project_cursor'], row['sources_done'], row['projects_done']) == (51,52,True,True)
            assert (row['wave_cursor'], row['waves_done']) == ((0,False) if row['tenant_id']==active['tenant_id'] else (53,True))
            assert (row['board_cursor'],row['board_done'])==((0,False) if row['tenant_id']==active['tenant_id'] else (0,True))
        assert list(connection.execute(select(rm.control))) == controls
        assert list(connection.execute(select(rm.routes))) == routes


@pytest.mark.parametrize('mode', ['missing', 'incomplete', 'negative', 'boolean', 'oversized', 'unknown-key', 'count-disagrees'])
def test_unknown_or_corrupt_counts_never_publish_zero_and_keep_the_previous_point(fixture, mode):
    engine, factory, _project, source = fixture
    waves, _objects, _at = seed(factory, source); settle(engine)
    previous = point(engine, waves[0])[0]
    with engine.begin() as connection:
        current = rm.state(connection)
        key = (rm.cells.c.tenant_id==current['tenant_id'], rm.cells.c.scope_type=='wave',
            rm.cells.c.scope_id==waves[0], rm.cells.c.dimension==board.DIMENSION)
        values = dict(objects=4, restored_objects=2, transferred_objects=1)
        if mode=='missing': connection.execute(delete(rm.cells).where(*key))
        else:
            if mode=='incomplete': values['objects']=3
            if mode=='negative': values['restored_objects']=-1
            if mode=='boolean': values['restored_objects']=True
            if mode=='unknown-key': values['unexpected']=1
            if mode=='count-disagrees': values['restored_objects']=0
            raw = 'x'*(board.MAX_POINT+1) if mode=='oversized' else json.dumps(values)
            connection.execute(update(rm.cells).where(*key).values(metrics_json=raw))
        with panels.building(connection, current['tenant_id']) as view:
            with pytest.raises(board.InputsPending if mode in ('missing','incomplete') else rm.ProjectionUnavailable):
                board.build(view, waves[0])
    assert point(engine, waves[0])[0] == previous


def test_aliases_are_sparse_and_have_no_expiry_clock_or_operational_owner(fixture):
    engine, factory, _project, source = fixture
    waves, _objects, _at = seed(factory, source); settle(engine)
    with engine.connect() as connection:
        rows = list(connection.execute(select(rm.facts.facts).where(rm.facts.facts.c.entity_type==board.ALIAS)).mappings())
        assert len(rows)==3
        assert all(row['expiry_accounted'] and row['wave_id']==waves[0] for row in rows)
        assert connection.scalar(select(rm.changes.c.entity_id).where(rm.changes.c.entity_type==board.ALIAS)) is None
    assert board.FAMILY not in panels.READERS and not panels.valid_scope(board.FAMILY, waves[0])


def test_builder_rejects_unadmitted_or_expired_context_and_invalid_identity(fixture):
    engine, factory, _project, source = fixture
    waves, _objects, _at = seed(factory, source); settle(engine)
    with engine.begin() as connection:
        current = rm.state(connection)
        with panels.building(connection, current['tenant_id']) as view:
            for identity in (True, 0, -1, 2**63, '1'):
                with pytest.raises(ValueError): board.build(view, identity)
            view.deadline = time.monotonic()-1
            with pytest.raises(rm.ProjectionUnavailable): board.build(view, waves[0])
        with pytest.raises(RuntimeError): board.build(view, waves[0])


def test_legacy_packet_replay_resumes_through_root_without_double_counting(fixture):
    engine, factory, _project, source = fixture
    waves, _objects, _at = seed(factory, source); settle(engine)
    expected = reference(factory, waves[0])
    with engine.begin() as connection:
        current = rm.state(connection)
        # Exact pre-v110 state: no counters/aliases/points from the new family.
        connection.execute(delete(rm.cells).where(rm.cells.c.dimension==board.DIMENSION))
        connection.execute(delete(rm.facts.facts).where(rm.facts.facts.c.entity_type==board.ALIAS))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type==board.SCOPE))
        rows=list(connection.execute(select(rm.ledger.c.entity_id,rm.ledger.c.payload_json)
            .where(rm.ledger.c.tenant_id==current['tenant_id'],rm.ledger.c.entity_type=='objects')))
        for identity, raw in rows:
            value=json.loads(raw)
            for field in ('board_input_version','board_pending_expiry_at'): value.pop(field,None)
            connection.execute(update(rm.ledger).where(rm.ledger.c.tenant_id==current['tenant_id'],
                rm.ledger.c.entity_type=='objects',rm.ledger.c.entity_id==identity).values(payload_json=rm.dumps(value)))
        board.prepare_upgrade(connection)
        with panels.building(connection,current['tenant_id']) as view:
            with pytest.raises(board.InputsPending): board.build(view,waves[0])
    # One committed page, then another connection: no process-local baseline.
    with rm.projection_transaction(engine) as connection:
        assert rm._lock(connection)
        used,done=board.advance(connection,rm.state(connection),1)
        assert used==1 and done is False
    with engine.connect() as connection:
        before=connection.execute(select(rm.facts.panel_bootstrap.c.board_cursor).where(
            rm.facts.panel_bootstrap.c.tenant_id==rm.state(connection)['tenant_id'])).scalar_one()
        assert before>0
    settle(engine)
    assert point(engine,waves[0])[1]==expected
    # Explicitly repeating the bounded replay replaces, never adds, receipts.
    with engine.begin() as connection: board.prepare_upgrade(connection)
    settle(engine)
    assert point(engine,waves[0])[1]==expected


def test_new_membership_blocks_partial_publication_until_ordinary_ack(fixture):
    engine,factory,_project,source=fixture
    waves,_objects,_at=seed(factory,source);settle(engine)
    with factory() as session:
        session.add(main.ObjectRecord(source_id=source,wave_id=waves[0],object_key='new-membership',
            size_bytes=1,state='DISCOVERED'));session.commit()
    with engine.begin() as connection:
        current=rm.state(connection)
        with panels.building(connection,current['tenant_id']) as view:
            with pytest.raises(rm.membership.MembershipPending): board.build(view,waves[0])
        stamp=rm.now();old=stamp-timedelta(days=1)
        rm._upsert(connection,rm.facts.panel_jobs,dict(tenant_id=current['tenant_id'],family=board.FAMILY,
            scope_id=waves[0],queued_at=old,due_at=old,attempts=0,requested_version=current['version']),
            ('tenant_id','family','scope_id'),('queued_at','due_at','attempts','requested_version'))
        assert panels.tick(connection,current,current['version'],max_units=1)==1
        job=connection.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.tenant_id==current['tenant_id'],
            rm.facts.panel_jobs.c.family==board.FAMILY,rm.facts.panel_jobs.c.scope_id==waves[0])).mappings().one()
        assert job['error_code']=='MEMBERSHIP_PENDING' and job['attempts']==0
        assert rm.facts.timestamp(job['queued_at'])>=stamp
    settle(engine)
    assert point(engine,waves[0])[1]==reference(factory,waves[0])


def test_postgres_temporal_seeks_do_not_scan_twenty_thousand_rows(pipeline_postgres,record_testsuite_property):
    engine,factory,_project,source=pipeline_postgres
    waves,_objects,_at=seed(factory,source);settle(engine)
    with engine.connect() as connection:
        transaction=connection.begin()
        try:
            current=rm.state(connection)
            connection.execute(text('''INSERT INTO console_read_facts
              (tenant_id,entity_type,entity_id,source_id,wave_id,attempted,pending,scheduled,
               expiry_accounted,restored_at,expires_at)
              SELECT :tenant,:kind,1000000+n,:source,:wave,false,false,false,true,
                TIMESTAMPTZ '2026-09-01 00:00:00+00'+n*INTERVAL '1 second',
                TIMESTAMPTZ '2026-11-01 00:00:00+00'+n*INTERVAL '1 second'
              FROM generate_series(1,20000) AS n'''),dict(tenant=current['tenant_id'],
                kind=board.ALIAS,source=source,wave=waves[0]))
            connection.exec_driver_sql('ANALYZE console_read_facts')
            for field,last in (('restored_at',False),('restored_at',True),('expires_at',False)):
                table=rm.facts.facts;column=table.c[field]
                query=select(column).where(table.c.tenant_id==current['tenant_id'],
                    table.c.entity_type==board.ALIAS,table.c.wave_id==waves[0],column.is_not(None))\
                    .order_by(column.desc() if last else column.asc()).limit(1)
                sql=str(query.compile(dialect=connection.dialect,compile_kwargs={'literal_binds':True}))
                plan=connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql).scalar_one()[0]['Plan']
                def nodes(value):
                    yield value
                    for child in value.get('Plans',[]):yield from nodes(child)
                assert plan['Node Type']=='Limit' and plan['Actual Rows']==1
                assert any(node.get('Index Name')=='ix_console_facts_wave_'+field for node in nodes(plan))
                assert not any(node['Node Type'] in ('Seq Scan','Sort') for node in nodes(plan))
                assert sum(plan.get(key,0) for key in ('Shared Hit Blocks','Shared Read Blocks'))<64
                record_testsuite_property('board_'+field+('_last' if last else '_first'),json.dumps(plan,sort_keys=True))
        finally: transaction.rollback()  # Derived synthetic evidence never reaches a published point.


@pytest.mark.parametrize('bad_packet',[False,True])
@pytest.mark.parametrize('kind', ['objects', 'restore_attempts'])
def test_private_replay_cannot_starve_or_roll_back_other_panels(fixture,bad_packet,kind):
    engine,factory,_project,source=fixture
    waves,_objects,at=seed(factory,source)
    if kind=='restore_attempts':
        with factory() as session:
            session.add(main.RestoreAttempt(wave_id=waves[0],aws_region='us-east-1',created_at=at))
            session.commit()
    settle(engine)
    cursor,_done,replay=board.REPLAYS[kind]
    with engine.begin() as connection:
        current=rm.state(connection);stamp=rm.now()
        board.prepare_upgrade(connection,kind=kind)
        assert rm.facts.ready(connection,current['tenant_id'])  # No global checkpoint rewind.
        connection.execute(delete(rm.cells).where(rm.cells.c.tenant_id==current['tenant_id'],
            rm.cells.c.scope_type=='wave',rm.cells.c.scope_id==waves[0],
            rm.cells.c.dimension==(board.DIMENSION if kind=='objects' else board.ATTEMPT_DIMENSION)))
        if bad_packet:
            first=connection.scalar(select(rm.ledger.c.entity_id).where(rm.ledger.c.tenant_id==current['tenant_id'],
                rm.ledger.c.entity_type==kind).order_by(rm.ledger.c.entity_id).limit(1))
            connection.execute(update(rm.ledger).where(rm.ledger.c.tenant_id==current['tenant_id'],
                rm.ledger.c.entity_type==kind,rm.ledger.c.entity_id==first).values(payload_json='invalid-json'))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type=='ui/source-report-wave',
            rm.snapshots.c.scope_id==waves[1]))
        for family,identity,age in ((board.FAMILY,waves[0],3),('source-report-wave',waves[1],2),(replay,0,1)):
            rm._upsert(connection,rm.facts.panel_jobs,dict(tenant_id=current['tenant_id'],family=family,
                scope_id=identity,queued_at=stamp-timedelta(days=age),due_at=stamp-timedelta(days=age),
                attempts=0,requested_version=current['version']),('tenant_id','family','scope_id'),
                ('queued_at','due_at','attempts','requested_version'))
        assert panels.tick(connection,current,current['version'],max_units=1)==1  # Missing point yields its place.
        assert panels.tick(connection,current,current['version'],max_units=1)==1  # Other report advances.
        assert connection.scalar(select(rm.snapshots.c.scope_id).where(rm.snapshots.c.scope_type=='ui/source-report-wave',
            rm.snapshots.c.scope_id==waves[1]))==waves[1]
        assert panels.tick(connection,current,current['version'],max_units=1)==1
        progress=connection.scalar(select(rm.facts.panel_bootstrap.c[cursor]).where(
            rm.facts.panel_bootstrap.c.tenant_id==current['tenant_id']))
        assert (progress==0) is bad_packet
        job=connection.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.tenant_id==current['tenant_id'],
            rm.facts.panel_jobs.c.family==replay)).mappings().one()
        assert job['attempts']==int(bad_packet)
        assert (job['error_code']=='ProjectionUnavailable') is bad_packet
        assert rm.state(connection)['state']=='SHADOW'


@pytest.mark.parametrize('kind', ['objects', 'restore_attempts'])
def test_inherited_namespace_requests_only_one_pass_and_preserves_error_backoff(fixture, kind):
    engine,_factory,_project,_source=fixture
    with engine.begin() as connection:
        current=rm.state(connection);table=rm.facts.panel_bootstrap
        cursor, done, family=board.REPLAYS[kind]
        key=(rm.facts.panel_jobs.c.tenant_id==current['tenant_id'],rm.facts.panel_jobs.c.family==family,
            rm.facts.panel_jobs.c.scope_id==0)
        assert connection.scalar(select(table.c[done]).where(table.c.tenant_id==current['tenant_id'])) is True
        board.request_replay(connection,current,kind=kind)
        assert connection.scalar(select(table.c[done]).where(table.c.tenant_id==current['tenant_id'])) is False
        future=rm.now()+timedelta(minutes=5)
        connection.execute(update(rm.facts.panel_jobs).where(*key).values(attempts=3,due_at=future,error_code='ProjectionUnavailable'))
        board.request_replay(connection,current,kind=kind)
        job=connection.execute(select(rm.facts.panel_jobs).where(*key)).mappings().one()
        assert job['attempts']==3 and job['error_code']=='ProjectionUnavailable'
        assert rm.facts.timestamp(job['due_at'])==future
        connection.execute(update(table).where(table.c.tenant_id==current['tenant_id']).values(**{done:True,cursor:99}))
        connection.execute(delete(rm.facts.panel_jobs).where(*key))
        board.request_replay(connection,current,kind=kind)
        assert connection.execute(select(rm.facts.panel_jobs).where(*key)).first() is None
