"""Complete namespaced recovery trees participate in the durable key proof."""

import json
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import MetaData, delete, event, select, text, update

from app import main, console_read_models as rm, console_archive_index as archive
from app import console_batch_validation as proof, console_generation_rebuild as rebuild
from app import console_generation_validation as validation, console_generation_cutover as cutover
from app import console_recovery_fragments as source, production_migrations as migrations
from test_console_archive_index import indexed, captured, session, isolated_database_advisory_key


@pytest.fixture
def expanded_index(captured):
    bodies = dict(captured.bodies)
    objects = json.loads(bodies['objects_json'])
    objects.extend(dict(objects[-1], id=identity, key='tail/'+str(identity)) for identity in range(13, 81))
    bodies['objects_json'] = json.dumps(objects, ensure_ascii=False)
    report = json.loads(bodies['report_json'])
    report.update(objects=len(objects), bytes=sum(item['size_bytes'] for item in objects))
    bodies['report_json'] = json.dumps(report, ensure_ascii=False)
    with captured.engine.begin() as connection:
        connection.execute(update(main.WaveRecoverySnapshot).where(main.WaveRecoverySnapshot.wave_id == 1).values(**bodies))
        source.record(connection, 1, bodies, rm.now())
    rm.start_bootstrap(captured.engine, source_id=1)
    from test_console_archive_index import finish as finish_index
    finish_index(captured)
    return captured


@pytest.fixture
def pair(expanded_index):
    engine = expanded_index.engine
    with engine.begin() as connection:
        active = dict(rm.state(connection))
        candidate = dict(active, id=2, tenant_id='archive-candidate-'+uuid4().hex[:12], generation=uuid4().hex)
        connection.execute(rm.control.insert().values(**candidate))
        stamp = rm.now()
        connection.execute(rebuild.jobs.insert().values(id=1, execution_id=uuid4().hex,
            active_tenant=active['tenant_id'], candidate_tenant=candidate['tenant_id'], active_generation=active['generation'],
            schema_revision=migrations.PRODUCTION_SCHEMA_VERSION, state='BUILDING', cohort_cursor=0, source_cursor=0,
            copied_members=0, scheduling_turn=0, candidate_failures=0, created_at=stamp, updated_at=stamp))
        job = dict(rebuild.current(connection)); validation.prepare(connection, job['execution_id'])
        rows = [dict(row, tenant_id=candidate['tenant_id']) for row in connection.execute(select(archive.nodes).where(
            archive.nodes.c.tenant_id == active['tenant_id'])).mappings()]
        assert len(rows) > 70
        connection.execute(archive.nodes.insert(), rows)
        # The finite baseline must work for pre-existing rows, not only live
        # insertion notifications. No canonical artifact is duplicated.
        connection.execute(delete(proof.dirty))
    return SimpleNamespace(engine=engine, job=job, left=active['tenant_id'], right=candidate['tenant_id'], rows=rows)


def advance(value, *, size=8, turns=1):
    for _ in range(turns):
        with value.engine.begin() as connection:
            assert rm._lock(connection)
            assert 0 <= proof.advance(connection, value.job, size) <= size


def finish(value, *, size=32):
    for _ in range(200):
        advance(value, size=size)
        with value.engine.connect() as connection:
            if not proof.pending(connection, value.job): return
    with value.engine.connect() as connection: pytest.fail(str(proof.diagnostics(connection, value.job)))


def leaf(value):
    # A deep key outside every initial archived object preview. This is a
    # metadata scalar span, never a body reconstructed from the saved Text.
    with value.engine.connect() as connection:
        artifact = connection.scalar(select(source.heads.c.artifact_id).where(source.heads.c.wave_id == 1,
            source.heads.c.kind == 'objects_json'))
    return next(row for row in reversed(value.rows) if row['artifact_id'] == artifact and row['kind'] == 'number'
        and row['node_id'] > 300 and row['end']-row['start'] > 1)


def test_full_tree_baseline_uses_bounded_pk_metadata_not_originals_or_fragments(pair):
    queries = []
    def record(_c, _cu, sql, *_a): queries.append(' '.join(sql.lower().split()))
    event.listen(pair.engine, 'before_cursor_execute', record)
    try: finish(pair, size=7)
    finally: event.remove(pair.engine, 'before_cursor_execute', record)
    with pair.engine.connect() as connection:
        current = proof.get(connection, pair.job)
        assert current['phase'] == 'DONE' and current['comparisons'] == len(pair.rows)
        assert current['archive_ceiling_key'] == max(row['artifact_id'] for row in pair.rows)
    bodies = [sql for sql in queries if ' from console_archive_nodes ' in sql and 'key_json' in sql]
    assert bodies and all('substr(' in sql and 'node_id =' in sql for sql in bodies)
    assert not any(word in sql for sql in queries for word in (' from wave_recovery_snapshots ',
        ' from console_recovery_fragments ', 'report_json', 'objects_json', 'manifest_csv', 'count(', 'sum('))


@pytest.mark.parametrize('damage', ['span', 'delete', 'items', 'kind', 'extra-node'])
def test_deep_drift_invalidates_ready_and_cannot_hide_behind_matching_preview(pair, damage):
    finish(pair)
    row = leaf(pair)
    key = ((archive.nodes.c.tenant_id == pair.right) & (archive.nodes.c.artifact_id == row['artifact_id'])
        & (archive.nodes.c.node_id == row['node_id']))
    with pair.engine.begin() as connection:
        connection.execute(update(validation.control).values(state='READY', seed_phase='DONE', ready_at=rm.now()))
        connection.execute(update(rebuild.jobs).values(state='READY'))
        if damage == 'span': connection.execute(update(archive.nodes).where(key).values(start=row['start']+1))
        elif damage == 'delete': connection.execute(delete(archive.nodes).where(key))
        elif damage == 'items': connection.execute(update(archive.nodes).where(key).values(items=999))
        elif damage == 'kind': connection.execute(update(archive.nodes).where(key).values(kind='future-kind'))
        else: connection.execute(archive.nodes.insert().values(**dict(row, node_id=999999)))
        assert proof.pending(connection, pair.job)
        assert rebuild.current(connection)['state'] == 'VALIDATING'
        assert connection.scalar(select(validation.control.c.ready_at)) is None
    advance(pair, turns=4)
    with pair.engine.connect() as connection:
        errors = list(connection.scalars(select(proof.dirty.c.error_code)))
        assert errors and set(errors) <= {'CONTENT_MISMATCH', 'ArchivePending'}
    with pair.engine.begin() as connection:
        connection.execute(delete(archive.nodes).where(archive.nodes.c.tenant_id == pair.right,
            archive.nodes.c.artifact_id == row['artifact_id'], archive.nodes.c.node_id.in_([row['node_id'], 999999])))
        connection.execute(archive.nodes.insert().values(**row))
    finish(pair)


def test_baseline_progress_and_late_node_insertions_do_not_reset_frontier(pair):
    advance(pair, size=1)
    row = leaf(pair)
    for turn in range(25):
        with pair.engine.begin() as connection:
            for tenant in (pair.left, pair.right):
                connection.execute(archive.nodes.insert().values(**dict(row, tenant_id=tenant, node_id=100000+turn)))
        advance(pair, size=16)
    finish(pair)
    with pair.engine.connect() as connection:
        checkpoint = proof.get(connection, pair.job)
        assert checkpoint['archive_ceiling_attempt'] < 100000


def test_unknown_document_and_unknown_node_protocol_do_not_match_even_on_both_sides(pair):
    finish(pair)
    row = leaf(pair); unknown = 'f'*32
    with pair.engine.begin() as connection:
        for tenant in (pair.left, pair.right):
            connection.execute(archive.nodes.insert().values(**dict(row, tenant_id=tenant, artifact_id=unknown)))
    advance(pair, turns=3)
    with pair.engine.connect() as connection:
        assert proof.pending(connection, pair.job)
        assert set(connection.scalars(select(proof.dirty.c.error_code))) == {'ValueError'}


def test_missing_archive_trigger_requests_reseed_instead_of_reusing_old_equality(pair):
    finish(pair); row = leaf(pair)
    with pair.engine.begin() as connection:
        if connection.dialect.name == 'postgresql': connection.execute(text('DROP TRIGGER console_batch_validation_archive ON console_archive_nodes'))
        else: connection.execute(text('DROP TRIGGER console_batch_validation_archive_update'))
        connection.execute(update(archive.nodes).where(archive.nodes.c.tenant_id == pair.right,
            archive.nodes.c.artifact_id == row['artifact_id'], archive.nodes.c.node_id == row['node_id']).values(start=row['start']+1))
        assert not proof.triggers_ready(connection)
        proof.install(connection)
        assert proof.get(connection, pair.job)['phase'] == 'RESEED'
    advance(pair, size=128, turns=20)
    with pair.engine.connect() as connection:
        assert proof.pending(connection, pair.job)
        assert connection.scalar(select(proof.dirty.c.error_code)) == 'CONTENT_MISMATCH'


def test_v2_proof_is_not_reused_until_admitted_archive_baseline_finishes(pair):
    finish(pair)
    with pair.engine.begin() as connection:
        connection.execute(update(proof.control).values(policy_version=2, phase='DONE', comparisons=17))
        assert proof.pending(connection, pair.job)
        proof.install(connection)
        assert proof.get(connection, pair.job)['policy_version'] == 2
        assert proof.get(connection, pair.job)['comparisons'] == 17
    finish(pair)
    with pair.engine.connect() as connection:
        assert proof.get(connection, pair.job)['policy_version'] == 3
        assert proof.get(connection, pair.job)['comparisons'] == 17+len(pair.rows)


def test_archive_ack_and_invalidations_survive_transaction_rollback(pair):
    finish(pair)
    row = leaf(pair)
    with pair.engine.begin() as connection:
        connection.execute(update(archive.nodes).where(archive.nodes.c.tenant_id.in_((pair.left, pair.right)),
            archive.nodes.c.artifact_id == row['artifact_id'], archive.nodes.c.node_id == row['node_id'])
            .values(start=row['start']+1))
    with pair.engine.connect() as connection:
        before = dict(proof.get(connection, pair.job))
        work = [dict(item) for item in connection.execute(select(proof.dirty)).mappings()]
        assert len(work) == 1
    with pytest.raises(RuntimeError, match='crash before commit'):
        with pair.engine.begin() as connection:
            assert proof.advance(connection, pair.job, 8) == 1
            assert not proof.pending(connection, pair.job)
            raise RuntimeError('crash before commit')
    with pair.engine.connect() as connection:
        assert dict(proof.get(connection, pair.job)) == before
        assert [dict(item) for item in connection.execute(select(proof.dirty)).mappings()] == work
    finish(pair)


@pytest.mark.parametrize('session', ['postgres'], indirect=True)
def test_natural_archive_frontier_and_exact_key_plans_do_not_scan_other_artifacts(pair):
    row = leaf(pair)
    with pair.engine.begin() as connection:
        connection.execute(text('INSERT INTO console_archive_nodes '
            '(tenant_id,artifact_id,node_id,parent_id,key_json,member_index,kind,start,"end",items,chars) '
            "SELECT 'unrelated-namespace',:artifact,id,CASE WHEN id=1 THEN NULL ELSE 1 END,"
            "NULL,CASE WHEN id=1 THEN NULL ELSE id END,'number',0,1,NULL,NULL "
            'FROM generate_series(1,20000) id'), dict(artifact=row['artifact_id']))
        connection.execute(text('ANALYZE console_archive_nodes'))
        proof.prepare(connection, pair.job)
        connection.execute(update(proof.control).values(phase='archive', cursor_attempt=0, cursor_key=''))
    queries = []
    def record(_c, _cu, sql, parameters, *_a):
        if sql.lower().lstrip().startswith('select ') and 'from console_archive_nodes' in sql.lower():
            queries.append((sql, parameters))
    with pair.engine.connect() as connection:
        connection.begin()
        event.listen(connection, 'before_cursor_execute', record)
        try:
            proof._seed(connection, pair.job, proof.get(connection, pair.job), 3)
            proof._value(connection, pair.left, 'archive', row['node_id'], row['artifact_id'])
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
            scans = [node for node in nodes(plan) if node.get('Relation Name') == 'console_archive_nodes']
            assert scans and all(node['Node Type'] in {'Index Scan', 'Index Only Scan'}
                and node['Actual Rows'] <= 3 and node.get('Rows Removed by Filter', 0) == 0 for node in scans)
            assert plan.get('Shared Hit Blocks', 0)+plan.get('Shared Read Blocks', 0) < 180


def test_schema64_adds_metadata_and_defers_existing_v2_proof_work(pair):
    from app import console_flight_live_inputs

    finish(pair)
    with pair.engine.begin() as connection:
        # A legacy database cannot contain the modern fixture's v148 live evidence.
        console_flight_live_inputs.metadata.drop_all(connection)
        connection.execute(update(proof.control).values(policy_version=2, phase='DONE', comparisons=11))
        for name in ('archive_ceiling_attempt', 'archive_ceiling_key'):
            connection.execute(text('ALTER TABLE console_batch_validation_control DROP COLUMN '+name))
        if connection.dialect.name == 'postgresql': connection.execute(text('DROP TRIGGER console_batch_validation_archive ON console_archive_nodes'))
        else:
            for operation in ('insert', 'update', 'delete'):
                connection.execute(text('DROP TRIGGER console_batch_validation_archive_'+operation))
        connection.execute(text('CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY, '
            'applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,description TEXT NOT NULL,checksum VARCHAR(64))'))
        for version in range(1, 66):
            description = migrations.MIGRATION_DESCRIPTIONS[version]
            connection.execute(text('INSERT INTO raijin_schema_revisions(version,description,checksum) VALUES(:v,:d,:c)'),
                dict(v=version, d=description, c=migrations.migration_checksum(version, description)))
    queries = []
    def record(_c, _cu, sql, *_a): queries.append(' '.join(sql.lower().split()))
    event.listen(pair.engine, 'before_cursor_execute', record)
    try:
        assert migrations.migrate(pair.engine, MetaData()) == migrations.PRODUCTION_SCHEMA_VERSION
        assert migrations.migrate(pair.engine, MetaData()) == migrations.PRODUCTION_SCHEMA_VERSION
    finally: event.remove(pair.engine, 'before_cursor_execute', record)
    assert not any(word in sql for sql in queries for word in (' from console_archive_nodes ',
        ' from wave_recovery_snapshots ', ' from console_recovery_fragments '))
    with pair.engine.connect() as connection:
        row = proof.get(connection, pair.job)
        assert row['policy_version'] == 2 and row['phase'] == 'RESEED' and row['comparisons'] == 11
        assert row['archive_ceiling_attempt'] == 0 and row['archive_ceiling_key'] == ''
        assert proof.pending(connection, pair.job)
    finish(pair)


def test_actual_root_rebuild_proves_entire_saved_index_and_capture_survives_cutover(indexed):
    engine = indexed.engine
    job = rebuild.request(engine)
    for _ in range(400):
        result = rm.consume(engine, batch_size=64, budget_seconds=30)
        assert result['processed']+result['inventory_processed'] <= 64
        with engine.connect() as connection:
            if rebuild.current(connection)['state'] == 'READY': break
    else:
        with engine.connect() as connection: pytest.fail(str(rebuild.diagnostics(connection)))
    with engine.connect() as connection:
        checkpoint = proof.get(connection, job)
        assert checkpoint['archive_ceiling_key'] and checkpoint['comparisons'] > 70
        assert proof.fence(connection, job) is None and not proof.pending(connection, job)
    assert cutover.promote(engine, job['execution_id'], grace_seconds=60)['state'] == 'COLLECTING'
    bodies = dict(indexed.bodies)
    report = json.loads(bodies['report_json']); report['summary']['transferred_files'] = 9
    bodies['report_json'] = json.dumps(report, ensure_ascii=False)
    with engine.begin() as connection:
        connection.execute(update(main.WaveRecoverySnapshot).where(main.WaveRecoverySnapshot.wave_id == 1)
            .values(report_json=bodies['report_json']))
        source.record(connection, 1, bodies, rm.now())
    from test_console_archive_index import finish as finish_index
    finish_index(indexed)
    from app import console_archive_reads as reads
    with engine.connect() as connection:
        current = rm.state(connection)
        assert current['tenant_id'] == job['candidate_tenant']
        with reads.View(connection, current, 1) as view:
            summary = view.field('report_json', 1, 'summary')
            total = view.field('report_json', summary['node_id'], 'transferred_files')
            assert view.scalar('report_json', total['node_id']) == 9
