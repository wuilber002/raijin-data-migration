"""Exact report keys invalidated transactionally, no Root/HTTP rollout yet."""

from types import SimpleNamespace
import json
from uuid import uuid4

import pytest
from sqlalchemy import delete, event, select, text, update

from app import main, console_read_models as rm, console_report_validation_tracking as tracking
from app import console_generation_validation as validation, console_generation_rebuild as rebuild
from app import console_wave_report_frames as frames, console_failure_groups as groups
from app import console_archive_index as archive, console_recovery_fragments as documents
from app import console_report_records as records, console_batch_reasons as reasons
from app import console_report_page_tokens as tokens
from test_restored_transfer_priority import session


def reset(connection, value):
    connection.execute(update(validation.checks).where(validation.checks.c.execution_id == value.execution)
        .values(status='MATCH', attempts=7, error_code=None))
    connection.execute(update(validation.control).where(validation.control.c.execution_id == value.execution)
        .values(state='READY', seed_phase='DONE', ready_at=rm.now()))
    connection.execute(update(rebuild.jobs).where(rebuild.jobs.c.id == 1).values(state='READY'))


@pytest.fixture
def model(session):
    engine, stamp = session.bind, rm.now()
    session.add(main.Source(id=1, name='tracking', s3_bucket='bucket', aws_region='us-east-1', destination_bucket='dest'))
    session.flush()
    session.add_all([main.Wave(id=identity, source_id=1, name='tracking-'+str(identity),
        max_bytes=1, restore_days=4, restore_tier='BULK') for identity in (1, 2)])
    session.flush()
    session.add(main.RestoreAttempt(id=1, wave_id=1, aws_region='us-east-1'))
    session.commit()
    with engine.begin() as connection:
        rm.install(connection)
        assert tracking.install(connection)
        active = dict(rm.state(connection))
        left, right, generation, artifact = active['tenant_id'], 'tracking-candidate', 'c'*32, 'd'*32
        # Deliberately metadata-only fixtures. Semantic contents belong to
        # the independent observer/reference tests, not to capture triggers.
        rows = {
            'frames': dict(tenant_id=left, generation=generation, root_generation=active['generation'],
                wave_id=1, source_id=1, source_version=1, sampled_at=stamp, protocol=1, phase='PUBLISHED',
                checksum='a'*64, body_json='{}'),
            'frame_heads': dict(tenant_id=left, wave_id=1, generation=generation),
            'failure_groups': dict(tenant_id=left, generation=generation, signature='a'*64,
                first_id=1, artifact_id=artifact, objects=1, sample_json='[1]'),
            'failure_heads': dict(tenant_id=left, wave_id=1, generation=generation, root_generation=active['generation'],
                protocol=1, source_id=1, source_version=1, request_version=1, sample_size=1, group_count=1,
                sampled_at=stamp, published_at=stamp),
            'archive_heads': dict(tenant_id=left, wave_id=1, generation=active['generation'], source_version=1,
                protocol=1, bundle_json='{}', computed_at=stamp),
            'archive_nodes': dict(tenant_id=left, artifact_id=artifact, node_id=1, parent_id=None,
                key_json=None, member_index=None, kind='object', start=0, end=2, items=0, chars=None),
            'records': dict(tenant_id=left, entity_type='tasks', entity_id=1, wave_id=1, record_kind='POLL_RESTORE',
                order_at=stamp, payload_json='{}'),
            'counts': dict(tenant_id=left, scope_type='batch-attempt', scope_id=1, dimension='totals', metrics_json='{}'),
            'reasons': dict(tenant_id=left, attempt_id=1, reason_id='a'*64, policy_version=1,
                code='Denied', http_status=403, message='denied', count=1, sort_count=-1, first_result_id=1, samples_json='[]'),
        }
        connection.execute(documents.documents.insert().values(artifact_id=artifact, wave_id=1, kind='report_json',
            protocol=1, stamp_json='{}', chars=2, bytes=2, parts=1, checksum='a'*64, created_at=stamp))
        for family, table in tracking.sources():
            connection.execute(table.insert().values(**rows[family]))
        connection.execute(records.records.insert().values(tenant_id=left, entity_type='restore_attempts',
            entity_id=1, wave_id=1, record_kind=None, order_at=stamp, payload_json='{}'))
        connection.execute(rm.control.insert().values(**dict(active, id=2, tenant_id=right, generation='b'*32)))
        execution = uuid4().hex
        from app.production_migrations import PRODUCTION_SCHEMA_VERSION
        connection.execute(rebuild.jobs.insert().values(id=1, execution_id=execution, active_tenant=left,
            candidate_tenant=right, active_generation=active['generation'], schema_revision=PRODUCTION_SCHEMA_VERSION,
            state='BUILDING', cohort_cursor=0, source_cursor=0, copied_members=0, scheduling_turn=0,
            candidate_failures=0, created_at=stamp, updated_at=stamp))
        validation.prepare(connection, execution)
        validation._enroll(connection, execution, [('ui/wave-report', 1), ('ui/wave-report', 2), ('source', 1)])
        result = SimpleNamespace(engine=engine, left=left, right=right, execution=execution, rows=rows,
            generation=generation, artifact=artifact)
        reset(connection, result)
    return result


def statuses(connection, value):
    return {(row['scope_type'], row['scope_id']): row['status'] for row in connection.execute(
        select(validation.checks).where(validation.checks.c.execution_id == value.execution)).mappings()}


def selector(table, row):
    from sqlalchemy import and_
    return and_(*(column == row[column.name] for column in table.primary_key.columns))


CHANGES = dict(frames=dict(checksum='b'*64), frame_heads=dict(generation='e'*32),
    failure_groups=dict(objects=2), failure_heads=dict(group_count=2), archive_heads=dict(source_version=2),
    archive_nodes=dict(items=1), records=dict(record_kind='OTHER'), counts=dict(metrics_json='{"n":1}'),
    reasons=dict(count=2))


@pytest.mark.parametrize('family', tuple(CHANGES))
@pytest.mark.parametrize('operation', ('insert', 'update', 'delete'))
def test_every_parent_dependency_requeues_only_its_report_and_clears_ready(model, family, operation):
    table = dict(tracking.sources())[family]
    with model.engine.begin() as connection:
        row = model.rows[family]
        if operation == 'insert':
            connection.execute(delete(table).where(selector(table, row)))
            reset(connection, model)
            connection.execute(table.insert().values(**row))
        elif operation == 'update':
            connection.execute(update(table).where(selector(table, row)).values(**CHANGES[family]))
        else:
            connection.execute(delete(table).where(selector(table, row)))
        assert statuses(connection, model) == {('ui/wave-report', 1): 'PENDING',
            ('ui/wave-report', 2): 'MATCH', ('source', 1): 'MATCH'}
        assert rebuild.current(connection)['state'] == 'VALIDATING'
        proof = connection.execute(select(validation.control)).mappings().one()
        assert proof['state'] == 'VALIDATING' and proof['ready_at'] is None
        item = connection.execute(select(validation.checks).where(validation.checks.c.scope_type == 'ui/wave-report',
            validation.checks.c.scope_id == 1)).mappings().one()
        assert item['attempts'] == 0 and item['error_code'] is None


def test_reparent_captures_old_and_new_report_keys_and_rollback_is_atomic(model):
    with pytest.raises(RuntimeError, match='rollback'):
        with model.engine.begin() as connection:
            connection.execute(update(records.records).values(wave_id=2))
            assert statuses(connection, model)[('ui/wave-report', 1)] == 'PENDING'
            assert statuses(connection, model)[('ui/wave-report', 2)] == 'PENDING'
            raise RuntimeError('rollback')
    with model.engine.connect() as connection:
        assert set(statuses(connection, model).values()) == {'MATCH'}
        assert rebuild.current(connection)['state'] == 'READY'
        assert connection.scalar(select(records.records.c.wave_id).where(records.records.c.entity_type == 'tasks')) == 1


def test_noop_unrelated_namespace_and_unpinned_frame_do_not_requeue_reports(model):
    with model.engine.begin() as connection:
        before = connection.scalar(select(validation.control.c.mutation_version))
        connection.execute(update(frames.entries).values(checksum='a'*64))
        connection.execute(frames.entries.insert().values(**dict(model.rows['frames'], generation='f'*32)))
        connection.execute(groups.groups.insert().values(**dict(model.rows['failure_groups'], generation='f'*32)))
        connection.execute(records.records.insert().values(**dict(model.rows['records'], tenant_id='other')))
        assert set(statuses(connection, model).values()) == {'MATCH'}
        assert connection.scalar(select(validation.control.c.mutation_version)) == before
        assert rebuild.current(connection)['state'] == 'READY'


def test_closed_job_and_future_proof_protocol_are_not_rewritten(model):
    with model.engine.begin() as connection:
        connection.execute(update(rebuild.jobs).values(state='SUCCEEDED'))
        connection.execute(update(frames.entries).values(checksum='b'*64))
        assert set(statuses(connection, model).values()) == {'MATCH'}
        connection.execute(update(rebuild.jobs).values(state='READY'))
        connection.execute(update(validation.control).values(policy_version=999))
        connection.execute(update(frames.entries).values(checksum='c'*64))
        assert set(statuses(connection, model).values()) == {'MATCH'}
        assert rebuild.current(connection)['state'] == 'READY'


def test_owner_change_outside_pair_still_invalidates_the_old_report(model):
    with model.engine.begin() as connection:
        connection.execute(update(records.records).values(tenant_id='outside-pair'))
        assert statuses(connection, model) == {('ui/wave-report', 1): 'PENDING',
            ('ui/wave-report', 2): 'MATCH', ('source', 1): 'MATCH'}
        assert rebuild.current(connection)['state'] == 'VALIDATING'


def test_shared_indexes_alone_do_not_create_an_unserviced_parent_check(model):
    with model.engine.begin() as connection:
        connection.execute(delete(validation.checks).where(validation.checks.c.scope_type == 'ui/wave-report'))
        connection.execute(update(frames.entries).values(checksum='b'*64))
        connection.execute(update(archive.nodes).values(items=1))
        connection.execute(update(reasons.groups).values(count=2))
        assert statuses(connection, model) == {('source', 1): 'MATCH'}
        connection.execute(frames.control.insert().values(tenant_id=model.left, protocol=1, enabled=True))
        connection.execute(update(frames.entries).values(checksum='c'*64))
        assert statuses(connection, model) == {('source', 1): 'MATCH', ('ui/wave-report', 1): 'PENDING'}


def test_batch_uses_applied_owner_not_newer_operational_attempt_metadata(model):
    with model.engine.begin() as connection:
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id == 1).values(wave_id=2))
        connection.execute(update(reasons.groups).values(count=2))
        assert statuses(connection, model) == {('ui/wave-report', 1): 'PENDING',
            ('ui/wave-report', 2): 'MATCH', ('source', 1): 'MATCH'}


def test_missing_trigger_refuses_fingerprint_and_repair_changes_witness_without_scanning_proofs(model):
    with model.engine.begin() as connection:
        before = tracking.fingerprint(connection)
        assert tracking.install(connection)
        assert tracking.fingerprint(connection) == before
        name = tracking._name('frames')
        connection.execute(text('DROP TRIGGER '+name+' ON console_wave_report_frames' if connection.dialect.name == 'postgresql'
            else 'DROP TRIGGER '+name+'_update'))
        assert not tracking.ready(connection)
        with pytest.raises(rm.ProjectionUnavailable): tracking.fingerprint(connection)
        sql = []
        def record(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
        event.listen(connection, 'before_cursor_execute', record)
        try: assert tracking.install(connection)
        finally: event.remove(connection, 'before_cursor_execute', record)
        assert tracking.fingerprint(connection) != before
        assert set(statuses(connection, model).values()) == {'MATCH'}  # Reset is the coordinator's bounded duty.
        # Trigger definitions contain future point lookups; creating their
        # DDL is not executing those queries or scanning the proof at startup.
        executed = [statement for statement in sql if not statement.startswith('create ')]
        assert not any(word in statement for statement in executed for word in
            (' from objects ', ' from transfer_queue_items ', ' from console_generation_validation_checks ',
             'update console_generation_validation_checks', 'count(', 'sum('))


def test_unknown_tracking_protocol_survives_install_and_blocks_reads(model):
    with model.engine.begin() as connection:
        connection.execute(update(tracking.control).values(protocol=999))
        before = dict(connection.execute(select(tracking.control)).mappings().one())
        assert not tracking.install(connection)
        assert dict(connection.execute(select(tracking.control)).mappings().one()) == before
        with pytest.raises(rm.ProjectionUnavailable): tracking.fingerprint(connection)
        connection.execute(update(frames.entries).values(checksum='b'*64))
        assert set(statuses(connection, model).values()) == {'MATCH'}


def test_signing_rotation_changes_private_witness_without_exposing_key_or_writing(model):
    with model.engine.begin() as connection:
        before = tracking.fingerprint(connection)
        connection.execute(update(tokens.control).values(signing_key='f'*64))
        sql = []
        def record(_c, _cu, statement, *_a): sql.append(statement.lower().lstrip())
        event.listen(connection, 'before_cursor_execute', record)
        try: after = tracking.fingerprint(connection)
        finally: event.remove(connection, 'before_cursor_execute', record)
        assert len(after) == 64 and after != before and after != 'f'*64
        assert all(statement.startswith(('select ', 'pragma main.table_info(', 'pragma temp.table_info('))
            for statement in sql)


def test_off_or_uninstalled_tracking_fails_closed_without_creating_metadata(session):
    with session.bind.begin() as connection:
        assert not tracking.ready(connection)
        with pytest.raises(rm.ProjectionUnavailable): tracking.fingerprint(connection)


def test_pg_disabled_trigger_is_not_silently_reenabled(model):
    if model.engine.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL trigger enablement')
    with model.engine.begin() as connection:
        before = tracking.fingerprint(connection)
        name = tracking._name('frames')
        connection.execute(text('ALTER TABLE console_wave_report_frames DISABLE TRIGGER '+name))
        assert not tracking.install(connection)
        assert not tracking.ready(connection)
        assert set(statuses(connection, model).values()) == {'MATCH'}
        connection.execute(text('ALTER TABLE console_wave_report_frames ENABLE TRIGGER '+name))
        assert tracking.fingerprint(connection) != before


def test_pg_reverse_parent_lookups_use_metadata_indexes_not_catalog_scans(model):
    if model.engine.dialect.name != 'postgresql':
        pytest.skip('Natural PostgreSQL plans')
    with model.engine.begin() as connection:
        connection.execute(text("""INSERT INTO console_wave_report_frame_heads(tenant_id,wave_id,generation)
            SELECT 'unrelated',100000+i,md5('tracking-gen-'||i::text) FROM generate_series(1,20000) i"""))
        connection.execute(text("""INSERT INTO console_recovery_documents
            (artifact_id,wave_id,kind,protocol,stamp_json,chars,bytes,parts,checksum,created_at)
            SELECT md5('tracking-doc-'||i::text),100000+i,'report_json',1,'{}',2,2,1,repeat('a',64),CURRENT_TIMESTAMP
            FROM generate_series(1,20000) i"""))
        connection.execute(text("""INSERT INTO console_report_records
            (tenant_id,entity_type,entity_id,wave_id,record_kind,order_at,payload_json)
            SELECT 'unrelated','restore_attempts',100000+i,2,NULL,CURRENT_TIMESTAMP,'{}'
            FROM generate_series(1,20000) i"""))
        for name in ('console_wave_report_frame_heads', 'console_recovery_documents', 'console_report_records'):
            connection.execute(text('ANALYZE '+name))
        for family, relation in (('failure_groups', 'console_wave_report_frame_heads'),
                                 ('archive_nodes', 'console_recovery_documents'), ('reasons', 'console_report_records')):
            query = 'SELECT '+tracking._wave('entry', family)+''' FROM
                (VALUES (:tenant,:generation,:artifact,1)) AS entry(tenant_id,generation,artifact_id,attempt_id)'''
            value = connection.execute(text('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+query),
                dict(tenant=model.left, generation=model.generation, artifact=model.artifact)).scalar_one()
            root = (json.loads(value) if isinstance(value, str) else value)[0]['Plan']
            def walk(node):
                yield node
                for child in node.get('Plans', []): yield from walk(child)
            scans = [node for node in walk(root) if node.get('Relation Name') == relation]
            assert scans and all('Index' in node['Node Type'] for node in scans), root
            assert all(node['Actual Rows']*node['Actual Loops'] <= 1 and not node.get('Rows Removed by Filter', 0)
                for node in scans), root
            assert root.get('Shared Hit Blocks', 0)+root.get('Shared Read Blocks', 0) < 40, root
