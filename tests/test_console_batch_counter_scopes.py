"""V1→V2 compensation and private numeric counter seeks, never a public fence."""

import json
import re

import pytest
from sqlalchemy import delete, event, insert, select, text

from app import main, console_read_models as rm, console_batch_results as results
from app import console_batch_recovery as recovery, console_batch_capture as capture
from app import production_migrations as migrations
from test_console_batch_capture import packet
from test_console_batch_driver import prepared, finish, isolated_database_advisory_key
from test_console_batch_results import row
from test_restored_transfer_priority import session


def legacy_history(connection):
    connection.execute(text('CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY, '
        'applied_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP, description TEXT NOT NULL, checksum VARCHAR(64))'))
    connection.execute(text('INSERT INTO raijin_schema_revisions(version,description,checksum) VALUES(:version,:description,:checksum)'),
        [dict(version=i, description=migrations.MIGRATION_DESCRIPTIONS[i],
            checksum=migrations.migration_checksum(i,migrations.MIGRATION_DESCRIPTIONS[i])) for i in range(1,51)])


def legacy(connection, value, monkeypatch, amount=7):
    """Frozen V1 transport fixture; the diagnostic kernel remains V1 in both."""
    with monkeypatch.context() as old:
        old.setattr(results, 'VERSION', results.LEGACY_VERSION)
        for i in range(100,100+amount):
            connection.execute(insert(main.RestoreObjectResult), dict(packet(i), task_status='FAILED', error_code='AccessDenied'))
            payload = results.payloads(connection, value.current, [i])[i]
            assert payload['batch_v'] == 1
            rm._apply(connection, value.current, capture.RESULTS, i, payload)
    connection.execute(delete(rm.changes))
    connection.execute(recovery.bootstrap.update().values(enumerated=True,
        references_cursor_id=123, references_ceiling_id=200, references_done=True))
    legacy_history(connection)


def old_counts(connection, tenant, attempt=1):
    raw = connection.scalar(select(rm.cells.c.metrics_json).where(rm.cells.c.tenant_id == tenant,
        rm.cells.c.scope_type == 'global', rm.cells.c.scope_id == 0,
        rm.cells.c.dimension == 'batch-attempt:'+str(attempt)))
    return json.loads(raw)['objects'] if raw else 0


def test_v1_only_compensates_predecessors_and_does_not_change_classification():
    current = results.encode(row(task_status='FAILED', error_code='AccessDenied'))
    previous = current | dict(batch_v=results.LEGACY_VERSION)
    with pytest.raises(results.BatchInputPending):
        results.validate(previous)
    assert results.contributions(previous) == {('global',0,'batch-attempt:1'):
        dict(objects=1,unexpected_failed=1)}
    assert results.contributions(current) == {(results.SCOPE,1,results.DIMENSION):
        dict(objects=1,unexpected_failed=1)}
    assert results.kernel.VERSION == 1 and current['batch_v'] == 2


def test_upgrade_requests_only_bounded_replay_then_moves_counts_without_duplication(session, monkeypatch):
    value = prepared(session)
    with value.engine.begin() as connection:
        legacy(connection, value, monkeypatch)
        before = dict(rm.state(connection))
        previous = dict(connection.execute(select(recovery.bootstrap)).mappings().one())
        assert old_counts(connection, value.tenant) == 7
        assert results.counts(connection, value.tenant, 1) is None
    statements = []
    def record(_c,_cu,sql,*_):
        statements.append(' '.join(sql.lower().split()))
    event.listen(value.engine, 'before_cursor_execute', record)
    try:
        assert migrations.migrate(value.engine, main.Base.metadata) == migrations.PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(value.engine, 'before_cursor_execute', record)
    assert not any(re.search(r'\b(?:from|join)\s+(?:objects|restore_object_results|restore_attempts|waves|console_read_contributions|console_read_cells)\b',sql)
        or sql.startswith(('update console_read_control ', 'insert into console_read_changes ',
            'update console_read_cells ', 'delete from console_read_cells ')) for sql in statements)
    with value.engine.connect() as connection:
        assert dict(rm.state(connection)) == before
        boot = dict(connection.execute(select(recovery.bootstrap)).mappings().one())
        assert all(boot[k] == previous[k] for k in ('tenant_id','source_cursor','cursor_id','ceiling_id','enumerated'))
        assert boot['references_cursor_id'] == 0 and boot['references_ceiling_id'] is None and not boot['references_done']
        assert old_counts(connection, value.tenant) == 7
    # A normal current resolver replacement compensates V1 and inserts V2 in
    # the same transaction. Reimport/retry must not count the same result twice.
    with value.engine.begin() as connection:
        current = rm.state(connection)
        payload = results.payloads(connection, current, [100])[100]
        for _ in range(2):
            rm._apply(connection, current, capture.RESULTS, 100, payload)
        assert old_counts(connection, value.tenant) == 6
        assert results.counts(connection, value.tenant, 1)['objects'] == 1
        assert old_counts(connection, value.tenant)+results.counts(connection, value.tenant, 1)['objects'] == 7
        checkpoint = dict(connection.execute(select(recovery.bootstrap)).mappings().one())
    assert migrations.migrate(value.engine, main.Base.metadata) == migrations.PRODUCTION_SCHEMA_VERSION
    with value.engine.connect() as connection:
        assert dict(connection.execute(select(recovery.bootstrap)).mappings().one()) == checkpoint
    finish(value, size=2)
    with value.engine.connect() as connection:
        assert old_counts(connection, value.tenant) == 0
        assert results.counts(connection, value.tenant, 1)['unexpected_failed'] == 7
        payloads = list(connection.scalars(select(rm.ledger.c.payload_json).where(rm.ledger.c.entity_type == capture.RESULTS)))
        assert len(payloads) == 7 and all(json.loads(p)['batch_v'] == 2 for p in payloads)
        assert not connection.execute(select(rm.snapshots).where(rm.snapshots.c.scope_type == results.SCOPE)).first()


def test_upgrade_compensates_deleted_v1_parents_from_applied_references(session, monkeypatch):
    value = prepared(session)
    with value.engine.begin() as connection:
        legacy(connection, value, monkeypatch)
        connection.execute(delete(main.RestoreObjectResult).where(main.RestoreObjectResult.attempt_id == 1))
        connection.execute(delete(main.ObjectRecord).where(main.ObjectRecord.id == 1))
        connection.execute(delete(main.RestoreAttempt).where(main.RestoreAttempt.id == 1))
        connection.execute(delete(main.Wave).where(main.Wave.id == 1))
        connection.execute(delete(rm.changes))
    migrations.migrate(value.engine, main.Base.metadata)
    finish(value, size=2)
    with value.engine.connect() as connection:
        assert old_counts(connection, value.tenant) == 0
        assert results.counts(connection, value.tenant, 1) is None
        assert connection.execute(select(recovery.references)).first() is None


def test_failed_upgrade_rolls_back_checkpoint_and_revision_preserving_v1_cells(session, monkeypatch):
    value = prepared(session)
    with value.engine.begin() as connection:
        legacy(connection, value, monkeypatch)
        connection.execute(text("UPDATE raijin_schema_revisions SET checksum='tampered' WHERE version=1"))
        previous = dict(connection.execute(select(recovery.bootstrap)).mappings().one())
    with pytest.raises(migrations.ProductionMigrationError, match='checksum mismatch'):
        migrations.migrate(value.engine, main.Base.metadata)
    with value.engine.connect() as connection:
        assert dict(connection.execute(select(recovery.bootstrap)).mappings().one()) == previous
        assert connection.scalar(text('SELECT max(version) FROM raijin_schema_revisions')) == 50
        assert old_counts(connection, value.tenant) == 7
        assert results.counts(connection, value.tenant, 1) is None


def test_replacement_rollback_preserves_old_and_new_scopes_with_ledger_and_references(session, monkeypatch):
    value = prepared(session)
    with value.engine.begin() as connection:
        legacy(connection, value, monkeypatch)
    with pytest.raises(RuntimeError, match='scope replacement rollback'):
        with value.engine.begin() as connection:
            payload = results.payloads(connection, value.current, [100])[100]
            rm._apply(connection, value.current, capture.RESULTS, 100, payload)
            assert old_counts(connection, value.tenant) == 6
            assert results.counts(connection, value.tenant, 1)['objects'] == 1
            raise RuntimeError('scope replacement rollback')
    with value.engine.connect() as connection:
        assert old_counts(connection, value.tenant) == 7
        assert results.counts(connection, value.tenant, 1) is None
        saved = connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.entity_type == capture.RESULTS,
            rm.ledger.c.entity_id == 100))
        assert json.loads(saved)['batch_v'] == 1


def cell(tenant, identity, raw=None, dimension=results.DIMENSION):
    return dict(tenant_id=tenant, scope_type=results.SCOPE, scope_id=identity,
        dimension=dimension, metrics_json=raw or '{"objects":1,"raw_succeeded":1}')


def test_private_counter_read_is_exact_numeric_and_missing_is_not_zero(session):
    value = prepared(session)
    with value.engine.begin() as connection:
        connection.execute(insert(rm.cells), [cell(value.tenant,i) for i in (2,10,100)]+[cell('other',2,'{"objects":2,"pending_evidence":2}')])
    with value.engine.begin() as connection:
        if connection.dialect.name == 'postgresql':
            connection.execute(text('SET TRANSACTION READ ONLY'))
        assert results.counts(connection, value.tenant, 1) is None
        assert results.counts(connection, value.tenant, 2)['raw_succeeded'] == 1
        assert results.counts(connection, 'other', 2)['pending_evidence'] == 2
        page = results.counts_page(connection, value.tenant, limit=1)
        assert [i['attempt_id'] for i in page['items']] == [2] and page['next'] == 2
        page = results.counts_page(connection, value.tenant, after=page['next'], limit=1)
        assert [i['attempt_id'] for i in page['items']] == [10] and page['next'] == 10
        page = results.counts_page(connection, value.tenant, after=page['next'], limit=1)
        assert [i['attempt_id'] for i in page['items']] == [100] and page['next'] is None


@pytest.mark.parametrize('raw', ['null','[]','{}','{"objects":0}', '{"objects":true,"raw_succeeded":1}',
    '{"objects":1.0,"raw_succeeded":1}', '{"objects":2,"raw_succeeded":1}',
    '{"objects":1,"pending_evidence":-1,"raw_succeeded":2}',
    '{"objects":1,"raw_succeeded":1,"unknown":1}', '{"objects":1,"raw_succeeded":NaN}',
    '{"objects":9223372036854775808,"raw_succeeded":9223372036854775808}', ' '*10000])
def test_invalid_counters_never_turn_into_zero_or_partial_data(session, raw):
    value = prepared(session)
    with value.engine.begin() as connection:
        connection.execute(insert(rm.cells), cell(value.tenant,1,raw))
    with value.engine.connect() as connection:
        with pytest.raises(ValueError):
            results.counts(connection, value.tenant, 1)
        with pytest.raises(ValueError):
            results.counts_page(connection, value.tenant)


def test_same_owner_unknown_dimension_in_lookahead_is_not_skipped(session):
    value = prepared(session)
    with value.engine.begin() as connection:
        connection.execute(insert(rm.cells), [cell(value.tenant,1),cell(value.tenant,1,dimension='z-unknown'),cell(value.tenant,2)])
    with value.engine.connect() as connection, pytest.raises(ValueError,match='Unexpected persisted Batch counter dimension'):
        results.counts_page(connection, value.tenant, limit=1)


def test_invalid_reader_args_and_private_publication_do_no_io():
    for identity in (0,-1,True,2**63):
        with pytest.raises(ValueError):
            results.counts(None, 'namespace', identity)
        with pytest.raises(ValueError):
            results.counts_page(None, 'namespace', after=identity)
    for limit in (0,True,513):
        with pytest.raises(ValueError):
            results.counts_page(None, 'namespace', limit=limit)
    assert rm.scope_payload(None, {}, results.SCOPE, 1) is None
    assert rm._publish_projects(None, {}, {(results.SCOPE,1)}, 1) is None


def test_numeric_counter_reads_use_only_bounded_primary_key_seeks_in_postgres(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Natural PostgreSQL query plan')
    value = prepared(session)
    with value.engine.begin() as connection:
        connection.execute(insert(rm.cells), [dict(tenant_id=value.tenant,scope_type='global',scope_id=0,
            dimension='unrelated-'+str(i),metrics_json='{"objects":1}') for i in range(20000)]+
            [cell(value.tenant,i) for i in range(1,5001)])
        connection.execute(text('ANALYZE console_read_cells'))
    queries = []
    def record(_c,_cu,sql,params,*_):
        queries.append((sql,params))
    with value.engine.begin() as connection:
        connection.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(connection,'before_cursor_execute',record)
        assert results.counts(connection, value.tenant, 5000)['objects'] == 1
        assert len(results.counts_page(connection,value.tenant,after=4997,limit=2)['items']) == 2
        event.remove(connection,'before_cursor_execute',record)
        assert len(queries) == 2
        for sql,params in queries:
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql,params).scalar()[0]['Plan']
            def nodes(node):
                yield node
                for child in node.get('Plans',[]):
                    yield from nodes(child)
            scans = [n for n in nodes(plan) if n.get('Relation Name') == rm.cells.name]
            assert len(scans) == 1 and scans[0]['Node Type'] in {'Index Scan','Index Only Scan'}
            assert scans[0]['Actual Rows'] <= 3 and scans[0].get('Rows Removed by Filter',0) == 0
            assert plan.get('Shared Hit Blocks',0)+plan.get('Shared Read Blocks',0) < 30
            assert not any(n['Node Type'] in {'Seq Scan','Sort','Aggregate'} for n in nodes(plan))
