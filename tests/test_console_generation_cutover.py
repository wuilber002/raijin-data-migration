"""Atomic switch, durable capture, rollback and retired-reader guarantees."""

from datetime import timedelta
import json
import os
import runpy
import uuid

import pytest
from sqlalchemy import delete, event, select, text, update
from sqlalchemy.engine import make_url

from app import console_generation_cutover as cutover, console_generation_rebuild as rebuild
from app import console_generation_cleanup as cleanup, console_generation_validation as validation
from app import console_generation_context as context, console_read_models as rm, maintenance
from test_console_generation_rebuild import db, retained
from test_console_read_models import engine, obj, settle
from test_console_read_models_postgres import postgres
from test_console_read_models_integration import fixture
from test_console_inventory_generations_postgres import inventory_postgres


def validated(db):
    job = rebuild.request(db)
    for _ in range(250):
        rm.consume(db, batch_size=100)
        with db.connect() as connection:
            if rebuild.current(connection)['state'] == 'READY':
                return job
    with db.connect() as connection:
        diagnostics = list(connection.execute(select(validation.checks.c.scope_type,
            validation.checks.c.scope_id, validation.checks.c.status, validation.checks.c.error_code)))
    pytest.fail(f'Cutover fixture did not validate: {diagnostics}')


def expire_grace(db):
    with db.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(not_before=rm.now()))


def collect(db):
    for _ in range(200):
        result = rm.consume(db, batch_size=50)
        assert result['processed']+result.get('inventory_processed', 0)+result.get('rebuild_failed_attempt_budget', 0) <= 50
        with db.connect() as connection:
            if rebuild.current(connection)['state'] == 'SUCCEEDED':
                return
    pytest.fail('Retired generation was not collected')


def test_switch_is_atomic_monotonic_and_preserves_original_domain_and_flags(db):
    with db.begin() as connection:
        # The retired generation can outlive the idle repair interval.
        # Include the project catalog even when no project route is enabled.
        connection.execute(text('CREATE TABLE migration_projects (id BIGINT PRIMARY KEY, name TEXT)'))
        connection.execute(text('ALTER TABLE sources ADD COLUMN migration_project_id BIGINT'))
        obj(connection)
        active = rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(active), route='waves', scope_id=1,
            enabled=False, verified_at=rm.now(), verified_version=0))
    settle(db)
    job = validated(db)
    with db.begin() as connection:
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(version=10000))
        original = {table: list(connection.execute(text(f'SELECT * FROM {table} ORDER BY id')))
            for table in ('objects', 'sources', 'waves', 'transfer_queue_items', 'migration_projects')}
        flags = list(connection.execute(select(rm.routes)))
    stamp = rm.now()
    result = cutover.promote(db, job['execution_id'], grace_seconds=60)
    assert result == dict(execution_id=job['execution_id'], state='COLLECTING', version=10001, already_applied=False)
    with db.connect() as connection:
        active = rm.state(connection)
        assert active['tenant_id'] == job['candidate_tenant']
        assert active['capture_tenant_id'] == job['active_tenant']
        assert active['version'] == 10001
        assert connection.execute(select(rm.control).where(rm.control.c.id == 2)).first() is None
        assert rm.read_snapshot(connection, 'source', 1)['payload']['totals']['objects'] == 1
        assert 'TRANSFER_HISTORY_UPGRADE_PENDING' in rm.read_snapshot(connection, 'source', 1)['reason_codes']
        assert list(connection.execute(select(rm.routes))) == flags
        assert connection.execute(select(rm.snapshots).where(rm.snapshots.c.tenant_id == job['active_tenant'])).first()
        gc = connection.execute(select(cleanup.checkpoints)).mappings().one()
        assert gc['namespace'] == job['active_tenant'] and gc['purpose'] == 'RETIRED'
        assert rm.facts.timestamp(gc['not_before']) >= stamp+timedelta(seconds=60)
        for table, rows in original.items():
            assert list(connection.execute(text(f'SELECT * FROM {table} ORDER BY id'))) == rows
        assert connection.execute(select(maintenance.operations)).first() is None
    again = cutover.promote(db, job['execution_id'], grace_seconds=60)
    assert again == {**result, 'already_applied': True}
    with pytest.raises(rm.ProjectionUnavailable, match='cancelada'):
        cleanup.cancel(db, job['execution_id'])
    expire_grace(db)
    collect(db)
    with db.connect() as connection:
        assert rm.state(connection)['tenant_id'] == job['candidate_tenant']
        assert rm.read_snapshot(connection, 'source', 1)['payload']['totals']['objects'] == 1
        assert rm.transfer_evidence.ready(connection, rm.state(connection))
        assert connection.execute(select(rm.snapshots).where(rm.snapshots.c.tenant_id == job['active_tenant'])).first() is None
        assert list(connection.execute(select(rm.routes))) == flags
    assert rebuild.request(db)['active_tenant'] == job['candidate_tenant']


def test_fault_after_pointer_switch_rolls_back_pointer_proof_gc_and_token(db, monkeypatch):
    with db.begin() as connection:
        obj(connection)
    settle(db)
    job = validated(db)
    with db.connect() as connection:
        before = rm.state(connection)
        private = dict(connection.execute(select(rm.control).where(rm.control.c.id == 2)).mappings().one())
    def fail(*_args):
        raise RuntimeError('fault after pointer change')
    with monkeypatch.context() as patch:
        patch.setattr(cutover, '_notify_resync', fail)
        with pytest.raises(RuntimeError, match='pointer change'):
            cutover.promote(db, job['execution_id'])
    with db.connect() as connection:
        assert rm.state(connection) == before
        assert dict(connection.execute(select(rm.control).where(rm.control.c.id == 2)).mappings().one()) == private
        assert rebuild.current(connection)['state'] == 'READY'
        assert connection.scalar(select(validation.control.c.state)) == 'READY'
        assert connection.execute(select(cleanup.checkpoints)).first() is None
        assert connection.execute(select(maintenance.operations)).first() is None
    assert cutover.promote(db, job['execution_id'])['state'] == 'COLLECTING'


@pytest.mark.parametrize('damage', [{'version': -1}, {'version': 2**50},
    {'generation': 'wrong-generation'}, {'contract_version': rm.CONTRACT_VERSION+1}])
def test_validation_repairs_invalid_cached_snapshot_metadata_before_switch(db, damage):
    with db.begin() as connection:
        obj(connection)
    settle(db)
    job = validated(db)
    with db.begin() as connection:
        connection.execute(update(rm.snapshots).where(rm.snapshots.c.tenant_id == job['candidate_tenant'],
            rm.snapshots.c.scope_type == 'source', rm.snapshots.c.scope_id == 1).values(**damage))
    with pytest.raises(rm.ProjectionUnavailable):
        cutover.promote(db, job['execution_id'])
    for _ in range(100):
        rm.consume(db, batch_size=100)
        with db.connect() as connection:
            if rebuild.current(connection)['state'] == 'READY':
                break
    else:
        pytest.fail('Damaged snapshot metadata was not repaired')
    cutover.promote(db, job['execution_id'])
    with db.connect() as connection:
        result = rm.read_snapshot(connection, 'source', 1)
        assert result['availability'] != 'ERROR'
        assert result['payload']['totals']['objects'] == 1


@pytest.mark.parametrize('payload', ['broken JSON', '[]', 'null'])
def test_publication_repairs_invalid_old_clock_panel_json(db, payload):
    with db.begin() as connection:
        active = rm.state(connection)
        connection.execute(rm.snapshots.insert().values(tenant_id=active['tenant_id'], scope_type='ui/operations',
            scope_id=0, contract_version=rm.CONTRACT_VERSION, generation=active['generation'],
            version=active['version'], payload_json=payload, computed_at=rm.now()))
        expected = {'time': '2026-12-03T00:00:00+00:00', 'value': 12}
        rm._store(connection, active, 'ui/operations', 0, active['version']+1, expected)
        assert json.loads(connection.scalar(select(rm.snapshots.c.payload_json).where(
            rm.snapshots.c.tenant_id == active['tenant_id'], rm.snapshots.c.scope_type == 'ui/operations'))) == expected


@pytest.mark.parametrize('invalidation', ['input', 'snapshot', 'proof', 'policy', 'suspension', 'identity', 'schema', 'error', 'heartbeat'])
def test_switch_rechecks_readiness_instead_of_trusting_old_ready_state(db, invalidation):
    job = validated(db)
    with db.begin() as connection:
        if invalidation == 'input':
            obj(connection)
        elif invalidation == 'snapshot':
            connection.execute(rm.snapshots.insert().values(tenant_id=job['candidate_tenant'], scope_type='wave',
                scope_id=1, contract_version=rm.CONTRACT_VERSION, generation='fixture', version=0,
                payload_json='{}', computed_at=rm.now()))
        elif invalidation == 'proof':
            validation._enroll(connection, job['execution_id'], [('source', 1)])
        elif invalidation == 'policy':
            connection.execute(update(validation.control).values(policy_version=validation.POLICY_VERSION+1))
        elif invalidation == 'suspension':
            connection.execute(update(rm.control).where(rm.control.c.id == 1).values(state='SUSPENDED'))
        elif invalidation == 'identity':
            connection.execute(update(rm.control).where(rm.control.c.id == 2).values(tenant_id='wrong-namespace'))
        elif invalidation == 'error':
            connection.execute(update(rm.control).where(rm.control.c.id == 2).values(consecutive_failures=1,
                last_error_code='RuntimeError', last_error_at=rm.now()))
        elif invalidation == 'heartbeat':
            connection.execute(update(rm.control).where(rm.control.c.id == 2).values(updated_at=rm.now()-timedelta(minutes=2)))
        else:
            connection.execute(update(rebuild.jobs).values(schema_revision=-1))
    with pytest.raises(rm.ProjectionUnavailable):
        cutover.promote(db, job['execution_id'])
    with db.connect() as connection:
        assert rm.state(connection)['tenant_id'] == job['active_tenant']
        assert connection.execute(select(cleanup.checkpoints)).first() is None
        assert connection.execute(select(maintenance.operations)).first() is None


def test_recovered_historical_error_is_retained_but_does_not_block_promotion(db):
    job = validated(db)
    with db.begin() as connection:
        connection.execute(update(rm.control).values(last_error_code='RuntimeError',
            last_error_at=rm.now()-timedelta(minutes=1), consecutive_failures=0))
    assert cutover.promote(db, job['execution_id'])['state'] == 'COLLECTING'
    with db.connect() as connection:
        assert rm.state(connection)['last_error_code'] == 'RuntimeError'


def test_maintenance_and_private_context_refuse_switch_without_changing_pointer(db):
    job = validated(db)
    with db.begin() as connection:
        connection.execute(update(maintenance.control).values(active=True))
    with pytest.raises(rm.ProjectionUnavailable, match='manutenção'):
        cutover.promote(db, job['execution_id'])
    with pytest.raises(rm.ProjectionUnavailable, match='manutenção'):
        rebuild.request(db)
    with pytest.raises(rm.ProjectionUnavailable, match='manutenção'):
        cleanup.cancel(db, job['execution_id'])
    with context.candidate(), pytest.raises(ValueError, match='active projection'):
        cutover.promote(db, job['execution_id'])
    with db.connect() as connection:
        assert rm.state(connection)['tenant_id'] == job['active_tenant']
        assert connection.execute(select(maintenance.operations)).first() is None


@pytest.mark.parametrize('identity,grace', [('wrong', 300), ('a'*32, True), ('a'*32, 59), ('a'*32, 86401)])
def test_invalid_command_arguments_do_not_touch_database(identity, grace):
    class ForbiddenEngine:
        def begin(self):
            pytest.fail('Invalid command reached the database')
    with pytest.raises(ValueError):
        cutover.promote(ForbiddenEngine(), identity, grace_seconds=grace)


def test_late_repeatable_read_producer_survives_switch_and_old_namespace_gc(postgres):
    rm.start_bootstrap(postgres)
    with postgres.begin() as connection:
        obj(connection, identity=2)
    settle(postgres)
    job = validated(postgres)
    with postgres.connect().execution_options(isolation_level='REPEATABLE READ') as delayed:
        transaction = delayed.begin()
        assert rm.state(delayed)['tenant_id'] == job['active_tenant']
        assert rm.read_snapshot(delayed, 'source', 1)['payload']['totals']['objects'] == 1
        cutover.promote(postgres, job['execution_id'], grace_seconds=60)
        expire_grace(postgres)
        collect(postgres)
        assert rm.read_snapshot(delayed, 'source', 1)['payload']['totals']['objects'] == 1
        # The old RR snapshot still sees the retired control row. Its producer
        # trigger must route to the immutable inbox retained by GC, not a lost
        # generation. This commit is deliberately below any replay frontier.
        obj(delayed, identity=1)
        transaction.commit()
    with postgres.connect() as connection:
        active = rm.state(connection)
        assert rm.capture_namespace.pending(connection, active['tenant_id'])
        assert connection.scalar(select(rm.changes.c.tenant_id).where(rm.changes.c.entity_type == 'objects')) == job['active_tenant']
    settle(postgres)
    with postgres.connect() as connection:
        assert rm.read_snapshot(connection, 'source', 1)['payload']['totals']['objects'] == 2


def test_last_complete_inventory_and_copy_history_survive_switch_and_collection(retained):
    db, source, objects, size = retained
    with db.begin() as connection:
        connection.execute(text("UPDATE sources SET status='DISCOVERING',discovery_completed_at=NULL WHERE id=:id"), {'id': source})
        connection.execute(text('DELETE FROM objects WHERE source_id=:id'), {'id': source})
    settle(db)
    with db.connect() as connection:
        before = rm.read_snapshot(connection, 'source', source)['payload']
    job = validated(db)
    cutover.promote(db, job['execution_id'], grace_seconds=60)
    expire_grace(db)
    collect(db)
    with db.connect() as connection:
        after = rm.read_snapshot(connection, 'source', source)['payload']
        assert after['managerial']['totals']['objects'] == objects
        assert after['managerial']['totals']['bytes'] == size
        assert after['last_transfer_unix'] == before['last_transfer_unix']
        assert connection.execute(text('SELECT 1 FROM objects LIMIT 1')).first() is None


def test_postgres_commit_between_readiness_check_and_switch_commit_is_preserved(postgres, monkeypatch):
    rm.start_bootstrap(postgres)
    settle(postgres)
    job = validated(postgres)
    original = cutover._notify_resync
    def concurrent_commit(*args):
        with postgres.begin() as producer:
            producer.execute(text("SET LOCAL lock_timeout='500ms'"))
            obj(producer)
        original(*args)
    monkeypatch.setattr(cutover, '_notify_resync', concurrent_commit)
    cutover.promote(postgres, job['execution_id'])
    with postgres.connect() as connection:
        assert rm.capture_namespace.pending(connection, rm.state(connection)['tenant_id'])
    settle(postgres)
    with postgres.connect() as connection:
        assert rm.read_snapshot(connection, 'source', 1)['payload']['totals']['objects'] == 1


def test_postgres_switch_resync_is_committed_once_and_rollback_is_silent(inventory_postgres, monkeypatch):
    import psycopg
    db = inventory_postgres
    with db.begin() as connection:
        active = rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(active), route='executive', scope_id=1,
            enabled=True, verified_at=rm.now(), verified_version=active['version']))
    job = validated(db)
    marker = int(job['execution_id'][:12], 16)+1000000000
    with db.begin() as connection:
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(version=marker))
    url = make_url(os.environ['RAIJIN_TEST_POSTGRES_URL']).set(drivername='postgresql')
    with psycopg.connect(url.render_as_string(hide_password=False), autocommit=True) as listener:
        listener.execute('LISTEN raijin_console_change')
        def receive():
            # The loopback database can host another frozen regression in a
            # different schema. LISTEN channels are DB-wide: correlate this
            # execution's unique publication version, not unrelated traffic.
            values = [json.loads(item.payload) for item in listener.notifies(timeout=.15)]
            return [value for value in values if value.get('version') == marker+1]
        original = cutover._notify_resync
        def fail_after_notify(*args):
            original(*args)
            assert receive() == []
            raise RuntimeError('abort before commit')
        with monkeypatch.context() as patch:
            patch.setattr(cutover, '_notify_resync', fail_after_notify)
            with pytest.raises(RuntimeError, match='before commit'):
                cutover.promote(db, job['execution_id'])
        assert receive() == []
        result = cutover.promote(db, job['execution_id'])
        with db.connect() as connection:
            generation = rm.state(connection)['generation']
        assert receive() == [dict(kind='RESYNC', version=result['version'], source_id=None, wave_id=None,
            migration_project_id=None, generation=generation, topics=['operations', 'sources', 'waves', 'queue', 'tasks', 'events', 'discovery'])]
        assert cutover.promote(db, job['execution_id'])['already_applied']
        assert receive() == []


def test_security_only_flags_never_emit_shared_resync(postgres):
    import psycopg
    url = make_url(os.environ['RAIJIN_TEST_POSTGRES_URL']).set(drivername='postgresql')
    marker = uuid.uuid4().int % (2**48)
    with psycopg.connect(url.render_as_string(hide_password=False), autocommit=True) as listener:
        listener.execute('LISTEN raijin_console_change')
        with postgres.begin() as connection:
            active = rm.state(connection)
            connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(active), route='console-security',
                scope_id=0, enabled=True, verified_at=rm.now(), verified_version=0))
            cutover._notify_resync(connection, active, marker)
        assert not any(json.loads(item.payload).get('version') == marker for item in listener.notifies(timeout=.15))


def test_generation_diagnostics_are_bounded_read_only_and_do_not_start_validation(db):
    job = rebuild.request(db)
    with db.begin() as connection:
        validation._enroll(connection, job['execution_id'], [('source', number) for number in range(1, 28)])
        before = dict(connection.execute(select(validation.control)).mappings().one())
    statements = []
    def record(_c, _cu, sql, *_args):
        statements.append(sql.lower())
    event.listen(db, 'before_cursor_execute', record)
    try:
        with db.connect() as connection:
            result = rm.status_report(connection)['generation_rebuild']
    finally:
        event.remove(db, 'before_cursor_execute', record)
    assert result['job']['execution_id'] == job['execution_id']
    work = result['validation_work']['PENDING']
    assert work['count_lower_bound'] == 21 and work['more'] and len(work['items']) == 20
    assert result['validation'] == before
    assert result['batch_comparison'] == dict(prepared=False, control=None,
        pending_work=dict(count_lower_bound=0,more=False,items=[]))
    assert not any('count(' in sql or ' from objects' in sql or ' from transfer_queue_items' in sql
        or sql.lstrip().startswith(('insert ', 'update ', 'delete ')) for sql in statements)


@pytest.mark.parametrize('arguments', [
    ['start-rebuild'], ['cancel-rebuild', '--confirm'], ['promote-rebuild', '--confirm', '--execution-id', 'wrong'],
    ['start-rebuild', '--confirm', '--project-id', '1'],
    ['promote-rebuild', '--confirm', '--execution-id', 'a'*32, '--grace-seconds', '59'],
    ['status', '--execution-id', 'a'*32],
])
def test_cli_requires_confirmation_and_exact_execution_without_scope_changes(monkeypatch, arguments):
    cli = runpy.run_path('scripts/console-read-models.py')['main']
    monkeypatch.setattr('sys.argv', ['console-read-models.py', *arguments])
    with pytest.raises(SystemExit) as result:
        cli()
    assert result.value.code == 2


def test_cli_drives_start_status_cancel_and_rejects_promotion_until_validated(db, monkeypatch, capsys):
    cli = runpy.run_path('scripts/console-read-models.py')['main']
    monkeypatch.setitem(cli.__globals__, 'engine', db)
    def run(*arguments):
        monkeypatch.setattr('sys.argv', ['console-read-models.py', *arguments])
        result = cli()
        output = capsys.readouterr()
        return result, output
    result, output = run('start-rebuild', '--confirm')
    assert result == 0
    job = json.loads(output.out)
    result, output = run('status')
    assert result == 0 and json.loads(output.out)['generation_rebuild']['job']['execution_id'] == job['execution_id']
    result, output = run('promote-rebuild', '--confirm', '--execution-id', job['execution_id'])
    assert result == 2 and 'Traceback' not in output.err
    result, output = run('cancel-rebuild', '--confirm', '--execution-id', job['execution_id'])
    assert result == 0 and json.loads(output.out)['state'] == 'CANCELLING'


def test_cli_promotes_only_exact_validated_execution_and_retries_idempotently(db, monkeypatch, capsys):
    job = validated(db)
    cli = runpy.run_path('scripts/console-read-models.py')['main']
    monkeypatch.setitem(cli.__globals__, 'engine', db)
    monkeypatch.setattr('sys.argv', ['console-read-models.py', 'promote-rebuild', '--confirm', '--execution-id', 'f'*32])
    assert cli() == 2
    assert 'execução' in capsys.readouterr().err
    monkeypatch.setattr('sys.argv', ['console-read-models.py', 'promote-rebuild', '--confirm', '--execution-id', job['execution_id']])
    assert cli() == 0
    first = json.loads(capsys.readouterr().out)
    assert first['state'] == 'COLLECTING' and first['already_applied'] is False
    assert cli() == 0
    assert json.loads(capsys.readouterr().out) == {**first, 'already_applied': True}


def test_postgres_busy_writer_lock_refuses_switch_and_releases_admission(postgres):
    rm.start_bootstrap(postgres)
    settle(postgres)
    job = validated(postgres)
    with postgres.begin() as holder:
        holder.execute(text('SELECT pg_advisory_xact_lock(:key)'), {'key': rm.LOCK_ID})
        with pytest.raises(rm.ProjectionUnavailable, match='ocupada'):
            cutover.promote(postgres, job['execution_id'])
        with postgres.connect() as connection:
            assert rm.state(connection)['tenant_id'] == job['active_tenant']
            assert connection.execute(select(maintenance.operations)).first() is None
    assert cutover.promote(postgres, job['execution_id'])['state'] == 'COLLECTING'
