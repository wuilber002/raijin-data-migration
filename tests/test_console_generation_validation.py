"""Contract normalization and independent-time generation comparisons."""

from datetime import timedelta

import pytest
from sqlalchemy import delete, event, select, text, update

from app import console_generation_validation as validation, console_generation_context as context
from app import console_read_models as rm, console_generation_rebuild as rebuild
from test_console_read_models_integration import fixture
from test_console_generation_rebuild import db
from test_console_read_models import engine, settle
from test_console_read_models_postgres import postgres


def ready_pair(db):
    job = rebuild.request(db)
    for _ in range(200):
        rm.consume(db, batch_size=100)
        with db.connect() as connection:
            active = rm.state(connection)
            with context.candidate():
                private = rm.state(connection)
                pending = connection.execute(select(rm.changes).where(rm.changes.c.tenant_id == private['tenant_id'])).first()
                jobs = connection.execute(select(rm.facts.panel_jobs).where(
                    rm.facts.panel_jobs.c.tenant_id == private['tenant_id'])).first()
                if (private['baseline_complete'] and not pending and not jobs and rm.facts.ready(connection, private['tenant_id'])
                        and not rm.inventory.pending(connection, private['tenant_id'])):
                    return active, private, job
    pytest.fail('Candidate comparison fixture did not become ready')


def test_all_published_scope_builders_match_at_one_reference_time(fixture):
    db, _factory, _project, _source = fixture
    active, private, _job = ready_pair(db)
    with db.begin() as connection:
        stamp = rm.now()
        keys = list(connection.execute(select(rm.snapshots.c.scope_type, rm.snapshots.c.scope_id).where(
            rm.snapshots.c.tenant_id == active['tenant_id'])))
        assert any(scope == 'executive' for scope, _ in keys)
        assert any(scope == 'ui/transfer-queue' for scope, _ in keys)
        for scope, identity in keys:
            left = validation.fresh(connection, active, scope, identity, stamp)
            with context.candidate():
                right = validation.fresh(connection, private, scope, identity, stamp)
            assert validation.canonical(scope, left) == validation.canonical(scope, right), (scope, identity, left, right)


def test_cutover_fences_candidate_express_observations_without_republishing_them(fixture):
    from app import console_generation_cutover as cutover, restore_slack
    from test_console_generation_cutover import validated
    db, _factory, _project, _source = fixture
    job = validated(db)
    points = select(rm.snapshots).where(rm.snapshots.c.scope_type == restore_slack.SCOPE,
        rm.snapshots.c.scope_id == 0).order_by(rm.snapshots.c.tenant_id)
    with db.connect() as connection:
        before = connection.execute(points).all()
        assert {row.tenant_id for row in before} == {job['active_tenant'], job['candidate_tenant']}
        assert connection.scalar(select(validation.checks.c.status).where(
            validation.checks.c.scope_type == restore_slack.SCOPE)) == 'MATCH'
    result = cutover.promote(db, job['execution_id'], grace_seconds=60)
    with db.connect() as connection:
        assert connection.execute(points).all() == before
        assert rm.state(connection)['tenant_id'] == job['candidate_tenant']
        veto = rm.read_snapshot(connection, restore_slack.FAILURE_SCOPE, 0)
        assert veto['version'] == result['version']
        assert veto['payload']['reason'] == 'GENERATION_CHANGED'
        assert connection.scalar(select(rm.snapshots.c.version).where(
            rm.snapshots.c.scope_type == restore_slack.SCOPE,
            rm.snapshots.c.tenant_id == job['candidate_tenant'],
            restore_slack.not_superseded(rm.snapshots.c))) is None


def test_fundamental_comparison_builder_never_observes_or_writes_inventory(fixture):
    db, _factory, _project, source = fixture
    statements = []
    def record(_c, _cu, sql, *_args):
        statements.append(sql.lower())
    event.listen(db, 'before_cursor_execute', record)
    try:
        with db.connect() as connection:
            value = rm.scope_payload(connection, rm.state(connection), 'source', source)
    finally:
        event.remove(db, 'before_cursor_execute', record)
    assert value['totals']['objects'] == 3
    assert not any(sql.lstrip().startswith(('insert ', 'update ', 'delete ')) for sql in statements)
    assert not any(' from objects' in sql or ' from transfer_queue_items' in sql for sql in statements)


def test_queue_project_scope_is_compared_from_derived_cells_not_rejected_or_ignored(fixture):
    db,_factory,project,_source=fixture
    statements=[]
    def record(_c,_cu,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(db,'before_cursor_execute',record)
    try:
        with db.connect() as connection:
            current=rm.state(connection)
            assert validation.fresh(connection,current,'queue-project',project,rm.now())==rm.scope_payload(connection,current,'queue-project',project)
    finally:event.remove(db,'before_cursor_execute',record)
    assert not any(' from '+name+' ' in sql for sql in statements for name in ('objects','transfer_queue_items'))


def test_executive_comparison_does_not_use_damaged_old_source_snapshot_as_reference(fixture):
    db, _factory, project, source = fixture
    with db.begin() as connection:
        active = rm.state(connection)
        before = validation.fresh(connection, active, 'executive', project, rm.now())
        connection.execute(update(rm.snapshots).where(rm.snapshots.c.tenant_id == active['tenant_id'],
            rm.snapshots.c.scope_type == 'source', rm.snapshots.c.scope_id == source).values(payload_json='not valid JSON'))
    statements = []
    def record(_c, _cu, sql, *_args):
        statements.append(sql.lower())
    event.listen(db, 'before_cursor_execute', record)
    try:
        with db.connect() as connection:
            assert validation.fresh(connection, rm.state(connection), 'executive', project, rm.now()) == before
    finally:
        event.remove(db, 'before_cursor_execute', record)
    assert not any(sql.lstrip().startswith(('insert ', 'update ', 'delete ')) for sql in statements)
    assert not any(' from objects' in sql or ' from transfer_queue_items' in sql for sql in statements)


def test_normalization_does_not_hide_real_identity_status_time_or_missing_fields():
    import copy
    base = {'managerial': {'inventory_generation': 'a'*32, 'discovery_generation': 12,
        'completed_at': '2026-12-02T12:00:00Z', 'inventory_complete': True},
        'totals': {'objects': 5, 'bytes': 100, 'failed_objects': 0},
        'source': {'id': 1, 'discovery_generation': 12, 'status': 'DISCOVERED'}}
    same = copy.deepcopy(base)
    same['managerial']['inventory_generation'] = 'b'*32
    same['totals'].pop('failed_objects')
    assert validation.canonical('source', base) == validation.canonical('source', same)
    for parent, key, value in [('totals', 'bytes', 99), ('managerial', 'completed_at', None),
                              ('managerial', 'discovery_generation', 13), ('source', 'id', 2),
                              ('source', 'status', 'DISCOVERING')]:
        changed = copy.deepcopy(same)
        changed[parent][key] = value
        assert validation.canonical('source', base) != validation.canonical('source', changed)
    assert validation.canonical('ui/operations', {'total': 0}) != validation.canonical('ui/operations', {})


def test_comparison_keeps_integer_precision_and_only_tolerates_small_float_noise():
    assert not validation.matches({'bytes': 2**60}, {'bytes': 2**60+1})
    assert not validation.matches({'bytes': 1000.0}, {'bytes': 1000.0})
    assert not validation.matches({'count': 1}, {'count': 1.0})
    assert validation.matches({'rate_mbps': 12.3456789}, {'rate_mbps': 12.34567890001})
    assert not validation.matches({'rate_mbps': 12.34}, {'rate_mbps': 12.35})
    assert not validation.matches({'rate_mbps': float('nan')}, {'rate_mbps': float('nan')})
    assert not validation.matches({'value': None}, {'value': 0})


def snapshot_row(connection, tenant, scope='source', identity=1):
    connection.execute(rm.snapshots.insert().values(tenant_id=tenant, scope_type=scope, scope_id=identity,
        contract_version=rm.CONTRACT_VERSION, generation='a'*32, version=0,
        payload_json='{}', computed_at=rm.now()))


def mark_ready(connection, job):
    connection.execute(update(validation.checks).where(validation.checks.c.execution_id == job['execution_id'])
        .values(status='MATCH'))
    connection.execute(update(validation.control).where(validation.control.c.execution_id == job['execution_id'])
        .values(state='READY', seed_phase='DONE', ready_at=rm.now()))
    connection.execute(update(rebuild.jobs).where(rebuild.jobs.c.id == 1).values(state='READY'))


@pytest.mark.parametrize('operation', ['insert', 'update', 'delete', 'rekey'])
def test_snapshot_mutation_invalidates_proof_in_the_same_transaction(db, operation):
    job = rebuild.request(db)
    with db.begin() as connection:
        if operation != 'insert':
            snapshot_row(connection, job['candidate_tenant'])
        mark_ready(connection, job)
        before = connection.scalar(select(validation.control.c.mutation_version))
        if operation == 'insert':
            snapshot_row(connection, job['candidate_tenant'])
        elif operation == 'update':
            connection.execute(update(rm.snapshots).where(rm.snapshots.c.tenant_id == job['candidate_tenant'])
                .values(payload_json='{"changed":true}'))
        elif operation == 'delete':
            connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id == job['candidate_tenant']))
        else:
            connection.execute(update(rm.snapshots).where(rm.snapshots.c.tenant_id == job['candidate_tenant'])
                .values(scope_type='wave', scope_id=2))
        dirty = list(connection.execute(select(validation.checks).where(validation.checks.c.status == 'PENDING')).mappings())
        assert {(item['scope_type'], item['scope_id']) for item in dirty} == (
            {('source', 1), ('wave', 2)} if operation == 'rekey' else {('source', 1)})
        assert rebuild.current(connection)['state'] == 'VALIDATING'
        assert connection.scalar(select(validation.control.c.mutation_version)) > before


def test_rollback_and_unrelated_namespace_do_not_invalidate_current_proof(db):
    job = rebuild.request(db)
    with db.begin() as connection:
        mark_ready(connection, job)
        before = connection.scalar(select(validation.control.c.mutation_version))
    with db.connect() as connection:
        transaction = connection.begin()
        snapshot_row(connection, job['candidate_tenant'])
        transaction.rollback()
    with db.begin() as connection:
        snapshot_row(connection, 'unrelated-namespace')
        assert rebuild.current(connection)['state'] == 'READY'
        assert connection.scalar(select(validation.control.c.mutation_version)) == before
        assert connection.execute(select(validation.checks)).first() is None


def test_enabled_missing_panel_is_enrolled_and_flag_change_resets_seed(db):
    job = rebuild.request(db)
    with db.begin() as connection:
        assert validation.seed(connection, job, 2) == 1
        assert connection.scalar(select(validation.control.c.seed_phase)) == 'FLAGS'
        connection.execute(rm.routes.insert().values(tenant_id=job['active_tenant'], route='waves', scope_id=7,
            enabled=True, verified_at=rm.now(), verified_version=0))
        assert connection.scalar(select(validation.control.c.seed_phase)) == 'SNAPSHOTS'
        validation.seed(connection, job, 2)
        validation.seed(connection, job, 2)
        item = connection.execute(select(validation.checks)).mappings().one()
        assert (item['scope_type'], item['scope_id'], item['status']) == ('ui/waves', 7, 'PENDING')
        mark_ready(connection, job)
        connection.execute(update(rm.routes).values(enabled=False))
        assert rebuild.current(connection)['state'] == 'VALIDATING'
        assert connection.scalar(select(validation.control.c.seed_phase)) == 'SNAPSHOTS'


def test_seed_paginates_snapshot_union_without_omitting_interleaved_keys(db):
    job = rebuild.request(db)
    with db.begin() as connection:
        for tenant, keys in ((job['active_tenant'], [1, 4, 7]), (job['candidate_tenant'], [2, 4, 6])):
            for identity in keys:
                snapshot_row(connection, tenant, identity=identity)
        # Remove trigger-enrolled checks to exercise the initial enumeration itself.
        connection.execute(delete(validation.checks))
        for _ in range(10):
            validation.seed(connection, job, 1)
            if connection.scalar(select(validation.control.c.seed_phase)) == 'DONE':
                break
        assert set(connection.scalars(select(validation.checks.c.scope_id))) == {1, 2, 4, 6, 7}
        snapshot_row(connection, job['candidate_tenant'], identity=3)  # Below the finished cursor.
        assert 3 in set(connection.scalars(select(validation.checks.c.scope_id)))


def test_full_fixture_can_become_ready_without_switching_public_namespace(fixture):
    db, _factory, _project, _source = fixture
    active, _private, job = ready_pair(db)
    for _ in range(200):
        result = rm.consume(db, batch_size=100)
        assert result['processed']+result.get('inventory_processed', 0)+result.get('rebuild_failed_attempt_budget', 0) <= 100
        with db.connect() as connection:
            if rebuild.current(connection)['state'] == 'READY':
                assert rm.state(connection)['tenant_id'] == active['tenant_id']
                assert set(connection.scalars(select(validation.checks.c.status))) == {'MATCH'}
                assert connection.scalar(select(validation.control.c.ready_at)) is not None
                return
    with db.connect() as connection:
        diagnostics = list(connection.execute(select(validation.checks.c.scope_type, validation.checks.c.scope_id,
            validation.checks.c.status, validation.checks.c.error_code)))
    pytest.fail(f'Validation did not become ready: {diagnostics}')


def test_derived_writer_uses_fresh_metadata_without_changing_caller_rr_engine(postgres, monkeypatch):
    old = postgres.execution_options(isolation_level='REPEATABLE READ')
    rm.start_bootstrap(old)
    seen = []
    original = rm._payloads
    def capture(connection, work):
        seen.append(connection.scalar(text('SHOW transaction_isolation')))
        return original(connection, work)
    monkeypatch.setattr(rm, '_payloads', capture)
    rm.consume(old)
    assert seen and set(seen) == {'read committed'}
    with old.connect() as connection:
        assert connection.scalar(text('SHOW transaction_isolation')) == 'repeatable read'


def single_comparison(connection, job):
    validation._enroll(connection, job['execution_id'], [('source', 1)])
    connection.execute(update(validation.control).values(seed_phase='DONE'))


@pytest.mark.parametrize('failure', ['mismatch', 'builder-error', 'publication-error'])
def test_failed_comparison_retries_without_promoting_or_losing_published_data(db, monkeypatch, failure):
    job = rebuild.request(db)
    with db.begin() as connection:
        snapshot_row(connection, job['candidate_tenant'])
        single_comparison(connection, job)
    stamp = rm.now()
    monkeypatch.setattr(rm, 'now', lambda: stamp)
    monkeypatch.setattr(validation, 'blocked', lambda *_, **_options: None)
    def build(_connection, current, *_args):
        if current['tenant_id'] == job['candidate_tenant']:
            if failure == 'builder-error':
                raise RuntimeError('sensitive information must not enter diagnostics')
            if failure == 'mismatch':
                return {'totals': {'objects': 2, 'bytes': 200}}
        return {'totals': {'objects': 1, 'bytes': 100}}
    monkeypatch.setattr(validation, 'fresh', build)
    original = rm._store
    def fail_after_publication(*args, **kwargs):
        original(*args, **kwargs)
        raise RuntimeError('sensitive publication fault')
    if failure == 'publication-error':
        monkeypatch.setattr(rm, '_store', fail_after_publication)
    with db.begin() as connection:
        assert validation.advance(connection, job, 1) == 1
        check = connection.execute(select(validation.checks)).mappings().one()
        assert check['status'] == ('MISMATCH' if failure == 'mismatch' else 'ERROR')
        assert check['error_code'] == ('CONTENT_MISMATCH' if failure == 'mismatch' else 'RuntimeError')
        assert check['attempts'] == 1 and check['compared_at'] is not None
        assert 'sensitive' not in str(dict(check))
        assert validation.advance(connection, job, 1) == 0  # Honors future backoff.
        assert rebuild.current(connection)['state'] != 'READY'
        assert rm.state(connection)['tenant_id'] == job['active_tenant']
        assert connection.scalar(select(rm.snapshots.c.payload_json).where(
            rm.snapshots.c.tenant_id == job['candidate_tenant'])) == '{}'
    monkeypatch.setattr(rm, 'now', lambda: stamp+timedelta(seconds=61))
    monkeypatch.setattr(rm, '_store', original)
    monkeypatch.setattr(validation, 'fresh', lambda *_: {'totals': {'objects': 1, 'bytes': 100}})
    with db.begin() as connection:
        assert validation.advance(connection, job, 1) == 1
        check = connection.execute(select(validation.checks)).mappings().one()
        assert check['status'] == 'MATCH' and check['attempts'] == 2
        assert check['error_code'] is None and check['active_hash'] == check['candidate_hash']
        assert validation.advance(connection, job, 1) == 1
        assert rebuild.current(connection)['state'] == 'READY'


def test_comparison_publication_and_proof_roll_back_as_one_unit(db, monkeypatch):
    job = rebuild.request(db)
    with db.begin() as connection:
        snapshot_row(connection, job['candidate_tenant'])
        single_comparison(connection, job)
        before = connection.scalar(select(validation.control.c.mutation_version))
        private_version = connection.scalar(select(rm.control.c.version).where(rm.control.c.id == 2))
    monkeypatch.setattr(validation, 'blocked', lambda *_, **_options: None)
    monkeypatch.setattr(validation, 'fresh', lambda *_: {'totals': {'objects': 1}})
    with pytest.raises(RuntimeError, match='outer transaction fault'):
        with rm.projection_transaction(db) as connection:
            assert validation.advance(connection, job, 1) == 1
            assert connection.scalar(select(validation.checks.c.status)) == 'MATCH'
            raise RuntimeError('outer transaction fault')
    with db.connect() as connection:
        assert connection.scalar(select(validation.checks.c.status)) == 'PENDING'
        assert connection.scalar(select(validation.control.c.mutation_version)) == before
        assert connection.scalar(select(rm.control.c.version).where(rm.control.c.id == 2)) == private_version
        assert connection.scalar(select(rm.snapshots.c.payload_json).where(
            rm.snapshots.c.tenant_id == job['candidate_tenant'])) == '{}'


def test_pending_invalidation_is_not_hidden_by_clock_drift(db, monkeypatch):
    job = rebuild.request(db)
    stamp = rm.now()
    with db.begin() as connection:
        single_comparison(connection, job)
        connection.execute(update(validation.checks).values(retry_at=stamp+timedelta(days=1)))
    monkeypatch.setattr(rm, 'now', lambda: stamp)
    monkeypatch.setattr(validation, 'blocked', lambda *_, **_options: None)
    monkeypatch.setattr(validation, 'fresh', lambda *_: None)
    with db.begin() as connection:
        assert validation.advance(connection, job, 1) == 1
        assert connection.scalar(select(validation.checks.c.status)) == 'MATCH'


def test_new_input_and_future_panel_backoff_invalidate_readiness(fixture):
    db, _factory, _project, source = fixture
    _active, _private, job = ready_pair(db)
    for _ in range(200):
        rm.consume(db, batch_size=100)
        with db.connect() as connection:
            if rebuild.current(connection)['state'] == 'READY':
                break
    else:
        pytest.fail('Validation did not settle')
    with db.begin() as connection:
        active = rm.state(connection)
        connection.execute(rm.facts.panel_jobs.insert().values(tenant_id=active['tenant_id'], family='waves',
            scope_id=source, queued_at=rm.now(), attempts=1, requested_version=active['version'],
            due_at=rm.now()+timedelta(days=1), error_code='RuntimeError'))
        assert validation.advance(connection, job, 1) == 0
        assert connection.scalar(select(validation.control.c.blocked_reason)) == 'ACTIVE_PANEL_PENDING'
        assert rebuild.current(connection)['state'] == 'VALIDATING'
        connection.execute(delete(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.tenant_id == active['tenant_id']))
        connection.execute(text('UPDATE sources SET name=name WHERE id=:id'), {'id': source})
        assert validation.blocked(connection, rm.now()) == 'ACTIVE_INPUT_PENDING'


def test_validation_policy_changes_require_explicit_migration(db):
    job = rebuild.request(db)
    with db.begin() as connection:
        connection.execute(update(validation.control).values(policy_version=validation.POLICY_VERSION+1))
        with pytest.raises(RuntimeError, match='policy changed'):
            validation.advance(connection, job, 1)


def test_postgres_validation_sql_error_does_not_abort_active_transaction(postgres, monkeypatch):
    rm.start_bootstrap(postgres)
    settle(postgres)
    job = rebuild.request(postgres)
    with postgres.begin() as connection:
        single_comparison(connection, job)
    monkeypatch.setattr(validation, 'blocked', lambda *_, **_options: None)
    def fail(connection, current, *_args):
        if current['tenant_id'] == job['candidate_tenant']:
            connection.execute(text('SELECT 1/0'))
        return None
    monkeypatch.setattr(validation, 'fresh', fail)
    with postgres.begin() as connection:
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(version=123))
        assert validation.advance(connection, job, 1) == 1
        assert connection.scalar(select(validation.checks.c.status)) == 'ERROR'
        assert connection.scalar(select(validation.checks.c.error_code)) == 'DataError'
        assert connection.scalar(select(rm.control.c.version).where(rm.control.c.id == 1)) == 123
        assert connection.scalar(text('SELECT 1')) == 1
    with postgres.connect() as connection:
        assert rm.state(connection)['version'] == 123


def test_postgres_seed_limits_each_namespace_before_database_union(postgres):
    rm.start_bootstrap(postgres)
    settle(postgres)
    job = rebuild.request(postgres)
    with postgres.begin() as connection:
        for tenant in (job['active_tenant'], job['candidate_tenant']):
            connection.execute(text("INSERT INTO console_read_snapshots(tenant_id,scope_type,scope_id,contract_version,"
                "generation,version,payload_json,computed_at) SELECT :owner,'source',g,2,'fixture',0,'{}',CURRENT_TIMESTAMP "
                "FROM generate_series(1,10000) g"), {'owner': tenant})
        connection.execute(text('ANALYZE console_read_snapshots'))
        connection.execute(delete(validation.checks))
        connection.execute(update(validation.control).values(cursor_scope='source', cursor_id=7000))
    captured = []
    def record(_c, _cu, sql, parameters, *_args):
        if sql.lstrip().lower().startswith('select') and 'from console_read_snapshots' in sql.lower():
            captured.append((sql, parameters))
    event.listen(postgres, 'before_cursor_execute', record)
    try:
        with postgres.begin() as connection:
            assert validation.seed(connection, job, 20) == 20
    finally:
        event.remove(postgres, 'before_cursor_execute', record)
    assert len(captured) == 1 and 'offset' not in captured[0][0].lower()
    with postgres.connect() as connection:
        plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+captured[0][0],
            captured[0][1]).scalar_one()[0]['Plan']
        assert set(connection.scalars(select(validation.checks.c.scope_id))) == set(range(7001, 7021))
    def nodes(node):
        return [node]+[child for item in node.get('Plans', []) for child in nodes(item)]
    scans = [node for node in nodes(plan) if node.get('Relation Name') == 'console_read_snapshots']
    assert len(scans) == 2
    assert all(node['Node Type'] in ('Index Scan', 'Index Only Scan') and
        node.get('Index Name') == 'console_read_snapshots_pkey' and node['Actual Rows'] <= 20 for node in scans)
    assert plan['Actual Rows'] == 20


def test_postgres_validation_reinstall_does_not_drop_triggers_or_wait_for_readers(postgres):
    # AccessShareLock from an existing reader must not conflict with reinstall.
    with postgres.connect() as reader:
        transaction = reader.begin()
        reader.execute(select(rm.snapshots).limit(1))
        statements = []
        def record(_c, _cu, sql, *_args):
            statements.append(sql.lower())
        event.listen(postgres, 'before_cursor_execute', record)
        try:
            with postgres.begin() as connection:
                connection.execute(text("SET LOCAL lock_timeout='200ms'"))
                validation.install(connection)
        finally:
            event.remove(postgres, 'before_cursor_execute', record)
            transaction.rollback()
    assert not any(sql.lstrip().startswith(('drop ', 'create ', 'alter ')) for sql in statements)
