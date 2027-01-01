"""Navigation contracts are preserved; promoted readers only fetch snapshots."""

from datetime import datetime, timedelta
import asyncio
import json

import pytest
from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder
from sqlalchemy import delete, event, select, text, update
from sqlalchemy.exc import DBAPIError

from app import main, console_read_models as rm, console_read_panels as panels, console_read_facts as facts
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres, pricing_postgres


def test_empty_publication_avoids_sql_but_still_validates_family(monkeypatch):
    def unexpected(*args):
        pytest.fail('No readiness or catalog query is needed for an empty batch')
    monkeypatch.setattr(facts, 'ready', unexpected)
    panels.publish(None, {'tenant_id': 'empty'}, set(), 1)
    with pytest.raises(ValueError, match='Unsupported'):
        panels.publish(None, {'tenant_id': 'empty'}, set(), 1, families={'unknown'})


def calls(session, project, source):
    return {
        ("sources", 0): {"items": main.list_sources(session, compact=False)},
        ("source-summary", source): main._calculate_source_summary(source, session),
        ("projects", 0): {"items": main.list_migration_projects(False, session)},
        ("project-summary", project): main.migration_project_metrics(
            session, session.get(main.MigrationProject, project), include_costs=False),
        ("waves", source): {"items": main.list_waves(source, session)},
        ("discovery-queue", 0): {"items": main.discovery_queue(session=session)},
        ("discovery-queue", project): {"items": main.discovery_queue(project_id=project, session=session)},
        ("deep-audits", 0): main.deep_audits(session=session),
        ("deep-audits", project): main.deep_audits(project_id=project, session=session),
        ("active-operations", 0): main.active_operations(session=session),
        ("active-operations", project): main.active_operations(project_id=project, session=session),
        ("transfer-queue", 0): main.transfer_queue(session=session),
        ("transfer-queue", project): main.transfer_queue(project_id=project, session=session),
        ("operational-alerts", 0): main.operational_alerts(session=session),
    }


def test_published_sources_panel_includes_region_detection_failure(fixture):
    engine, factory, _, source_id = fixture
    with factory() as session:
        source = session.get(main.Source, source_id)
        source.aws_bucket_region = None
        main.record_event(session, 'SOURCE_BUCKET_REGION_DETECTION_FAILED',
            'Falha ao determinar a região.', source_id=source_id)
        session.commit()
    settle(engine)
    with engine.connect() as connection:
        payload = rm.published_payload(connection, 'ui/sources', 0)
        source = next(item for item in payload['items'] if item['id'] == source_id)
        assert source['aws_region_detection_failed'] is True


def test_published_sources_panel_includes_region_access_failure(fixture):
    engine, factory, _, source_id = fixture
    with factory() as session:
        source = session.get(main.Source, source_id)
        source.aws_bucket_region = 'us-east-1'
        source.aws_connection_region_id = None
        main.record_event(session, 'SOURCE_REGION_ACCESS_VALIDATION_FAILED',
            'Falha ao validar o acesso.', source_id=source_id)
        session.commit()
    settle(engine)
    with engine.connect() as connection:
        payload = rm.published_payload(connection, 'ui/sources', 0)
        source = next(item for item in payload['items'] if item['id'] == source_id)
        assert source['aws_region_access_validation_failed'] is True


def assert_contract(actual, expected, path=""):
    if isinstance(expected, dict):
        assert actual.keys() == expected.keys(), path
        for name in expected:
            assert_contract(actual[name], expected[name], path + "." + name)
    elif isinstance(expected, list):
        assert len(actual) == len(expected), path
        for index, entry in enumerate(expected):
            assert_contract(actual[index], entry, path + f"[{index}]")
    else:
        if isinstance(actual, str) and isinstance(expected, str) and len(actual) >= 19 and actual[4:5] == "-" and actual[10:11] == "T":
            # SQLite returns legacy DateTime columns without tzinfo; facts
            # deliberately canonicalize the same UTC instant.
            assert facts.timestamp(actual) == facts.timestamp(expected), path
            return
        assert actual == expected, path


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_durable_coalescing_never_rewinds_or_resets_failed_job(request, backend):
    engine, _, _, source = request.getfixturevalue(backend)
    with engine.begin() as connection:
        control = rm.state(connection)
        connection.execute(delete(facts.panel_jobs))
        version = control['version'] + 10
        panels.publish(connection, control, {('source', source)}, version, families={'source-summary'})
        key = (facts.panel_jobs.c.tenant_id == control['tenant_id'],
               facts.panel_jobs.c.family == 'source-summary', facts.panel_jobs.c.scope_id == source)
        connection.execute(update(facts.panel_jobs).where(*key).values(attempts=2, error_code='OperationalError'))
        initial = connection.execute(select(facts.panel_jobs).where(*key)).mappings().one()
        for requested in (version - 1, version, version + 1, version - 2):
            panels.publish(connection, control, {('source', source)}, requested, families={'source-summary'})
        result = connection.execute(select(facts.panel_jobs).where(*key)).mappings().one()
        assert result['requested_version'] == version + 1
        assert (result['queued_at'], result['due_at'], result['attempts'], result['error_code']) == (
            initial['queued_at'], initial['due_at'], 2, 'OperationalError')


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_missing_panel_repair_gets_bounded_turn_while_queue_is_busy(request, backend, monkeypatch):
    engine, _, _, source = request.getfixturevalue(backend)
    settle(engine)
    monkeypatch.setattr(rm.observability_navigation, 'work_pending', lambda *_: False)
    with panels._repair_lock:
        panels._repair_deadlines.pop(engine, None)
        panels._repair_cursors.pop(engine, None)
        panels._global_repair_cursors.pop(engine, None)
    with engine.begin() as connection:
        control = rm.state(connection)
        connection.execute(delete(facts.panel_jobs))
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(control),
            route='source-summary', scope_id=source, enabled=True,
            verified_version=control['version'], verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==control['tenant_id'],
            rm.snapshots.c.scope_type=='ui/source-summary', rm.snapshots.c.scope_id==source))
        stamp = rm.now() - timedelta(minutes=1)
        connection.execute(facts.panel_jobs.insert().values(tenant_id=control['tenant_id'], family='sources',
            scope_id=0, queued_at=stamp, due_at=stamp, attempts=0, error_code=None,
            requested_version=control['version']))
    reserved = ((control['version'] // 32) + 1) * 32 + 7
    with engine.begin() as connection:
        assert panels.tick(connection, rm.state(connection), reserved) == 1
        jobs = {(row.family, row.scope_id) for row in connection.execute(select(
            facts.panel_jobs.c.family, facts.panel_jobs.c.scope_id).where(
                facts.panel_jobs.c.tenant_id==control['tenant_id']))}
        assert ('sources', 0) in jobs and ('source-summary', source) in jobs
    monkeypatch.setattr(panels, 'build_payload', lambda *_: {'items': []})
    with engine.begin() as connection:
        assert panels.tick(connection, rm.state(connection), reserved + 1) == 1
        jobs = {(row.family, row.scope_id) for row in connection.execute(select(
            facts.panel_jobs.c.family, facts.panel_jobs.c.scope_id).where(
                facts.panel_jobs.c.tenant_id==control['tenant_id']))}
        assert ('sources', 0) not in jobs and ('source-summary', source) in jobs


def test_capacity_turn_only_expedites_new_live_measurements():
    from sqlalchemy import create_engine
    from app import restore_slack
    engine = create_engine('sqlite://')
    jobs, lane = facts.panel_jobs, main.RuntimeLaneMeasurement.__table__
    for table in (jobs, lane, rm.snapshots):
        table.create(engine)
    now = rm.now()
    with engine.begin() as db:
        for family, age in [('transfer-queue', 60), ('observability', 1)]:
            db.execute(jobs.insert().values(tenant_id='local', family=family, scope_id=0,
                queued_at=now-timedelta(seconds=age), due_at=now, attempts=0, requested_version=1))
        def pick(version=1):
            return panels._next_due_panel(db, 'local', version, now)['family']
        db.execute(lane.insert().values(observed_at=now-restore_slack.TTL))
        assert pick() == 'transfer-queue'
        db.execute(lane.insert().values(observed_at=now-timedelta(seconds=2)))
        assert pick() == 'observability'
        assert pick(5) == pick(9) == 'observability'
        assert pick(4) == pick(7) == 'transfer-queue'
        job = jobs.update().where(jobs.c.family == 'observability')
        def requested():
            return panels._next_due_panel(db, 'local', 4, now, requested=True)['family']
        assert requested() == 'observability'
        db.execute(job.values(attempts=1))
        assert requested() == 'transfer-queue'
        assert pick() == 'transfer-queue'
        db.execute(job.values(attempts=0, due_at=now+timedelta(seconds=1)))
        assert requested() == 'transfer-queue'
        assert pick() == 'transfer-queue'
        db.execute(job.values(due_at=now))
        db.execute(rm.snapshots.insert().values(tenant_id='local', scope_type=restore_slack.SCOPE,
            scope_id=0, computed_at=now, generation='a', version=1, contract_version=1, payload_json='{}'))
        assert pick() == 'transfer-queue'


def test_offer_refresh_does_not_replay_or_store_message():
    now = rm.now()
    data = rm._encode_payload('events', dict(kind='P0_SLOT_DECISION', created_at=now,
        message='{"refresh":true,"reason":"UNAVAILABLE"}'))
    ledger = {('events', 1): data}
    assert 'message' not in data
    assert panels.capacity_requested(ledger, now)
    assert not panels.capacity_requested(ledger, now + timedelta(seconds=31))


def test_global_panel_priority_is_bounded_and_respects_retry_and_scope():
    from sqlalchemy import create_engine
    engine = create_engine('sqlite://')
    jobs = facts.panel_jobs
    jobs.create(engine)
    now = rm.now()
    with engine.begin() as connection:
        def enqueue(family, age, scope=0, tenant='local', delay=0, attempts=0):
            connection.execute(jobs.insert().values(tenant_id=tenant, family=family, scope_id=scope,
                queued_at=now-timedelta(seconds=age), due_at=now+timedelta(seconds=delay),
                attempts=attempts, requested_version=1))
        enqueue('source-summary', 120, 1)
        enqueue('operations', 100, 7)
        enqueue('observability', 90, tenant='other')
        enqueue('deep-audits', 80, delay=1)
        enqueue('transfer-queue', 70, attempts=1)
        enqueue('active-operations', 9)
        def pick(version):
            return panels._next_due_panel(connection, 'local', version, now)['family']
        assert pick(1) == 'source-summary'
        enqueue('operations', 10)
        enqueue('discovery-queue', 12)
        assert [pick(v) for v in range(5)] == [
            'operations','discovery-queue','operations','discovery-queue','source-summary']
        enqueue('deep-audits', 110, 8)
        assert pick(7) == 'deep-audits'
        assert pick(10) == 'operations'
        assert pick(11) == 'discovery-queue'
        assert pick(14) == 'source-summary'
        connection.execute(delete(jobs).where(jobs.c.scope_id==7))
        assert pick(20) == 'deep-audits'
        connection.execute(delete(jobs).where(jobs.c.scope_id==8))
        assert pick(22) == 'source-summary'
        connection.execute(delete(jobs).where(jobs.c.family=='discovery-queue'))
        assert pick(6) == 'operations'
    engine.dispose()


def test_unchanged_discovery_consumes_job_without_changing_content_version(fixture):
    engine, _, _, _ = fixture
    with engine.begin() as connection:
        control = rm.state(connection)
        key = select(rm.snapshots.c.version, rm.snapshots.c.computed_at).where(
            rm.snapshots.c.scope_type=='ui/discovery-queue', rm.snapshots.c.scope_id==0)
        original = connection.execute(key).one()
        now = rm.now()
        connection.execute(facts.panel_jobs.insert().values(tenant_id=control['tenant_id'],
            family='discovery-queue', scope_id=0, queued_at=now-timedelta(seconds=20),
            due_at=now, attempts=0, requested_version=control['version']))
        assert panels.tick(connection, control, (control['version']//20+1)*20+1)==1
        assert not connection.execute(select(facts.panel_jobs)).first()
        assert connection.execute(key).one()==original


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_global_reference_validation_does_not_promote_readers(request, backend):
    engine, _, _, _ = request.getfixturevalue(backend)
    for family in panels.GLOBAL_OPERATIONAL_PANELS:
        result = panels.configure_reader(engine, family, 0)
        assert result['matches'] and not result['promoted'], family
    with engine.connect() as connection:
        assert not connection.execute(select(rm.routes).where(rm.routes.c.enabled.is_(True))).first()


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_project_operations_consistent_validation(request, backend, monkeypatch):
    from types import SimpleNamespace
    engine, factory, project, source = request.getfixturevalue(backend)
    with factory.begin() as session:
        other = main.MigrationProject(name="other project")
        session.add(other); session.flush()
        foreign = main.Source(name="foreign", s3_bucket="foreign", aws_region="us-east-1",
            destination_bucket="foreign", migration_project_id=other.id)
        session.add(foreign); session.flush()
        job = main.DiscoveryJob(source_id=foreign.id, state="RUNNING")
        session.add(job); session.flush()
        other_id, foreign_id, job_id = other.id, foreign.id, job.id
    settle(engine)
    with engine.begin() as c:
        c.execute(rm.changes.insert().values(tenant_id=rm.state(c)['tenant_id'],
            entity_type='discovery_jobs', entity_id=job_id, bootstrap=False,
            source_id=foreign_id, previous_source_id=foreign_id, queued_at=rm.now(), changed_at=rm.now()))
    assert panels.configure_reader(engine, 'operations', project)['matches']
    for scope, promote in [(other_id, False), (0, False), (project, True)]:
        with pytest.raises(rm.ProjectionUnavailable, match='pendentes'):
            panels.configure_reader(engine, 'operations', scope, promote=promote)
    with engine.begin() as c:
        c.execute(update(rm.changes).values(previous_source_id=source))
    with pytest.raises(rm.ProjectionUnavailable, match='pendentes'):
        panels.configure_reader(engine, 'operations', project)
    waits = []
    def release(seconds):
        assert engine.pool.checkedout() == 0 if hasattr(engine.pool, 'checkedout') else True
        waits.append(seconds)
        with engine.begin() as c:
            c.execute(delete(rm.changes))
    monkeypatch.setattr(panels, 'time', SimpleNamespace(monotonic=lambda: sum(waits), sleep=release))
    result = panels.configure_reader(engine, 'operations', project, wait_seconds=4)
    assert result['matches'] and not result['promoted'] and waits == [2]


def test_operations_foreign_object_and_queue_require_matching_wave_and_ledger():
    from sqlalchemy import create_engine
    engine = create_engine('sqlite://')
    control = {'tenant_id': 'local'}
    with engine.begin() as c:
        rm.changes.create(c)
        rm.ledger.create(c)
        c.exec_driver_sql('CREATE TABLE sources (id INTEGER PRIMARY KEY, migration_project_id INTEGER)')
        c.exec_driver_sql('INSERT INTO sources VALUES (1,2)')
        c.exec_driver_sql('CREATE TABLE waves (id INTEGER PRIMARY KEY, source_id INTEGER)')
        c.exec_driver_sql('INSERT INTO waves VALUES (4,1)')
        c.exec_driver_sql('CREATE TABLE objects (id INTEGER PRIMARY KEY, source_id INTEGER, wave_id INTEGER)')
        c.exec_driver_sql('INSERT INTO objects VALUES (10,1,4)')
        c.exec_driver_sql('CREATE TABLE transfer_queue_items (id INTEGER PRIMARY KEY, source_id INTEGER, wave_id INTEGER, object_id INTEGER)')
        c.exec_driver_sql('INSERT INTO transfer_queue_items VALUES (11,1,4,10)')
        for kind, key in [('objects',10), ('transfer_queue_items',11)]:
            identity = dict(tenant_id='local', entity_type=kind, entity_id=key)
            c.execute(rm.changes.insert().values(**identity, source_id=1, previous_source_id=1,
                queued_at=rm.now(), changed_at=rm.now()))
            c.execute(rm.ledger.insert().values(**identity, payload_json=json.dumps({'s':1, 'w':4})))
        assert panels._foreign_operations_changes(c, control, 1)
        c.exec_driver_sql('UPDATE transfer_queue_items SET object_id=99')
        assert not panels._foreign_operations_changes(c, control, 1)
        c.exec_driver_sql('UPDATE transfer_queue_items SET object_id=10')
        c.execute(update(rm.ledger).values(payload_json=json.dumps({'s':1,'w':3})))
        assert not panels._foreign_operations_changes(c, control, 1)
    engine.dispose()


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_operations_task_counts_follow_group_by_after_transitions(request, backend):
    from test_console_task_statistics import wave
    engine, factory, project, source = request.getfixturevalue(backend)
    with factory.begin() as session:
        task = main.Task(wave_id=wave(session, source), kind='POLL_RESTORE', state='READY')
        session.add(task)
        session.flush()
        task_id = task.id
    for state in ('READY', 'RUNNING', 'FAILED'):
        if state != 'READY':
            with factory.begin() as session:
                session.get(main.Task, task_id).state = state
        settle(engine)
        for scope in (0, project):
            with engine.connect() as c:
                counts = rm.published_payload(c, 'ui/operations', scope)['tasks']
            assert counts == {state: 1, 'ACTIONABLE_FAILED': int(state == 'FAILED'), 'HISTORICAL_FAILED': 0}
            assert panels.configure_reader(engine, 'operations', scope)['matches']


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_operations_task_contract_repairs_existing_snapshots(request, backend):
    engine, _, project, _ = request.getfixturevalue(backend)
    saved = rm.snapshots.c
    with engine.begin() as c:
        control = rm.state(c)
        for scope in (0, project):
            point = (saved.tenant_id == control['tenant_id']) & (saved.scope_type == 'ui/operations') & (saved.scope_id == scope)
            payload = json.loads(c.scalar(select(saved.payload_json).where(point)))
            payload['tasks'].update(READY=0, RUNNING=0)
            c.execute(update(rm.snapshots).where(point).values(payload_json=rm.dumps(payload)))
    assert not panels.configure_reader(engine, 'operations', project)['matches']
    with engine.begin() as c:
        for expected in (1, 1, 0):
            assert panels.enqueue_missing_task_contract(c, control, control['version']+1) == expected
    settle(engine)
    for scope in (0, project):
        assert panels.configure_reader(engine, 'operations', scope)['matches']
    with engine.begin() as c:
        assert panels.enqueue_missing_task_contract(c, rm.state(c), control['version']+2) == 0
        assert not c.scalar(select(rm.routes.c.enabled).where(rm.routes.c.enabled.is_(True)))


def test_operations_promotion_releases_all_locks_before_wait(pipeline_postgres, monkeypatch):
    from app import console_read_admission as admission
    from types import SimpleNamespace
    engine, _, project, _ = pipeline_postgres
    reasons, waits = [], []
    with engine.connect() as blocker:
        assert admission.try_admit(blocker, 'operations', project)
        def release(delay):
            waits.append(delay)
            blocker.rollback()
            with engine.begin() as probe:
                assert not rm.route_enabled(probe, 'operations', project)
                assert admission.try_admit(probe, 'operations', project)
                assert rm._lock(probe)
            if len(waits) == 1:
                assert rm._lock(blocker)
        monkeypatch.setattr(panels, 'time', SimpleNamespace(monotonic=lambda: sum(waits), sleep=release))
        result = panels.configure_reader(engine, 'operations', project, promote=True,
            wait_seconds=5, on_wait=reasons.append)
    assert result['promoted'] and result['matches']
    assert len(reasons) == len(waits) == 2
    assert 'vaga' in reasons[0] and 'consolidador' in reasons[1]
    with engine.connect() as c:
        assert rm.route_enabled(c, 'operations', project)
        assert not rm.route_enabled(c, 'operations', 0)


def test_operations_promotion_wait_does_not_bypass_pending_or_mismatch(fixture, monkeypatch):
    from types import SimpleNamespace
    engine, _, project, _ = fixture
    with engine.begin() as c:
        tenant = rm.state(c)['tenant_id']
        c.execute(rm.changes.insert().values(tenant_id=tenant, entity_type='runtime_settings',
            entity_id=1, bootstrap=False, queued_at=rm.now(), changed_at=rm.now()))
    waits, reasons = [], []
    monkeypatch.setattr(panels, 'time', SimpleNamespace(monotonic=lambda: sum(waits), sleep=waits.append))
    with pytest.raises(rm.ProjectionUnavailable, match='pendentes'):
        panels.configure_reader(engine, 'operations', project, promote=True, wait_seconds=2, on_wait=reasons.append)
    assert sum(waits) == 2 and len(reasons) == 1
    with engine.begin() as c:
        assert not rm.route_enabled(c, 'operations', project)
        c.execute(delete(rm.changes))
        saved = rm.snapshots.c
        key = (saved.scope_type == 'ui/operations') & (saved.scope_id == project)
        payload = json.loads(c.scalar(select(saved.payload_json).where(key)))
        payload['objects'] += 1
        c.execute(update(rm.snapshots).where(key).values(payload_json=rm.dumps(payload)))
    with pytest.raises(rm.ProjectionUnavailable, match='Divergência'):
        panels.configure_reader(engine, 'operations', project, promote=True, wait_seconds=2)
    assert sum(waits) == 2
    with engine.connect() as c:
        assert not rm.route_enabled(c, 'operations', project)


@pytest.mark.parametrize('family, scope, default', [('operations', 1, 30), ('transfer-queue', 0, 0)])
def test_panel_wait_cli(monkeypatch, capsys, family, scope, default):
    import runpy
    import sys
    cli = runpy.run_path('scripts/console-read-models.py')['main']
    seen = []
    def compare(engine, family, scope, **kwargs):
        seen.append((family, scope, kwargs['wait_seconds']))
        if kwargs['wait_seconds']:
            kwargs['on_wait']('Aguarde uma vaga.')
        return dict(family=family, scope_id=scope, version=1, matches=True,
                    promoted=kwargs['promote'], monitor_waves_checked=0)
    monkeypatch.setattr(panels, 'configure_reader', compare)
    for action, extra in [('validate-panel', []), ('validate-panel', ['--wait-seconds','0']),
                          ('validate-panel', ['--wait-seconds','121']), ('promote-panel', ['--wait-seconds','5']),
                          ('promote-panel', []), ('demote-panel', ['--wait-seconds','5'])]:
        monkeypatch.setattr(sys, 'argv', ['console-read-models.py', action, '--panel',family,
            '--scope-id',str(scope),'--confirm', *extra])
        if action == 'demote-panel' or '121' in extra:
            with pytest.raises(SystemExit):
                cli()
        else:
            assert cli() == 0
            output = capsys.readouterr()
            assert json.loads(output.out)['promoted'] == (action == 'promote-panel')
            assert ('Aguarde uma vaga.' in output.err) == bool(seen[-1][2])
    assert seen == [(family, scope, n) for n in (default, 0, 5, 0)]


@pytest.mark.parametrize('family', panels.GLOBAL_OPERATIONAL_PANELS)
def test_operational_validation_exit_status_matches_receipt(monkeypatch, capsys, family):
    import runpy
    import sys
    cli = runpy.run_path('scripts/console-read-models.py')['main']
    scope = 0 if family == 'observability' else 7
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', 'validate-panel',
                        '--panel', family, '--scope-id', str(scope), '--confirm'])
    receipt = dict(family=family, scope_id=scope, version=123, matches=True, promoted=False)
    if family == 'transfer-queue':
        receipt['monitor_waves_checked'] = 0
    seen = []

    def check(engine, name, identity, **options):
        seen.append((name, identity, options['promote'], options['demote']))
        return result

    monkeypatch.setattr(panels, 'configure_reader', check)
    cases = [({}, 0), ({'matches': False}, 3), ({'matches': 1}, 3), ({'scope_id': 99}, 3),
             ({'family': 'wrong'}, 3), ({'version': None}, 3), ({'promoted': True}, 3)]
    if family == 'transfer-queue':
        cases.extend([({'monitor_waves_checked': count}, 3) for count in (None, False, -1)])
    for fields, expected in cases:
        result = {**receipt, **fields}
        assert cli() == expected
        output = capsys.readouterr()
        assert json.loads(output.out) == result
        assert ('Do not promote' in output.err) == bool(expected)
    assert seen == [(family, scope, False, False)] * len(cases)


@pytest.mark.parametrize('family', ['operations', 'transfer-queue'])
def test_panel_wait_exhausted(monkeypatch, family):
    from types import SimpleNamespace
    waits = []
    def busy(*args, **kwargs):
        raise panels._ComparisonBusy('pending')
    monkeypatch.setattr(panels, '_configure_once', busy)
    monkeypatch.setattr(panels, 'time', SimpleNamespace(monotonic=lambda: sum(waits), sleep=waits.append))
    with pytest.raises(rm.ProjectionUnavailable, match='pending'):
        panels.configure_reader(None, family, 0, wait_seconds=5)
    assert waits == [2, 2]


def test_reserved_cost_turn_never_runs_automatic_panel_repair(fixture, monkeypatch):
    engine, _, _, _ = fixture
    monkeypatch.setattr(rm.cost_publications, 'select_job', lambda *_: None)
    def unexpected(*_args):
        raise AssertionError('Panel repair must not consume a reserved cost turn')
    monkeypatch.setattr(panels, '_idle_repair', unexpected)
    with engine.begin() as connection:
        assert panels.tick(connection, rm.state(connection), 7, preferred_family='wave-cost') == 0


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_direct_wave_and_run_invalidation_enqueues_only_owned_points(request, backend, monkeypatch):
    engine, factory, _, source = request.getfixturevalue(backend)
    with factory.begin() as session:
        run = main.DynamicPipelineRun(source_id=source, status='IN_PROGRESS')
        session.add(run); session.flush()
        wave = main.Wave(source_id=source, pipeline_run_id=run.id, name='direct-invalidation',
                         planner_mode='DYNAMIC', max_bytes=100, restore_days=4, restore_tier='BULK')
        other = main.Source(name='outside-cohort', s3_bucket='outside-cohort', aws_region='sa-east-1',
                            destination_bucket='oci-dest', status='DISCOVERED')
        session.add_all([wave, other]); session.flush()
        other_run = main.DynamicPipelineRun(source_id=other.id, status='IN_PROGRESS')
        session.add(other_run); session.flush()
        other_wave = main.Wave(source_id=other.id, pipeline_run_id=other_run.id, name='outside-cohort',
                               planner_mode='DYNAMIC', max_bytes=100, restore_days=4, restore_tier='BULK')
        session.add(other_wave); session.flush()
        wave_id, run_id, outside_wave, outside_run = wave.id, run.id, other_wave.id, other_run.id
    settle(engine)
    with engine.begin() as connection:
        control = rm.state(connection)
        connection.execute(delete(facts.panel_jobs))
        panels.publish(connection, control, {('wave', wave_id)}, control['version'] + 1)
        queued = set(connection.execute(select(facts.panel_jobs.c.family, facts.panel_jobs.c.scope_id).where(
            facts.panel_jobs.c.tenant_id==control['tenant_id'])).all())
        assert queued == {(name, wave_id) for name in (
            'source-report-wave', 'restore-monitor-wave', 'pipeline-wave', 'flight-board-wave')} | {('pipeline-run', run_id)}
        connection.execute(delete(facts.panel_jobs))
        panels.publish(connection, control, {('pipeline-run', run_id)}, control['version'] + 2)
        assert set(connection.execute(select(facts.panel_jobs.c.family, facts.panel_jobs.c.scope_id).where(
            facts.panel_jobs.c.tenant_id==control['tenant_id'])).all()) == {('pipeline-run', run_id)}
        connection.execute(delete(facts.panel_jobs))
        monkeypatch.setattr(rm.scopes, 'configuration', lambda *_: {'source_ids': {source}})
        panels.publish(connection, control, {('wave', wave_id), ('wave', outside_wave),
            ('pipeline-run', outside_run)}, control['version'] + 3)
        queued = set(connection.execute(select(facts.panel_jobs.c.family, facts.panel_jobs.c.scope_id).where(
            facts.panel_jobs.c.tenant_id==control['tenant_id'])).all())
        assert queued == {(name, wave_id) for name in (
            'source-report-wave', 'restore-monitor-wave', 'pipeline-wave', 'flight-board-wave')} | {('pipeline-run', run_id)}


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_timeline_checkpoint_keeps_newer_request(request, backend, monkeypatch):
    engine, *_ = request.getfixturevalue(backend)
    settle(engine)
    jobs = facts.panel_jobs
    with engine.begin() as connection:
        control = rm.state(connection)
        connection.execute(delete(jobs))
    # The synthetic advance does not produce a lane checkpoint to inspect.
    monkeypatch.setattr(rm.flight_lane_builds, 'waiting', lambda *_: False)
    families = [(module, module.FAMILY) for module in (
        rm.flight_lane_builds, rm.flight_source_capacity, rm.flight_capacity_inputs, rm.flight_idle_builds)]
    families.extend((rm.flight_board_inputs, fields[2]) for fields in rm.flight_board_inputs.REPLAYS.values())
    stamp = rm.now() - timedelta(minutes=1)
    version = control['version'] + 1
    for module, family in families:
        for done in (True, False):
            with engine.begin() as connection:
                connection.execute(jobs.insert().values(tenant_id=control['tenant_id'], family=family,
                    scope_id=0, queued_at=stamp, due_at=stamp, attempts=0, requested_version=version))

            def advance(connection, current, limit, **kwargs):
                assert limit == 3
                newer = update(jobs).where(jobs.c.tenant_id == current['tenant_id'],
                    jobs.c.family == family, jobs.c.scope_id == 0).values(requested_version=version+1)
                if backend == 'pipeline_postgres':
                    with engine.begin() as other:
                        other.execute(text("SET LOCAL lock_timeout = '1s'"))
                        other.execute(newer)
                else:
                    connection.execute(newer)
                return 2, done

            monkeypatch.setattr(module, 'advance', advance)
            with engine.begin() as connection:
                assert panels.tick(connection, control, 1, max_units=3) == 2
                job = connection.execute(select(jobs)).mappings().one()
                assert job['requested_version'] == version+1
                assert facts.timestamp(job['queued_at']) == stamp
                assert facts.timestamp(job['due_at']) == stamp
            monkeypatch.setattr(module, 'advance', lambda *args, **kwargs: (1, True))
            with engine.begin() as connection:
                assert panels.tick(connection, control, 1) == 1
                assert connection.execute(select(jobs)).first() is None


@pytest.mark.parametrize('backend,outcome', [
    ('fixture', 'success'), ('pipeline_postgres', 'success'), ('pipeline_postgres', 'error'),
])
def test_panel_preparation_preserves_invalidation_arriving_during_build(request, backend, outcome, monkeypatch):
    engine, _, _, source = request.getfixturevalue(backend)
    settle(engine)
    with engine.begin() as connection:
        control = rm.state(connection)
        connection.execute(delete(facts.panel_jobs))
        panels.publish(connection, control, {('source', source)}, control['version'] + 1,
                       families={'source-summary'})
        prior = connection.scalar(select(rm.snapshots.c.payload_json).where(
            rm.snapshots.c.tenant_id == control['tenant_id'],
            rm.snapshots.c.scope_type == 'ui/source-summary', rm.snapshots.c.scope_id == source,
        ))
    newer = control['version'] + 2

    def build(view, family, identity):
        assert (family, identity) == ('source-summary', source)
        # PostgreSQL exercises an independent committed transaction while the
        # original preparation is open; SQLite uses the current transaction.
        statement = update(facts.panel_jobs).where(
            facts.panel_jobs.c.tenant_id == control['tenant_id'],
            facts.panel_jobs.c.family == family, facts.panel_jobs.c.scope_id == identity,
        ).values(requested_version=newer)
        if backend == 'pipeline_postgres':
            with engine.begin() as other:
                other.execute(statement)
        else:
            view.connection().execute(statement)
        if outcome == 'error':
            raise RuntimeError('old preparation failed')
        return {'version': 'old'}

    monkeypatch.setattr(panels, 'build_payload', build)
    with engine.begin() as connection:
        assert panels.tick(connection, rm.state(connection), control['version'] + 1) == 1
        job = connection.execute(select(facts.panel_jobs).where(
            facts.panel_jobs.c.tenant_id == control['tenant_id'],
            facts.panel_jobs.c.family == 'source-summary', facts.panel_jobs.c.scope_id == source,
        )).mappings().one()
        assert job['requested_version'] == newer
        assert job['attempts'] == 0 and job['error_code'] is None
        assert connection.scalar(select(rm.snapshots.c.payload_json).where(
            rm.snapshots.c.tenant_id == control['tenant_id'],
            rm.snapshots.c.scope_type == 'ui/source-summary', rm.snapshots.c.scope_id == source,
        )) == prior

    monkeypatch.setattr(panels, 'build_payload', lambda *_: {'version': 'new'})
    with engine.begin() as connection:
        assert panels.tick(connection, rm.state(connection), newer) == 1
        assert connection.execute(select(facts.panel_jobs.c.scope_id).where(
            facts.panel_jobs.c.tenant_id == control['tenant_id'],
            facts.panel_jobs.c.family == 'source-summary', facts.panel_jobs.c.scope_id == source,
        )).first() is None
        raw = connection.scalar(select(rm.snapshots.c.payload_json).where(
            rm.snapshots.c.tenant_id == control['tenant_id'],
            rm.snapshots.c.scope_type == 'ui/source-summary', rm.snapshots.c.scope_id == source,
        ))
        assert json.loads(raw)['version'] == 'new'


def test_panel_publication_fences_concurrent_invalidation_until_commit(pipeline_postgres, monkeypatch):
    engine, _, _, source = pipeline_postgres
    settle(engine)
    with engine.begin() as connection:
        control = rm.state(connection)
        connection.execute(delete(facts.panel_jobs))
        panels.publish(connection, control, {('source', source)}, control['version'] + 1,
                       families={'source-summary'})
    original_store = rm._store
    checked = []

    def store(connection, *args, **kwargs):
        # Only the publication lock is held; writers to this job must wait,
        # not slip between the version check and acknowledgement.
        with pytest.raises(DBAPIError) as blocked:
            with engine.begin() as other:
                other.execute(text("SET LOCAL lock_timeout = '100ms'"))
                other.execute(update(facts.panel_jobs).where(
                    facts.panel_jobs.c.tenant_id == control['tenant_id'],
                    facts.panel_jobs.c.family == 'source-summary', facts.panel_jobs.c.scope_id == source,
                ).values(requested_version=control['version'] + 2))
        assert blocked.value.orig.sqlstate == '55P03'
        checked.append(True)
        return original_store(connection, *args, **kwargs)

    monkeypatch.setattr(panels, 'build_payload', lambda *_: {'version': 'old'})
    monkeypatch.setattr(rm, '_store', store)
    with engine.begin() as connection:
        assert panels.tick(connection, rm.state(connection), control['version'] + 1) == 1
    assert checked == [True]
    with engine.begin() as connection:
        panels.publish(connection, rm.state(connection), {('source', source)}, control['version'] + 2,
                       families={'source-summary'})
        assert connection.scalar(select(facts.panel_jobs.c.requested_version).where(
            facts.panel_jobs.c.tenant_id == control['tenant_id'],
            facts.panel_jobs.c.family == 'source-summary', facts.panel_jobs.c.scope_id == source,
        )) == control['version'] + 2


def test_navigation_panels_equal_legacy_full_contracts(fixture, monkeypatch):
    engine, factory, project, source = fixture
    fixed = rm.now()
    monkeypatch.setattr(main, "utcnow", lambda: fixed)
    with factory() as session:
        main._calculate_source_summary(source, session)
    settle(engine)
    with factory() as session:
        expected = {
            key: jsonable_encoder(value) for key, value in calls(session, project, source).items()}
    settle(engine)  # legacy summary may initialize its pre-existing cache
    with engine.connect() as connection:
        assert list(connection.execute(select(facts.panel_jobs))) == []
        for (family, identity), payload in expected.items():
            actual = rm.published_payload(connection, "ui/" + family, identity)
            actual.pop("read_model")
            assert_contract(actual, payload, family)


def test_project_selector_includes_new_metadata_before_catalog_publication(fixture):
    engine, factory, _, _ = fixture
    panels.configure_reader(engine, "projects", 0, promote=True)
    with factory() as session:
        project = main.MigrationProject(name="Just created")
        session.add(project); session.commit(); identity = project.id
    statements = []
    def capture(_c, _cur, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            assert identity in [row["id"] for row in main.list_migration_projects(True, session)]
            # Only the full summary waits for a background publication.
            assert identity not in [row["id"] for row in main.list_migration_projects(False, session)]
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in sql for sql in statements for marker in (
        "from objects", "from transfer_queue_items", "count(", "sum("))


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_project_wave_pages_bound_reads_and_keep_filter_catalog(request, backend, monkeypatch):
    engine, factory, project, source = request.getfixturevalue(backend)
    with factory.begin() as session:
        other=main.Source(name='zzz',s3_bucket='other',aws_region='us-east-1',
            destination_bucket='other',migration_project_id=project,status='DISCOVERED')
        session.add(other);session.flush()
        last=other.id
        session.add_all(main.Wave(source_id=last if i==1 else source, name=f'wave-{i}',
            max_bytes=1,restore_days=3,restore_tier='BULK',status='RESTORED') for i in range(1,103))
    with factory() as session:
        ids=list(session.scalars(select(main.Wave.id).where(main.Wave.source_id==source).order_by(main.Wave.id)))
    with engine.begin() as connection:
        current=rm.state(connection)
        connection.execute(update(rm.control).values(baseline_complete=True))
        rm._upsert(connection,rm.routes,dict(tenant_id=rm.route_owner(current),route='waves',scope_id=source,
            enabled=True,verified_version=current['version'],verified_at=rm.now()),
            ('tenant_id','route','scope_id'),('enabled','verified_version','verified_at'))
        rm._store(connection,current,'ui/waves',source,current['version'],
                  {'items':[dict(id=i,objects=i,bytes=10) for i in ids]})
    statements=[]
    def capture(_conn,_cursor,sql,*_args):
        statements.append(sql.lower())
    with factory() as session:
        if backend=='pipeline_postgres':session.execute(text('SET TRANSACTION READ ONLY'))
        def read(**params):
            return main.list_project_waves(project,session=session,operational=True,managed_read=True,**params)
        event.listen(session.connection(),'before_cursor_execute',capture)
        first=read(limit=100)
        assert [w['objects'] for w in first['waves']]==ids[:100]
        assert not any('from objects' in sql for sql in statements)
        bodies=[sql for sql in statements if 'console_read_snapshots.payload_json' in sql]
        assert len(bodies)==1 and 'substr(' in bodies[0]
        assert first['next_page']==dict(after_source=source,after_id=ids[99])
        second=read(limit=100,**first['next_page'])
        assert [w['source_id'] for w in second['waves']]==[source,last]
        assert second['next_page'] is None and second['waves'][1]['objects'] is None
        edge=read(limit=1,**first['next_page'])
        assert read(limit=1,**edge['next_page'])['waves']==second['waves'][1:]
        filtered=read(limit=1,source_id=last)
        assert filtered['sources']==first['sources'] and filtered['next_page'] is None
        for args,status in [({'limit':101},422),({'limit':1,'after_id':2},422),
                            ({'limit':1,'source_id':last,**first['next_page']},409)]:
            with pytest.raises(HTTPException) as error:read(**args)
            assert error.value.status_code==status
        def changed(*args,**kwargs):
            raise HTTPException(409,headers={'X-Raijin-Error-Code':'WAVE_PUBLICATION_CHANGED'})
        monkeypatch.setattr(panels,'read',changed)
        assert read(limit=1).status_code==202


def test_operational_project_waves_report_unavailable_without_implying_preparation(fixture):
    engine, factory, project, source = fixture
    with factory() as session:
        session.add(main.Wave(source_id=source, name='sem cobertura', max_bytes=10000,
            restore_days=3, restore_tier='BULK', status='RESTORE_SCHEDULED'))
        session.commit()
        result=main.list_project_waves(project, operational=True, session=session)
    assert result['statistics_preparing_sources'] == []
    assert result['statistics_unavailable_sources'] == [source]
    assert result['waves'][0]['objects'] is None


@pytest.mark.parametrize('status,published,expected,copying', [
    ('PAUSED','TRANSFERRING','PAUSED',False),
    ('FAILED','TRANSFERRING','FAILED',False),
    ('TRANSFERRED','TRANSFERRING','TRANSFERRED',False),
    ('RESTORING','RESTORING','RESTORING',True),
    ('PAUSED','SUPERSEDED','SUPERSEDED',False),
])
def test_project_wave_stopped_head_beats_publication(fixture,monkeypatch,status,published,expected,copying):
    _engine, factory, project, source = fixture
    with factory() as session:
        wave=main.Wave(source_id=source, name='onda', max_bytes=10000,
            restore_days=3, restore_tier='BULK', status=status)
        session.add(wave);session.commit();identity=wave.id
        item=dict(id=identity,status=published,objects=4,bytes=100,is_transferring=True,can_delete=True)
        monkeypatch.setattr(panels,'read',lambda *_args,**_kwargs: {
            'items':[item], 'read_model':{'availability':'STALE'}})
        for limit in (100,None):
            page=main.list_project_waves(project,operational=True,session=session,limit=limit)
            row=page['waves'][0]
            assert (row['status'],row['is_transferring'])==(expected,copying)
            assert (row['objects'],row['bytes'])==(4,100)
            assert page['statistics_stale_sources']==[source]
            if not copying:
                assert row['can_delete'] is False
            assert item['is_transferring'] is True


def test_operational_project_waves_identify_stale_publications(fixture, monkeypatch):
    _engine, factory, project, source = fixture
    with factory() as session:
        wave=main.Wave(source_id=source, name='onda', max_bytes=10000,
            restore_days=3, restore_tier='BULK', status='RESTORE_SCHEDULED')
        session.add(wave);session.commit();identity=wave.id
        monkeypatch.setattr(panels,'read',lambda *_args,**_kwargs: {
            'items':[{'id':identity,'objects':4,'bytes':100}], 'read_model':{'availability':'STALE'}})
        result=main.list_project_waves(project,operational=True,session=session)
    assert result['statistics_stale_sources'] == [source]
    assert result['waves'][0]['objects'] == 4


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_managed_light_summary_waits_for_real_bootstrap_then_returns_publication(backend, request, monkeypatch):
    from sqlalchemy import update
    from app import console_read_facts as facts
    engine, factory, _project, source = request.getfixturevalue('fixture' if backend == 'sqlite' else 'pipeline_postgres')
    settle(engine)
    with engine.begin() as connection:
        tenant = rm.state(connection)['tenant_id']
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id == tenant,
            rm.snapshots.c.scope_type == 'ui/source-summary-light', rm.snapshots.c.scope_id == source))
        connection.execute(delete(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id == tenant,
            facts.panel_jobs.c.family == 'source-summary-light', facts.panel_jobs.c.scope_id == source))
        connection.execute(update(facts.panel_bootstrap).where(facts.panel_bootstrap.c.tenant_id == tenant)
            .values(source_cursor=source-1, sources_done=False))
    monkeypatch.setattr(main.console_read_admission, 'try_admit',
        lambda *_args: pytest.fail('A pending light publication must not start the legacy fallback'))
    with factory() as session:
        waiting = main.source_summary(source, session=session, operational=True, managed_read=True)
        assert waiting.status_code == 202
    settle(engine)
    with factory() as session:
        result = main.source_summary(source, session=session, operational=True, managed_read=True)
        assert result['source_id'] == source
        assert result['read_model']['availability'] in {'AVAILABLE', 'STALE'}


def test_operational_project_waves_use_ready_source_snapshots_and_unknown_new_heads(fixture,monkeypatch):
    engine, factory, project, source = fixture
    with factory() as session:
        wave = main.Wave(source_id=source, name="published", max_bytes=10000,
            restore_days=3, restore_tier="BULK", status="TRANSFERRING")
        session.add(wave); session.flush(); wave_id = wave.id
        for obj in session.scalars(select(main.ObjectRecord).where(main.ObjectRecord.source_id == source)):
            obj.wave_id = wave.id
        session.commit()
    settle(engine)
    panels.configure_reader(engine, "waves", source, promote=True)
    monkeypatch.setattr(main.console_read_admission, '_durable_preparation_pending', lambda *_args: True)
    with factory() as session:
        wave = main.Wave(source_id=source, name="not published yet", max_bytes=10000,
            restore_days=3, restore_tier="BULK", status="RESTORE_SCHEDULED")
        session.add(wave); session.commit(); new_id = wave.id
    statements = []
    def capture(_c, _cur, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            result = main.list_project_waves(project, operational=True, session=session)
        rows = {row["id"]: row for row in result["waves"]}
        assert rows[wave_id]["objects"] == 3 and rows[wave_id]["bytes"] == 2000
        assert rows[new_id]["objects"] is None and rows[new_id]["bytes"] is None
        assert result["statistics_preparing_sources"] == [source]
        monkeypatch.setattr(main.console_read_admission, '_durable_preparation_pending', lambda *_args: False)
        with factory() as session:
            unavailable=main.list_project_waves(project, operational=True, session=session)
        assert unavailable['statistics_preparing_sources'] == []
        assert unavailable['statistics_unavailable_sources'] == [source]
        monkeypatch.setattr(main.console_read_admission, '_durable_preparation_pending', lambda *_args: True)
        with engine.begin() as connection:
            connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == "ui/waves"))
        with factory() as session:
            result = main.list_project_waves(project, operational=True, session=session)
        assert len(result["waves"]) == 2 and all(row["objects"] is None for row in result["waves"])
        assert result["statistics_preparing_sources"] == [source]
        def corrupt(*_args,**_kwargs):raise HTTPException(503,detail='publicação incompatível')
        monkeypatch.setattr(panels,'read',corrupt)
        with factory() as session, pytest.raises(HTTPException) as failure:
            main.list_project_waves(project,operational=True,session=session)
        assert failure.value.status_code==503 and failure.value.detail=='publicação incompatível'
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in sql for sql in statements for marker in (
        "from objects", "from transfer_queue_items", "count(", "sum("))


def test_discovery_queue_preserves_checkpoints_focus_and_bounded_history(fixture, monkeypatch):
    engine, factory, project, source = fixture
    fixed = rm.now()
    monkeypatch.setattr(main, "utcnow", lambda: fixed)
    with factory() as session:
        session.add_all([main.DiscoveryJob(source_id=source, state="FAILED", attempts=1,
            error="historical", created_at=fixed-timedelta(hours=2)) for _ in range(25)])
        session.flush()
        historical_id = session.scalar(select(main.DiscoveryJob.id).order_by(main.DiscoveryJob.id))
        active = main.DiscoveryJob(source_id=source, state="RUNNING", attempts=1,
            mode="INTELLIGENT_TIERING_ARCHIVE_PROBE", processing_started_at=fixed-timedelta(seconds=10),
            checkpoint_recorded_at=fixed, checkpoint_objects_observed=10,
            checkpoint_target_objects=100, checkpoint_pages_completed=2, checkpoint_bytes_observed=500)
        session.add(active); session.commit()
        active_id = active.id
        expected = jsonable_encoder(main.discovery_queue(project_id=project, session=session))
    settle(engine)
    with engine.connect() as connection:
        projected = rm.published_payload(connection, "ui/discovery-queue", project)
    assert_contract(projected["items"], expected)
    assert expected[0]["estimated_seconds_remaining"] == 90
    assert len(expected[0]["history"]) == 20
    panels.configure_reader(engine, "discovery-queue", project, promote=True)
    queries = []
    def capture(_c, _cur, statement, *_args):
        queries.append(" ".join(statement.lower().split()))
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            assert main.discovery_queue(project_id=project, session=session)[0]["id"] == active_id
            focused = main.discovery_queue(project_id=project, focus_job_id=historical_id, session=session)
            assert focused[0]["id"] == historical_id
            assert len(focused[0]["history"]) == 20
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any("count(" in sql or "sum(" in sql or "max(" in sql for sql in queries)
    assert all(" limit " in sql or "discovery_jobs.id =" in sql for sql in queries if "from discovery_jobs" in sql)


def test_discovery_queue_focus_cannot_escape_project(fixture):
    engine, factory, project, source = fixture
    with factory() as session:
        foreign = main.MigrationProject(name="another project")
        session.add(foreign); session.flush()
        foreign_source = main.Source(name="foreign", s3_bucket="foreign", aws_region="us-east-1",
            destination_bucket="foreign", migration_project_id=foreign.id)
        session.add(foreign_source); session.flush()
        job = main.DiscoveryJob(source_id=foreign_source.id, state="RUNNING")
        session.add(job); session.commit(); job_id = job.id
    settle(engine)
    panels.configure_reader(engine, "discovery-queue", project, promote=True)
    with factory() as session:
        assert main.discovery_queue(project_id=project, focus_job_id=job_id, session=session) == []


def test_source_report_uses_payload_intervals_and_compensates_changes(fixture, monkeypatch):
    engine, factory, project, source = fixture
    fixed = rm.now()
    monkeypatch.setattr(main, "utcnow", lambda: fixed)
    at = fixed - timedelta(hours=2)
    with factory() as session:
        wave = main.Wave(source_id=source, name="report-wave", max_bytes=10000,
            restore_days=3, restore_tier="BULK", status="TRANSFERRING")
        session.add(wave); session.flush(); wave_id = wave.id
        obj = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == "copied"))
        obj.wave_id = wave.id
        obj.restore_requested_at = at
        obj.restored_at = at + timedelta(seconds=5)
        obj.restore_expires_at = fixed + timedelta(days=2)
        item = main.TransferQueueItem(source_id=source, wave_id=wave.id, object_id=obj.id,
            size_bytes=obj.size_bytes, state="SUCCEEDED")
        session.add(item); session.flush()
        segment = main.TransferLaneSegment(source_id=source, wave_id=wave.id, queue_item_id=item.id,
            started_at=at, completed_at=at+timedelta(seconds=20), bytes_transferred=1000)
        empty = main.TransferLaneSegment(source_id=source, wave_id=wave.id, queue_item_id=item.id,
            started_at=at-timedelta(days=1), completed_at=at+timedelta(days=1), bytes_transferred=0)
        session.add_all([segment, empty]); session.commit(); segment_id = segment.id
        expected = jsonable_encoder(main.source_report(source, session))
        async def csv_content(response):
            return "".join([chunk.decode() if isinstance(chunk, bytes) else chunk async for chunk in response.body_iterator])
        expected_csv = asyncio.run(csv_content(main.source_report_csv(source, session)))
    settle(engine)
    with engine.connect() as connection:
        payload = rm.published_payload(connection, "ui/source-report", source)
        row = rm.published_payload(connection, 'ui/source-report-wave', wave.id)['wave']
    assert payload['source'] == expected['source'] and 'waves' not in payload
    assert_contract(row, expected['waves'][0])
    assert row['transfer_calendar_elapsed_seconds'] == 20
    panels.configure_reader(engine, "source-report", source, promote=True)
    queries = []
    def capture(_c, _cur, sql, *_args):
        queries.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            assert main.source_report(source, session)["waves"][0]["objects"] == 1
            download = main.source_report_csv(source, session)
            assert download.status_code == 303
            assert download.headers['location'] == f'/?export=source-report&scope_id={source}'
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in sql for sql in queries for marker in (
        "from objects", "from transfer_queue_items", "from transfer_lane_segments", "count(", "sum("))
    # The explicitly admitted internal reference may still exercise the
    # canonical native CSV bytes; it is not a public request fallback.
    with factory() as session:
        session.info['console_projection_validation'] = True
        assert asyncio.run(csv_content(main.source_report_csv(source, session))) == expected_csv
    with engine.begin() as connection:
        connection.execute(text("UPDATE transfer_lane_segments SET bytes_transferred=0 WHERE id=:id"), {"id": segment_id})
    settle(engine)
    with engine.connect() as connection:
        assert rm.published_payload(connection, 'ui/source-report-wave', wave.id)['wave']['transfer_calendar_elapsed_seconds'] is None


def test_expanding_capture_registers_resume_checkpoints_without_backfill(fixture):
    engine, _, _, _ = fixture
    with engine.begin() as connection:
        tenant = rm.state(connection)["tenant_id"]
        connection.execute(delete(rm.bootstrap).where(rm.bootstrap.c.entity_type == "transfer_lane_segments"))
        connection.execute(delete(facts.checkpoint).where(facts.checkpoint.c.entity_type == "transfer_lane_segments"))
        assert connection.execute(select(facts.panel_bootstrap)).first() is not None
        rm.install(connection, entities=rm.REPORT_CAPTURE_TABLES)
        checkpoint = connection.execute(select(rm.bootstrap).where(
            rm.bootstrap.c.entity_type == "transfer_lane_segments")).mappings().one()
        assert checkpoint["cursor_id"] == 0 and checkpoint["enumerated"] is False
        assert not facts.ready(connection, tenant)
        assert connection.execute(select(rm.changes)).first() is None
        assert connection.execute(select(facts.panel_bootstrap)).first() is None
        # Re-running DDL must not reset an advanced checkpoint.
        connection.execute(update(rm.bootstrap).where(rm.bootstrap.c.entity_type == "transfer_lane_segments").values(cursor_id=77))
        rm.install(connection, entities=rm.REPORT_CAPTURE_TABLES)
        assert connection.execute(select(rm.bootstrap.c.cursor_id).where(
            rm.bootstrap.c.entity_type == "transfer_lane_segments")).scalar_one() == 77
    settle(engine)


def test_http_read_observer_is_request_local_and_inherits_sync_thread_context(fixture):
    from contextvars import copy_context
    from concurrent.futures import ThreadPoolExecutor
    engine, factory, _, source = fixture
    panels.configure_reader(engine, "source-summary", source, promote=True)
    def capture_sync():
        panels.note_http_read({"version": 1, "availability": "AVAILABLE"})
    with panels.observe_http_reads() as outer:
        with ThreadPoolExecutor(max_workers=1) as pool:
            pool.submit(copy_context().run, capture_sync).result()
        assert outer == [{"version": 1, "availability": "AVAILABLE"}]
        with panels.observe_http_reads() as inner:
            capture_sync()
        assert len(inner) == 1 and len(outer) == 1
    capture_sync()
    assert len(outer) == 1


def test_http_metadata_headers_survive_worker_thread_and_do_not_leak():
    from types import SimpleNamespace
    from starlette.responses import Response
    request = SimpleNamespace(url=SimpleNamespace(path="/api/sources"))
    async def published(_request):
        await asyncio.to_thread(panels.note_http_read, {"version": 7, "availability": "AVAILABLE",
            "computed_at": "2026-12-02T10:00:00+00:00"})
        await asyncio.to_thread(panels.note_http_read, {"version": 8, "availability": "STALE",
            "reason_codes": ["PANEL_BUILD_ERROR", "PRIVATE_DIAGNOSTIC"],
            "computed_at": "2026-12-02T10:01:00+00:00"})
        return Response()
    response = asyncio.run(main.console_cache_guard(request, published))
    assert response.headers["X-Raijin-Read-State"] == "STALE"
    assert response.headers["X-Raijin-Read-Version"] == "7"
    assert response.headers["X-Raijin-Read-Error"] == "PANEL_BUILD_ERROR"
    assert response.headers["X-Raijin-Read-Computed-At"] == "2026-12-02T10:00:00+00:00"
    async def legacy(_request):
        return Response()
    headers = asyncio.run(main.console_cache_guard(request, legacy)).headers
    assert "X-Raijin-Read-State" not in headers and "X-Raijin-Read-Error" not in headers


def test_http_metadata_uses_actual_instants_and_iso_for_naive_utc_and_other_offsets():
    from types import SimpleNamespace
    from starlette.responses import Response
    request = SimpleNamespace(url=SimpleNamespace(path='/api/sources'))
    async def published(_request):
        panels.note_http_read(dict(version=7, availability='AVAILABLE', computed_at=datetime(2026, 12, 2, 10)))
        panels.note_http_read(dict(version=8, availability='AVAILABLE', computed_at='2026-12-02T08:00:00-03:00'))
        return Response()
    response = asyncio.run(main.console_cache_guard(request, published))
    assert response.headers['X-Raijin-Read-Computed-At'] == '2026-12-02T10:00:00+00:00'
    assert response.headers['X-Raijin-Read-State'] == 'AVAILABLE'
    assert response.headers['Cache-Control'] == 'no-store'


@pytest.mark.parametrize('unknown', [{}, {'computed_at': None}])
def test_http_metadata_without_time_is_stale_without_inventing_a_reference(unknown):
    from types import SimpleNamespace
    from starlette.responses import Response
    request = SimpleNamespace(url=SimpleNamespace(path='/api/sources'))
    async def published(_request):
        panels.note_http_read(dict(version=7, availability='AVAILABLE', **unknown))
        panels.note_http_read(dict(version=8, availability='AVAILABLE', computed_at='2026-12-02T10:00:00Z'))
        return Response()
    response = asyncio.run(main.console_cache_guard(request, published))
    assert 'X-Raijin-Read-Computed-At' not in response.headers
    assert 'X-Raijin-Read-Error' not in response.headers
    assert response.headers['X-Raijin-Read-State'] == 'STALE'
    assert response.headers['X-Raijin-Read-Version'] == '7'
    assert response.headers['Cache-Control'] == 'no-store'


@pytest.mark.parametrize('panel', ['operations','transfer-queue'])
def test_global_comparison_releases_root_but_promotion_requires_it(pipeline_postgres, monkeypatch, panel):
    from app import console_read_admission as admission, maintenance
    engine, *_ = pipeline_postgres
    with engine.begin() as c:
        maintenance.locked_control(c)
    original = panels.build_payload
    seen = []
    def reference(session, family, identity):
        assert session.scalar(text("SHOW transaction_read_only")) == 'on'
        assert session.scalar(text("SHOW transaction_isolation")) == 'repeatable read'
        with engine.begin() as other:
            assert rm._lock(other)
            assert not admission.try_admit(other, panel, 0)
        seen.append((family,identity))
        return original(session, family, identity)
    monkeypatch.setattr(panels,'build_payload',reference)
    result=panels.configure_reader(engine,panel,0)
    assert result['matches'] and not result['promoted']
    assert seen==[(panel,0)]
    with engine.begin() as other:
        assert not rm.route_enabled(other,panel,0)
        assert rm._lock(other)
        with pytest.raises(rm.ProjectionUnavailable,match='consolidador'):
            panels.configure_reader(engine,panel,0,promote=True)


def test_dashboard_retries_only_confirmed_concurrent_publications(pipeline_postgres, monkeypatch):
    from app import console_read_admission as admission
    engine, factory, _, _ = pipeline_postgres
    original = rm.state
    for family in panels.GLOBAL_OPERATIONAL_PANELS:
        assert panels.configure_reader(engine, family, 0, promote=True)['promoted']
        with engine.connect() as connection:
            before = original(connection)
        point = update(rm.snapshots).where(
            rm.snapshots.c.tenant_id == before['tenant_id'],
            rm.snapshots.c.scope_type == 'ui/' + family, rm.snapshots.c.scope_id == 0)
        version = before['version'] + 1
        with monkeypatch.context() as patch:
            def publish_after_control_read(connection):
                prior = original(connection)
                patch.setattr(rm, 'state', original)
                with engine.begin() as writer:
                    writer.execute(update(rm.control).where(rm.control.c.id == 1).values(version=version))
                    assert writer.execute(point.values(version=version)).rowcount == 1
                return prior
            patch.setattr(rm, 'state', publish_after_control_read)
            with factory() as session, panels.observe_http_reads() as reads:
                response = admission.read_projection(session, family, managed=True)
                assert getattr(response, 'status_code', None) == 202, family
                assert not reads
        with factory() as session:
            assert admission.read_projection(session, family, managed=True)['read_model']['version'] == version
        with engine.begin() as writer:
            writer.execute(point.values(version=version + 1))
        with factory() as session, pytest.raises(HTTPException) as error:
            admission.read_projection(session, family, managed=True)
        assert error.value.status_code == 503
        with engine.begin() as writer:
            writer.execute(point.values(version=version))


def test_dashboard_rejects_inflight_read_after_demotion_or_generation_switch(pipeline_postgres, monkeypatch):
    from app import console_read_admission as admission
    engine, factory, project, _ = pipeline_postgres
    original = rm.published_payload
    for family in panels.GLOBAL_OPERATIONAL_PANELS:
        assert panels.configure_reader(engine, family, 0, promote=True)['promoted']
        scope = 0 if family == 'observability' else project
        with monkeypatch.context() as patch:
            def rollback(*args, **kwargs):
                result = original(*args, **kwargs)
                assert not panels.configure_reader(engine, family, scope, demote=True)['enabled']
                return result
            patch.setattr(rm, 'published_payload', rollback)
            with factory() as session, panels.observe_http_reads() as reads:
                response = admission.read_projection(session, family, scope, managed=True)
                assert getattr(response, 'status_code', None) == 202, family
                assert not reads
        with factory() as session:
            assert admission.read_projection(session, family, scope, managed=True) is None
            if scope:
                assert panels.read(session, family, 0)['read_model']['availability'] == 'AVAILABLE'

    def switch(*args, **kwargs):
        result = original(*args, **kwargs)
        with engine.begin() as connection:
            connection.execute(update(rm.control).where(rm.control.c.id == 1).values(generation='replaced'))
        return result
    monkeypatch.setattr(rm, 'published_payload', switch)
    with factory() as session, pytest.raises(HTTPException) as error:
        panels.read(session, 'transfer-queue', 0)
    assert error.value.status_code == 409
    assert error.value.headers['X-Raijin-Error-Code'] == 'PANEL_PUBLICATION_CHANGED'
    with factory() as session, pytest.raises(HTTPException) as invalid:
        admission.read_projection(session, 'transfer-queue', 0, managed=True)
    assert invalid.value.status_code == 503  # The stored point itself is now incompatible.


def test_remaining_operational_comparisons_share_slots_and_preserve_scoped_rollback(pipeline_postgres, monkeypatch):
    from app import console_read_admission as admission
    engine, factory, project, _ = pipeline_postgres
    families = ('observability', 'discovery-queue', 'active-operations', 'deep-audits')
    original = panels.build_payload
    seen = []

    def reference(session, family, identity):
        assert session.scalar(text('SHOW transaction_read_only')) == 'on'
        assert session.scalar(text('SHOW transaction_isolation')) == 'repeatable read'
        with engine.begin() as other:
            assert rm._lock(other)
            assert not admission.try_admit(other, family, identity)
        seen.append((family, identity))
        return original(session, family, identity)

    for family in families:
        scopes = [0] if family == 'observability' else [0, project]
        for scope in scopes:
            with engine.begin() as busy:
                assert admission.try_admit(busy, family, scope)
                with pytest.raises(rm.ProjectionUnavailable, match='vaga'):
                    panels.configure_reader(engine, family, scope)
            with monkeypatch.context() as patch:
                patch.setattr(panels, 'build_payload', reference)
                result = panels.configure_reader(engine, family, scope)
                assert result['matches'] and not result['promoted']
                assert seen.pop() == (family, scope) and not seen
        with engine.begin() as owner:
            assert rm._lock(owner)
            with pytest.raises(rm.ProjectionUnavailable, match='consolidador'):
                panels.configure_reader(engine, family, 0, promote=True)
        with factory() as session:
            assert panels.read(session, family, 0) is None
        assert panels.configure_reader(engine, family, 0, promote=True)['promoted']
        with factory() as session:
            for scope in scopes:
                assert panels.read(session, family, scope) is not None
        if project in scopes:
            panels.configure_reader(engine, family, project, demote=True)
            with factory() as session:
                assert panels.read(session, family, project) is None
                assert panels.read(session, family, 0) is not None
        with engine.begin() as busy:
            assert admission.try_admit(busy, family, 0)
            assert not panels.configure_reader(engine, family, 0, demote=True)['enabled']
        with factory() as session:
            assert panels.read(session, family, 0) is None
            assert rm.published_payload(session.connection(), 'ui/'+family, 0)['read_model']


def test_wave_diagnostic_shares_slots_without_holding_root(pipeline_postgres, monkeypatch):
    from app import console_read_admission as admission
    engine, _, _, source = pipeline_postgres
    original = panels.build_payload
    scans = []

    def reference(session, family, identity):
        assert session.scalar(text("SHOW transaction_read_only")) == 'on'
        assert session.scalar(text("SHOW transaction_isolation")) == 'repeatable read'
        with engine.begin() as other:
            assert rm._lock(other)
            assert not admission.try_admit(other, 'waves', source)
        scans.append(identity)
        return original(session, family, identity)

    monkeypatch.setattr(panels, 'build_payload', reference)
    result = panels.configure_reader(engine, 'waves', source)
    assert result['matches'] and not result['promoted']
    with engine.begin() as other:
        assert not rm.route_enabled(other, 'waves', source)
        assert admission.try_admit(other, 'waves', source)
        for promote in (False, True):
            with pytest.raises(rm.ProjectionUnavailable, match='vaga'):
                panels.configure_reader(engine, 'waves', source, promote=promote)
    assert scans == [source]
    with engine.begin() as other:
        assert rm._lock(other)
        with pytest.raises(rm.ProjectionUnavailable, match='consolidador'):
            panels.configure_reader(engine, 'waves', source, promote=True)


def test_wave_promotion_requires_readable_offsets_before_inventory(fixture,monkeypatch):
    from app import console_wave_list_pages as pages
    engine, _, _, source = fixture
    payload = {'items':[{'id':i, 'name':f'wave-{i}'} for i in range(1,252)]}
    with engine.begin() as connection:
        current=rm.state(connection)
        rm._store(connection,current,'ui/waves',source,current['version'],payload)
        connection.execute(delete(rm.cells).where(
            rm.cells.c.scope_type==pages.SCOPE,rm.cells.c.scope_id==source,
            rm.cells.c.dimension==pages._key(200)))
    scans=[]
    def reference(*args):
        scans.append(True)
        return payload
    monkeypatch.setattr(panels,'build_payload',reference)
    with pytest.raises(rm.ProjectionUnavailable):
        panels.configure_reader(engine,'waves',source,promote=True)
    assert not scans
    with engine.begin() as connection:
        assert not rm.route_enabled(connection,'waves',source)
        rm._store(connection,current,'ui/waves',source,current['version'],payload)
    assert panels.configure_reader(engine,'waves',source,promote=True)['matches']
    assert scans==[True]


def test_wave_heads_advertise_published_mode_without_counting_the_inventory(fixture):
    from starlette.responses import Response
    engine, factory, _, source = fixture
    with factory() as session:
        response = Response()
        assert main.list_wave_heads(source, session, response=response) == []
        assert response.headers["X-Raijin-Waves-Read-Mode"] == "legacy"
    panels.configure_reader(engine, "waves", source, promote=True)
    queries = []
    def capture(_c, _cur, sql, *_args):
        queries.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            response = Response()
            assert main.list_wave_heads(source, session, response=response) == []
            assert response.headers["X-Raijin-Waves-Read-Mode"] == "published"
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in sql for sql in queries for marker in ("from objects", "from transfer_queue_items", "count(", "sum("))


def test_wave_and_navigation_preserve_restore_history_tasks_and_revisions(fixture, monkeypatch):
    engine, factory, project, source = fixture
    fixed = rm.now()
    monkeypatch.setattr(main, "utcnow", lambda: fixed)
    at = rm.now() - timedelta(hours=2)
    with factory() as session:
        wave = main.Wave(source_id=source, name="restore-wave", max_bytes=10**12,
            restore_days=3, restore_tier="BULK", status="RESTORING")
        session.add(wave); session.flush()
        wave_id = wave.id
        for obj in session.scalars(select(main.ObjectRecord).where(main.ObjectRecord.source_id == source)):
            obj.wave_id = wave_id
            if obj.object_key == "waiting":
                obj.restore_requested_at = at
                obj.restored_at = at + timedelta(minutes=20)
                obj.restore_expires_at = at + timedelta(days=3)
        session.add(main.Task(wave_id=wave_id, kind="POLL_RESTORE", attempts=1, state="READY"))
        session.add(main.ObjectRecord(source_id=source, wave_id=wave_id, object_key="historical",
            size_bytes=99, is_current_revision=False, state="VERIFIED", storage_class="STANDARD",
            delivery_integrity_status="OCI_ACCEPTED", transfer_started_at=at,
            transferred_at=at+timedelta(seconds=10)))
        session.add_all([main.DiscoveryChange(source_id=source, object_key="modified-low-id",
            detected_at=at+timedelta(minutes=10), change_type="MODIFIED"),
            main.DiscoveryChange(source_id=source, object_key="modified-high-id-older-time",
            detected_at=at, change_type="MODIFIED")])
        session.commit()
        main._calculate_source_summary(source, session)
    settle(engine)
    with factory() as session:
        expected = {key: jsonable_encoder(value) for key, value in calls(session, project, source).items()}
    with engine.connect() as connection:
        assert list(connection.execute(select(facts.panel_jobs))) == []
        for (family, identity), payload in expected.items():
            actual = rm.published_payload(connection, "ui/" + family, identity)
            actual.pop("read_model")
            assert_contract(actual, payload, family)
        assert facts.edge(connection, rm.state(connection)["tenant_id"], "discovery_changes",
            "source", source, "observed_at", last=True, pending=True) == at+timedelta(minutes=10)


def test_promoted_navigation_never_calculates_or_writes(fixture):
    engine, factory, project, source = fixture
    with engine.begin() as connection:
        control = rm.state(connection)
        for family in panels.FAMILIES:
            connection.execute(rm.routes.insert().values(tenant_id=control["tenant_id"], route=family,
                scope_id=0, enabled=True, verified_version=control["version"], verified_at=rm.now()))
    queries = []
    def capture(_c, _cursor, statement, *_args):
        queries.append(" ".join(statement.lower().split()))
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            assert main.list_sources(session, compact=False)[0]["id"] == source
            assert main.source_summary(source, session)["objects"] == 3
            assert main.list_migration_projects(False, session)[0]["id"] == project
            assert main.migration_project_report(project, session=session)["id"] == project
            assert main.list_waves(source, session) == []
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in sql for sql in queries for marker in (
        "from objects", "from tasks", "from discovery_changes", "from transfer_queue_items", "count(", "sum("))
    assert not any(sql.startswith(("insert", "update", "delete")) for sql in queries)


def test_missing_promoted_panel_is_not_a_zero_or_legacy_fallback(fixture):
    engine, factory, _, source = fixture
    with engine.begin() as connection:
        control = rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=control["tenant_id"], route="source-summary",
            scope_id=0, enabled=True, verified_version=control["version"], verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == "ui/source-summary"))
    with factory() as session, pytest.raises(HTTPException) as failure:
        main.source_summary(source, session)
    assert failure.value.status_code == 503


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_managed_wait_uses_existing_durable_panel_job_and_returns_published_result(request,backend):
    engine,factory,_,source=request.getfixturevalue(backend)
    with factory() as session:
        expected=session.query(main.ObjectRecord).filter(main.ObjectRecord.source_id==source).count()
    with engine.begin() as connection:
        control=rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=control['tenant_id'],route='source-summary',
            scope_id=0,enabled=True,verified_version=control['version'],verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type=='ui/source-summary',rm.snapshots.c.scope_id==source))
        panels.publish(connection,control,{('source',source)},control['version'],families={'source-summary'})
        assert connection.execute(select(facts.panel_jobs.c.scope_id).where(
            facts.panel_jobs.c.tenant_id==control['tenant_id'],facts.panel_jobs.c.family=='source-summary',
            facts.panel_jobs.c.scope_id==source)).first() is not None
    statements=[]
    def capture(_connection,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        with factory() as session:
            result=main.source_summary(source,session,operational=True,managed_read=True)
            assert result.status_code==202
            assert not session.new and not session.dirty
    finally:
        event.remove(engine,'before_cursor_execute',capture)
    assert not any(marker in sql for sql in statements for marker in
        ('from objects','join objects','insert into','update ','delete from'))
    settle(engine)
    with factory() as session:
        result=main.source_summary(source,session,operational=True,managed_read=True)
        assert result['objects']==expected and result['read_model']['availability']=='AVAILABLE'


@pytest.mark.parametrize('kind',['failed','suspended','stale','worker_error'])
def test_managed_missing_projection_does_not_hide_absent_failed_or_suspended_work(fixture,kind):
    engine,factory,_,source=fixture
    with engine.begin() as connection:
        control=rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=control['tenant_id'],route='source-summary',
            scope_id=0,enabled=True,verified_version=control['version'],verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type=='ui/source-summary',rm.snapshots.c.scope_id==source))
        if kind!='missing':
            panels.publish(connection,control,{('source',source)},control['version'],families={'source-summary'})
        if kind=='failed':
            connection.execute(update(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id==control['tenant_id'],
                facts.panel_jobs.c.family=='source-summary',facts.panel_jobs.c.scope_id==source).values(attempts=1,error_code='OperationalError'))
        if kind=='suspended':
            connection.execute(update(rm.control).where(rm.control.c.id==1).values(state='SUSPENDED'))
        if kind=='stale':
            connection.execute(update(rm.control).where(rm.control.c.id==1).values(updated_at=rm.now()-timedelta(minutes=2)))
        if kind=='worker_error':
            connection.execute(update(rm.control).where(rm.control.c.id==1).values(consecutive_failures=1))
    with factory() as session, pytest.raises(HTTPException) as failure:
        main.source_summary(source,session,operational=True,managed_read=True)
    assert failure.value.status_code==503


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_idle_worker_requeues_only_absent_explicitly_promoted_panel(request,backend,monkeypatch):
    engine,factory,_,source=request.getfixturevalue(backend)
    with factory() as session:
        expected=session.query(main.ObjectRecord).filter(main.ObjectRecord.source_id==source).count()
    with engine.begin() as connection:
        control=rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(control),route='source-summary',
            scope_id=source,enabled=True,verified_version=control['version'],verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==control['tenant_id'],
            rm.snapshots.c.scope_type=='ui/source-summary',rm.snapshots.c.scope_id==source))
    with factory() as session:
        assert main.source_summary(source,session,operational=True,managed_read=True).status_code==202
        assert not session.new and not session.dirty
    with engine.connect() as connection:
        transaction=connection.begin();control=rm.state(connection)
        assert panels.enqueue_missing_promoted(connection,control,control['version']+1)==1
        transaction.rollback()
    with engine.connect() as connection:
        assert connection.execute(select(facts.panel_jobs.c.scope_id).where(
            facts.panel_jobs.c.tenant_id==control['tenant_id'],facts.panel_jobs.c.family=='source-summary',
            facts.panel_jobs.c.scope_id==source)).first() is None
    statements=[]
    def capture(_connection,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        with panels._repair_lock:panels._repair_deadlines.pop(engine,None)
        with engine.begin() as connection:
            control=rm.state(connection)
            assert panels.tick(connection,control,control['version']+1)==1
            job=connection.execute(select(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id==control['tenant_id'],
                facts.panel_jobs.c.family=='source-summary',facts.panel_jobs.c.scope_id==source)).mappings().one()
            assert job['attempts']==0 and job['error_code'] is None
            assert panels.enqueue_missing_promoted(connection,control,control['version']+1)==0
    finally:
        event.remove(engine,'before_cursor_execute',capture)
    assert not any(marker in sql for sql in statements for marker in ('from objects','join objects'))
    with factory() as session:
        assert main.source_summary(source,session,operational=True,managed_read=True).status_code==202
    if backend=='pipeline_postgres':
        engine.dispose()  # A new connection must still see the durable job.
    settle(engine)
    with factory() as session:
        assert main.source_summary(source,session,operational=True,managed_read=True)['objects']==expected


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
@pytest.mark.parametrize('route_scope',['source','global'])
def test_idle_worker_recovers_missing_promoted_pipeline_header(request,backend,route_scope):
    engine,factory,_,source=request.getfixturevalue(backend)
    with engine.begin() as connection:
        control=rm.state(connection);tenant=control['tenant_id'];owner=rm.route_owner(control)
        connection.execute(rm.routes.insert().values(tenant_id=owner,route='pipeline-history',
            scope_id=source if route_scope=='source' else 0,enabled=True,verified_version=control['version'],verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==tenant,
            rm.snapshots.c.scope_type=='ui/pipeline-history',rm.snapshots.c.scope_id==source))
        connection.execute(delete(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id==tenant,
            facts.panel_jobs.c.family=='pipeline-history',facts.panel_jobs.c.scope_id==source))
    with factory() as session:
        if backend=='pipeline_postgres':session.execute(text('SET TRANSACTION READ ONLY'))
        result=main.source_pipeline_history(source,session,operational=True,limit=20)
        assert isinstance(result,dict) and not session.new and not session.dirty
    with engine.begin() as connection:
        control=rm.state(connection)
        assert panels.automatic_repair_eligible(connection,control,'pipeline-history',source)
        enqueue=panels.enqueue_missing_promoted if route_scope=='source' else panels.enqueue_missing_global_panel
        assert enqueue(connection,control,control['version']+1)==1
        assert connection.execute(select(facts.panel_jobs.c.scope_id).where(facts.panel_jobs.c.tenant_id==tenant,
            facts.panel_jobs.c.family=='pipeline-history',facts.panel_jobs.c.scope_id==source)).scalar_one()==source
    if backend=='pipeline_postgres':engine.dispose()
    settle(engine)
    with engine.connect() as connection:
        assert rm.published_payload(connection,'ui/pipeline-history',source)['source_id']==source


def test_history_header_recovery_respects_explicit_source_opt_out(fixture):
    engine,_,_,source=fixture
    with engine.begin() as connection:
        control=rm.state(connection);owner=rm.route_owner(control);tenant=control['tenant_id']
        for scope,enabled in ((0,True),(source,False)):
            connection.execute(rm.routes.insert().values(tenant_id=owner,route='pipeline-history',scope_id=scope,
                enabled=enabled,verified_version=control['version'],verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==tenant,
            rm.snapshots.c.scope_type=='ui/pipeline-history',rm.snapshots.c.scope_id==source))
        connection.execute(delete(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id==tenant,
            facts.panel_jobs.c.family=='pipeline-history',facts.panel_jobs.c.scope_id==source))
        assert not panels.automatic_repair_eligible(connection,control,'pipeline-history',source)
        assert panels.enqueue_missing_global_panel(connection,control,control['version']+1)==0
        assert connection.execute(select(facts.panel_jobs.c.scope_id).where(facts.panel_jobs.c.tenant_id==tenant,
            facts.panel_jobs.c.family=='pipeline-history',facts.panel_jobs.c.scope_id==source)).first() is None


@pytest.mark.parametrize('family',['operational-alerts','console-security'])
@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_global_alert_recovery_is_durable_and_never_runs_in_http(request,backend,family):
    engine,factory,_,_source=request.getfixturevalue(backend)
    with engine.begin() as connection:
        control=rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(control),route=family,
            scope_id=0,enabled=True,verified_version=control['version'],verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==control['tenant_id'],
            rm.snapshots.c.scope_type=='ui/'+family,rm.snapshots.c.scope_id==0))
    with factory() as session:
        if backend=='pipeline_postgres':session.execute(text('SET TRANSACTION READ ONLY'))
        read=main.operational_alerts if family=='operational-alerts' else main.console_auth_security_summary
        assert read(session=session,managed_read=True).status_code==202
        assert not session.new and not session.dirty
    with engine.connect() as connection:
        transaction=connection.begin();control=rm.state(connection)
        assert panels.enqueue_missing_promoted(connection,control,control['version']+1)==1
        transaction.rollback()
    with engine.begin() as connection:
        control=rm.state(connection)
        assert panels.enqueue_missing_promoted(connection,control,control['version']+1)==1
        job=connection.execute(select(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id==control['tenant_id'],
            facts.panel_jobs.c.family==family,facts.panel_jobs.c.scope_id==0)).mappings().one()
        assert job['attempts']==0 and job['error_code'] is None
    if backend=='pipeline_postgres':engine.dispose()
    settle(engine)
    with factory() as session:
        data=read(session=session,managed_read=True)
        if family=='console-security':
            assert 'ready_admins' in data and 'metrics' not in data
        else:
            assert isinstance(data['tasks'],dict)


@pytest.mark.parametrize('family',['operational-alerts','console-security'])
@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_global_alert_recovery_respects_failed_jobs_and_disabled_route(request,backend,family):
    engine,_,_,_=request.getfixturevalue(backend)
    with engine.begin() as connection:
        control=rm.state(connection);stamp=rm.now();tenant=control['tenant_id']
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(control),route=family,
            scope_id=0,enabled=True,verified_version=control['version'],verified_at=stamp))
        condition=(rm.snapshots.c.tenant_id==tenant,rm.snapshots.c.scope_type=='ui/'+family,rm.snapshots.c.scope_id==0)
        connection.execute(delete(rm.snapshots).where(*condition))
        connection.execute(facts.panel_jobs.insert().values(tenant_id=tenant,family=family,
            scope_id=0,queued_at=stamp,due_at=stamp,attempts=2,error_code='OperationalError',requested_version=control['version']))
        assert panels.enqueue_missing_promoted(connection,control,control['version']+1)==0
        row=connection.execute(select(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id==tenant,
            facts.panel_jobs.c.family==family)).mappings().one()
        assert row['attempts']==2 and row['error_code']=='OperationalError'
        connection.execute(delete(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id==tenant,
            facts.panel_jobs.c.family==family))
        connection.execute(update(rm.routes).where(rm.routes.c.tenant_id==rm.route_owner(control),
            rm.routes.c.route==family,rm.routes.c.scope_id==0).values(enabled=False))
        assert panels.enqueue_missing_promoted(connection,control,control['version']+1)==0


def test_security_recovery_never_masks_failed_work_or_silent_worker(fixture):
    engine,factory,_,_=fixture
    with engine.begin() as connection:
        control=rm.state(connection)
        tenant=control['tenant_id']
        stamp=rm.now()
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(control),
            route='console-security',scope_id=0,enabled=True,verified_version=control['version'],verified_at=stamp))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==tenant,
            rm.snapshots.c.scope_type=='ui/console-security',rm.snapshots.c.scope_id==0))
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(updated_at=stamp-timedelta(minutes=2)))
    def unavailable():
        with factory() as session, pytest.raises(HTTPException) as failure:
            main.console_auth_security_summary(session,managed_read=True)
        assert failure.value.status_code==503
        assert failure.value.headers['X-Raijin-Error-Code']=='PROJECTION_PREPARATION_UNAVAILABLE'
    unavailable()
    with engine.begin() as connection:
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(updated_at=rm.now()))
        connection.execute(facts.panel_jobs.insert().values(tenant_id=tenant,family='console-security',
            scope_id=0,queued_at=stamp,due_at=stamp,attempts=2,error_code='OperationalError',requested_version=control['version']))
    unavailable()


@pytest.mark.parametrize('family',['operational-alerts','sources','console-security'])
def test_global_catalog_recovery_requires_full_source_coverage(fixture,monkeypatch,family):
    engine,_,_,source=fixture
    with engine.begin() as connection:
        control=rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(control),route=family,
            scope_id=0,enabled=True,verified_version=control['version'],verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==control['tenant_id'],
            rm.snapshots.c.scope_type=='ui/'+family,rm.snapshots.c.scope_id==0))
        monkeypatch.setattr(rm.scopes,'configuration',lambda *_args:{'source_ids':{source}})
        assert not panels.automatic_repair_eligible(connection,control,family,0)
        assert panels.enqueue_missing_promoted(connection,control,control['version']+1)==0


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_source_catalog_recovers_from_persisted_work_without_http_writes(request,backend):
    engine,factory,_,source=request.getfixturevalue(backend)
    with engine.begin() as connection:
        control=rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(control),route='sources',scope_id=0,
            enabled=True,verified_version=control['version'],verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==control['tenant_id'],
            rm.snapshots.c.scope_type=='ui/sources',rm.snapshots.c.scope_id==0))
    with factory() as session:
        if backend=='pipeline_postgres':session.execute(text('SET TRANSACTION READ ONLY'))
        result=main.list_sources(session=session,compact=True,managed_read=True)
        assert result.status_code==202 and not session.new and not session.dirty
    with engine.begin() as connection:
        control=rm.state(connection)
        assert panels.enqueue_missing_promoted(connection,control,control['version']+1)==1
        assert connection.execute(select(facts.panel_jobs.c.scope_id).where(facts.panel_jobs.c.tenant_id==control['tenant_id'],
            facts.panel_jobs.c.family=='sources',facts.panel_jobs.c.scope_id==0)).first()
    if backend=='pipeline_postgres':engine.dispose()
    settle(engine)
    with factory() as session:
        rows=main.list_sources(session=session,compact=True,managed_read=True)
        assert source in [row['id'] for row in rows]


@pytest.mark.parametrize('route_scope', ['project','global'])
@pytest.mark.parametrize('backend', ['fixture','pipeline_postgres'])
def test_project_summary_missing_snapshot_uses_existing_worker(request,backend,route_scope):
    engine,factory,project,_=request.getfixturevalue(backend)
    with engine.begin() as connection:
        control=rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(control),route='project-summary',
            scope_id=project if route_scope=='project' else 0,enabled=True,
            verified_version=control['version'],verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==control['tenant_id'],
            rm.snapshots.c.scope_type=='ui/project-summary',rm.snapshots.c.scope_id==project))
    with factory() as session:
        if backend=='pipeline_postgres':session.execute(text('SET TRANSACTION READ ONLY'))
        assert main.migration_project_report(project,operational=True,session=session,managed_read=True).status_code==202
    with engine.begin() as connection:
        control=rm.state(connection)
        enqueue=panels.enqueue_missing_promoted if route_scope=='project' else panels.enqueue_missing_global_panel
        assert enqueue(connection,control,control['version']+1)==1
        job=connection.execute(select(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id==control['tenant_id'],
            facts.panel_jobs.c.family=='project-summary',facts.panel_jobs.c.scope_id==project)).mappings().one()
        assert job['attempts']==0
    if backend=='pipeline_postgres':engine.dispose()
    settle(engine)
    with factory() as session:
        result=main.migration_project_report(project,operational=True,session=session,managed_read=True)
        assert result['id']==project


def test_project_summary_global_recovery_respects_opt_out_and_partial_coverage(fixture,monkeypatch):
    engine,_,project,source=fixture
    with engine.begin() as connection:
        control=rm.state(connection);owner=rm.route_owner(control);stamp=rm.now()
        connection.execute(rm.routes.insert(),[
            dict(tenant_id=owner,route='project-summary',scope_id=0,enabled=True,verified_version=control['version'],verified_at=stamp),
            dict(tenant_id=owner,route='project-summary',scope_id=project,enabled=False,verified_version=control['version'],verified_at=stamp)])
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==control['tenant_id'],
            rm.snapshots.c.scope_type=='ui/project-summary',rm.snapshots.c.scope_id==project))
        assert not panels.automatic_repair_eligible(connection,control,'project-summary',project)
        assert panels.enqueue_missing_global_panel(connection,control,control['version']+1)==0
        connection.execute(update(rm.routes).where(rm.routes.c.tenant_id==owner,rm.routes.c.route=='project-summary',
            rm.routes.c.scope_id==project).values(enabled=True))
        monkeypatch.setattr(rm.scopes,'configuration',lambda *_args:{'source_ids':{source}})
        assert not panels.automatic_repair_eligible(connection,control,'project-summary',project)
        assert panels.enqueue_missing_global_panel(connection,control,control['version']+1)==0


@pytest.mark.parametrize('family',['discovery-queue','deep-audits','active-operations','transfer-queue'])
@pytest.mark.parametrize('scope',['global','project','inherited'])
@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_queue_panel_recovery_uses_existing_worker_and_approved_scope(request,backend,family,scope):
    engine,factory,project,_=request.getfixturevalue(backend)
    identity=0 if scope=='global' else project
    route=project if scope=='project' else 0
    with engine.begin() as connection:
        control=rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(control),route=family,
            scope_id=route,enabled=True,verified_version=control['version'],verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==control['tenant_id'],
            rm.snapshots.c.scope_type=='ui/'+family,rm.snapshots.c.scope_id==identity))
    with factory() as session:
        if backend=='pipeline_postgres':session.execute(text('SET TRANSACTION READ ONLY'))
        waiting=main.console_read_admission.read_projection(session,family,identity,managed=True)
        assert waiting.status_code==202 and not session.new and not session.dirty
    with engine.begin() as connection:
        control=rm.state(connection)
        enqueue=panels.enqueue_missing_global_panel if scope=='inherited' else panels.enqueue_missing_promoted
        assert enqueue(connection,control,control['version']+1)==1
        assert connection.execute(select(facts.panel_jobs.c.scope_id).where(facts.panel_jobs.c.tenant_id==control['tenant_id'],
            facts.panel_jobs.c.family==family,facts.panel_jobs.c.scope_id==identity)).first()
    if backend=='pipeline_postgres':engine.dispose()
    settle(engine)
    with factory() as session:
        assert isinstance(main.console_read_admission.read_projection(session,family,identity,managed=True),dict)


def test_queue_panel_recovery_respects_opt_outs_and_partial_coverage(fixture,monkeypatch):
    engine,_,project,source=fixture
    families=('discovery-queue','deep-audits','active-operations','transfer-queue')
    with engine.begin() as connection:
        control=rm.state(connection);owner=rm.route_owner(control);stamp=rm.now()
        connection.execute(rm.routes.insert(),[dict(tenant_id=owner,route=family,scope_id=scope,
            enabled=enabled,verified_version=control['version'],verified_at=stamp)
            for family in families for scope,enabled in ((0,True),(project,False))])
        for family in families:
            assert not panels.automatic_repair_eligible(connection,control,family,project)
        connection.execute(update(rm.routes).where(rm.routes.c.tenant_id==owner,
            rm.routes.c.route.in_(families),rm.routes.c.scope_id==project).values(enabled=True))
        monkeypatch.setattr(rm.scopes,'configuration',lambda *_args:{'source_ids':{source}})
        for family in families:
            assert not panels.automatic_repair_eligible(connection,control,family,project)
            assert not panels.automatic_repair_eligible(connection,control,family,0)
        assert panels.enqueue_missing_global_panel(connection,control,control['version']+1)==0


def test_missing_panel_recovery_never_resets_failed_jobs_or_corrupt_snapshots(fixture):
    engine,_,_,source=fixture
    with engine.begin() as connection:
        control=rm.state(connection);stamp=rm.now()
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(control),route='source-summary',
            scope_id=source,enabled=True,verified_version=control['version'],verified_at=stamp))
        condition=(rm.snapshots.c.tenant_id==control['tenant_id'],rm.snapshots.c.scope_type=='ui/source-summary',rm.snapshots.c.scope_id==source)
        connection.execute(update(rm.snapshots).where(*condition).values(payload_json='{corrupt'))
        assert panels.enqueue_missing_promoted(connection,control,control['version']+1)==0
        assert connection.scalar(select(rm.snapshots.c.payload_json).where(*condition))=='{corrupt'
        connection.execute(delete(rm.snapshots).where(*condition))
        connection.execute(facts.panel_jobs.insert().values(tenant_id=control['tenant_id'],family='source-summary',
            scope_id=source,queued_at=stamp,due_at=stamp,attempts=2,error_code='OperationalError',requested_version=control['version']))
        assert panels.enqueue_missing_promoted(connection,control,control['version']+1)==0
        row=connection.execute(select(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id==control['tenant_id'],
            facts.panel_jobs.c.family=='source-summary',facts.panel_jobs.c.scope_id==source)).mappings().one()
        assert row['attempts']==2 and row['error_code']=='OperationalError'
        connection.execute(delete(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id==control['tenant_id'],
            facts.panel_jobs.c.family=='source-summary',facts.panel_jobs.c.scope_id==source))
        connection.execute(update(rm.routes).where(rm.routes.c.tenant_id==rm.route_owner(control),
            rm.routes.c.route=='source-summary',rm.routes.c.scope_id==source).values(enabled=False))
        assert panels.enqueue_missing_promoted(connection,control,control['version']+1)==0


@pytest.mark.parametrize('busy', ['jobs', 'pages'])
def test_idle_repair_rotates_under_continuous_backlog(monkeypatch, busy):
    from types import SimpleNamespace
    class Engine: pass
    engine = Engine()
    connection = SimpleNamespace(engine=engine)
    clock = [0.]
    calls = []
    monkeypatch.setattr(panels, 'time', SimpleNamespace(monotonic=lambda: clock[0]))
    def repair(lane):
        def enqueue(_connection, control, _version):
            calls.append((clock[0], lane))
            if busy == 'pages' and lane == 'promoted':
                panels._repair_cursors.setdefault(engine, {})[control['tenant_id']] = ('waves', 32)
                return 0
            return 1
        return enqueue
    lanes = ['promoted', 'global_panel', 'light_panel', 'pipeline_point', 'task_contract', 'monitor_expiry']
    for lane in lanes:
        monkeypatch.setattr(panels, 'enqueue_missing_' + lane, repair(lane))
    for tick in range(2 * len(lanes)):
        clock[0] = float(tick)
        panels._idle_repair(connection, {'tenant_id':'a'}, tick)
        assert panels._idle_repair(connection, {'tenant_id':'a'}, tick) == 0
    assert [lane for _, lane in calls] == lanes * 2
    assert panels._idle_repair(connection, {'tenant_id':'b'}, tick) == (busy == 'jobs')
    assert calls[-1][1] == 'promoted'


def test_idle_repair_finishes_unequal_empty_catalogues_before_rescanning(monkeypatch):
    from types import SimpleNamespace
    class Engine: pass
    engine = Engine()
    connection = SimpleNamespace(engine=engine)
    clock = [0.]
    calls = []
    monkeypatch.setattr(panels, 'time', SimpleNamespace(monotonic=lambda: clock[0]))
    def page(lane, cursors, key, pages):
        def scan(*_args):
            calls.append(lane)
            state = cursors.setdefault(engine, {})
            number = state.pop(key, 0) + 1
            if number < pages:
                state[key] = number
            return 0
        monkeypatch.setattr(panels, 'enqueue_missing_' + lane, scan)
    page('promoted', panels._repair_cursors, 'a', 2)
    page('global_panel', panels._global_repair_cursors, 'a', 3)
    page('light_panel', panels._global_repair_cursors, ('a', 'light'), 1)
    page('pipeline_point', panels._global_repair_cursors, ('a', 'pipeline-points'), 4)
    page('task_contract', panels._global_repair_cursors, ('a', 'task-contract'), 1)
    page('monitor_expiry', panels._global_repair_cursors, ('a', 'monitor-expiry'), 1)
    for tick in range(60):
        clock[0] = float(tick)
        assert panels._idle_repair(connection, {'tenant_id':'a'}, tick) == 0
    assert [calls.count(lane) for lane in ('promoted','global_panel','light_panel','pipeline_point')] == [2,3,1,4]
    clock[0] = 70.
    panels._idle_repair(connection, {'tenant_id':'a'}, 70)
    assert calls.count('monitor_expiry') == 1
    assert calls[12:] == ['promoted']


def test_idle_repair_throttles_empty_checks_without_wall_clock_windows(monkeypatch):
    from types import SimpleNamespace
    class Engine:pass
    engine=Engine();connection=SimpleNamespace(engine=engine)
    clock=[100.0];calls=[];results=iter([0,1,0,0])
    monkeypatch.setattr(panels,'time',SimpleNamespace(monotonic=lambda:clock[0]))
    monkeypatch.setattr(panels,'enqueue_missing_promoted',lambda *_args:calls.append(clock[0]) or next(results))
    monkeypatch.setattr(panels,'enqueue_missing_global_panel',lambda *_args:0)
    monkeypatch.setattr(panels,'enqueue_missing_light_panel',lambda *_args:0)
    monkeypatch.setattr(panels,'enqueue_missing_pipeline_point',lambda *_args:0)
    monkeypatch.setattr(panels,'enqueue_missing_task_contract',lambda *_args:0)
    monkeypatch.setattr(panels,'enqueue_missing_monitor_expiry',lambda *_args:0)
    control={'tenant_id':'a'}
    assert panels._idle_repair(connection,control,1)==0
    clock[0]=159.9
    assert panels._idle_repair(connection,control,1)==0 and calls==[100.0]
    clock[0]=160.0
    assert panels._idle_repair(connection,control,1)==1
    clock[0]=160.5
    assert panels._idle_repair(connection,control,1)==0 and calls==[100.0,160.0]
    clock[0]=161.0
    assert panels._idle_repair(connection,control,1)==0 and calls==[100.0,160.0,161.0]
    assert panels._idle_repair(connection,{'tenant_id':'b'},1)==0 and calls==[100.0,160.0,161.0,161.0]


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_missing_source_panel_waits_for_unapplied_source_inputs(request,backend):
    engine,factory,_,source=request.getfixturevalue(backend)
    with factory() as session:
        expected=session.query(main.ObjectRecord).filter(main.ObjectRecord.source_id==source).count()
    with factory() as session:
        session.get(main.Source,source).name='changed-before-repair';session.commit()
    with engine.begin() as connection:
        control=rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(control),route='source-summary',
            scope_id=source,enabled=True,verified_version=control['version'],verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==control['tenant_id'],
            rm.snapshots.c.scope_type=='ui/source-summary',rm.snapshots.c.scope_id==source))
        assert not panels._repair_source_ready(connection,control,source)
        assert panels.enqueue_missing_promoted(connection,control,control['version']+1)==0
        assert connection.execute(select(facts.panel_jobs.c.scope_id).where(facts.panel_jobs.c.tenant_id==control['tenant_id'],
            facts.panel_jobs.c.family=='source-summary',facts.panel_jobs.c.scope_id==source)).first() is None
    settle(engine)
    with factory() as session:
        assert main.source_summary(source,session,operational=True,managed_read=True)['objects']==expected


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_missing_panel_recovery_pages_past_healthy_routes(request,backend,monkeypatch):
    engine,factory,project,_=request.getfixturevalue(backend)
    monkeypatch.setattr(panels,'_repair_source_ready',lambda *_args:True)
    with factory() as session:
        sources=[main.Source(name=f'repair-{index:02}',s3_bucket=f'repair-{index:02}',aws_region='us-east-1',
            destination_bucket=f'repair-{index:02}',migration_project_id=project,status='DISCOVERED') for index in range(40)]
        session.add_all(sources);session.flush();identities=[source.id for source in sources];session.commit()
    with panels._repair_lock:panels._repair_cursors.pop(engine,None)
    with engine.begin() as connection:
        control=rm.state(connection);stamp=rm.now();owner=rm.route_owner(control)
        connection.execute(rm.routes.insert(),[dict(tenant_id=owner,route='source-summary',scope_id=identity,
            enabled=True,verified_version=control['version'],verified_at=stamp) for identity in identities])
        connection.execute(rm.snapshots.insert(),[dict(tenant_id=control['tenant_id'],scope_type='ui/source-summary',
            scope_id=identity,contract_version=rm.CONTRACT_VERSION,generation=control['generation'],
            version=control['version'],payload_json='{}',computed_at=stamp) for identity in identities[:-1]])
        assert panels.enqueue_missing_promoted(connection,control,control['version']+1)==0
        assert panels._repair_cursors.get(engine) is not None
        assert panels.enqueue_missing_promoted(connection,control,control['version']+1)==1
        job=connection.execute(select(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id==control['tenant_id'],
            facts.panel_jobs.c.family=='source-summary',facts.panel_jobs.c.scope_id==identities[-1])).mappings().one()
        assert job['attempts']==0


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_global_source_repair_pages_and_respects_opt_outs_and_failed_jobs(request,backend,monkeypatch):
    engine,factory,project,_=request.getfixturevalue(backend)
    monkeypatch.setattr(panels,'_repair_source_ready',lambda *_args:True)
    with factory() as session:
        sources=[main.Source(name=f'global-{index:02}',s3_bucket=f'global-{index:02}',aws_region='us-east-1',
            destination_bucket=f'global-{index:02}',migration_project_id=project,status='DISCOVERED') for index in range(40)]
        session.add_all(sources);session.flush();identities=[source.id for source in sources];session.commit()
    with panels._repair_lock:panels._global_repair_cursors.pop(engine,None)
    statements=[]
    def capture(_connection,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    with engine.begin() as connection:
        control=rm.state(connection);stamp=rm.now();owner=rm.route_owner(control);tenant=control['tenant_id']
        connection.execute(rm.routes.insert(),[
            dict(tenant_id=owner,route='source-summary',scope_id=0,enabled=True,verified_version=control['version'],verified_at=stamp),
            dict(tenant_id=owner,route='source-summary',scope_id=identities[0],enabled=False,verified_version=control['version'],verified_at=stamp)])
        connection.execute(rm.snapshots.insert(),[dict(tenant_id=tenant,scope_type='ui/source-summary',
            scope_id=identity,contract_version=rm.CONTRACT_VERSION,generation=control['generation'],
            version=control['version'],payload_json='{}',computed_at=stamp) for identity in identities[2:-1]])
        connection.execute(facts.panel_jobs.insert().values(tenant_id=tenant,family='source-summary',scope_id=identities[1],
            queued_at=stamp,due_at=stamp,attempts=2,error_code='OperationalError',requested_version=control['version']))
        assert not panels.automatic_repair_eligible(connection,control,'source-summary',identities[0])
        assert panels.automatic_repair_eligible(connection,control,'source-summary',identities[-1])
        assert panels.enqueue_missing_global_panel(connection,control,control['version']+1)==0
        assert panels._global_repair_cursors.get(engine) is not None
        with panels._repair_lock:panels._repair_deadlines.pop(engine,None)
        assert panels._idle_repair(connection,control,control['version']+1)==1
        rows=list(connection.execute(select(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id==tenant,
            facts.panel_jobs.c.family=='source-summary',facts.panel_jobs.c.scope_id.in_([identities[0],identities[1],identities[-1]]))).mappings())
        assert {row['scope_id'] for row in rows}=={identities[1],identities[-1]}
        failed=next(row for row in rows if row['scope_id']==identities[1])
        assert failed['attempts']==2 and failed['error_code']=='OperationalError'
    with factory() as session:
        assert main.source_summary(identities[-1],session,operational=True,managed_read=True).status_code==202
    event.remove(engine,'before_cursor_execute',capture)
    assert not any(marker in sql for sql in statements for marker in ('from objects','join objects'))


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_global_operations_repair_pages_projects_and_respects_coverage_and_opt_outs(request,backend,monkeypatch):
    engine,factory,_,_=request.getfixturevalue(backend)
    with factory() as session:
        projects=[main.MigrationProject(name=f'global-ops-{index:02}') for index in range(40)]
        session.add_all(projects);session.flush();identities=[project.id for project in projects];session.commit()
    with panels._repair_lock:panels._global_repair_cursors.pop(engine,None)
    statements=[]
    def capture(_connection,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    with engine.begin() as connection:
        control=rm.state(connection);stamp=rm.now();owner=rm.route_owner(control);tenant=control['tenant_id']
        connection.execute(rm.routes.insert(),[
            dict(tenant_id=owner,route='operations',scope_id=0,enabled=True,verified_version=control['version'],verified_at=stamp),
            dict(tenant_id=owner,route='operations',scope_id=identities[0],enabled=False,verified_version=control['version'],verified_at=stamp)])
        connection.execute(rm.snapshots.insert(),[dict(tenant_id=tenant,scope_type='ui/operations',
            scope_id=identity,contract_version=rm.CONTRACT_VERSION,generation=control['generation'],
            version=control['version'],payload_json='{}',computed_at=stamp) for identity in identities[2:-1]])
        connection.execute(facts.panel_jobs.insert().values(tenant_id=tenant,family='operations',scope_id=identities[1],
            queued_at=stamp,due_at=stamp,attempts=2,error_code='OperationalError',requested_version=control['version']))
        assert not panels.automatic_repair_eligible(connection,control,'operations',identities[0])
        assert panels.automatic_repair_eligible(connection,control,'operations',identities[-1])
        with monkeypatch.context() as patch:
            patch.setattr(rm.scopes,'configuration',lambda _connection:{'source_ids':{1}})
            assert not panels.automatic_repair_eligible(connection,control,'operations',identities[-1])
            assert panels.enqueue_missing_global_panel(connection,control,control['version']+1)==0
        assert panels.enqueue_missing_global_panel(connection,control,control['version']+1)==0
        assert panels._global_repair_cursors.get(engine) is not None
        with panels._repair_lock:panels._repair_deadlines.pop(engine,None)
        assert panels._idle_repair(connection,control,control['version']+1)==1
        rows=list(connection.execute(select(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id==tenant,
            facts.panel_jobs.c.family=='operations',facts.panel_jobs.c.scope_id.in_([identities[0],identities[1],identities[-1]]))).mappings())
        assert {row['scope_id'] for row in rows}=={identities[1],identities[-1]}
        failed=next(row for row in rows if row['scope_id']==identities[1])
        assert failed['attempts']==2 and failed['error_code']=='OperationalError'
    with factory() as session:
        assert main.operations_overview(session,project_id=identities[-1],managed_read=True).status_code==202
    event.remove(engine,'before_cursor_execute',capture)
    assert not any(marker in sql for sql in statements for marker in ('from objects','join objects','from transfer_queue_items'))


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_rollback_revisits_missing_panel_before_advancing_to_next_source(request, backend, monkeypatch):
    engine, factory, project, _ = request.getfixturevalue(backend)
    with factory.begin() as session:
        sources = [main.Source(name=name, s3_bucket=name, aws_region='us-east-1',
            destination_bucket=name, migration_project_id=project, status='DISCOVERED')
            for name in ('retry-first', 'retry-second')]
        session.add_all(sources)
        session.flush()
        ids = [source.id for source in sources]
    monkeypatch.setattr(panels, '_repair_source_ready', lambda *_args: True)
    for enqueue, family, scopes in (
        (panels.enqueue_missing_promoted, 'source-summary', ids),
        (panels.enqueue_missing_global_panel, 'source-summary', [0]),
        (panels.enqueue_missing_light_panel, 'source-summary-light', []),
    ):
        with panels._repair_lock:
            panels._repair_cursors.pop(engine, None)
            panels._global_repair_cursors.pop(engine, None)
        with engine.begin() as connection:
            control = rm.state(connection)
            tenant = control['tenant_id']
            condition = (facts.panel_jobs.c.tenant_id == tenant, facts.panel_jobs.c.family == family,
                         facts.panel_jobs.c.scope_id.in_(ids))
            connection.execute(delete(facts.panel_jobs).where(*condition))
            connection.execute(delete(rm.routes).where(rm.routes.c.tenant_id == rm.route_owner(control)))
            for scope in scopes:
                connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(control),
                    route=family, scope_id=scope, enabled=True, verified_version=control['version'], verified_at=rm.now()))
        for rollback, expected in [(True, ids[:1]), (False, ids[:1]), (False, ids)]:
            with engine.begin() as connection:
                assert enqueue(connection, control, control['version']+1) == 1
                actual = list(connection.scalars(select(facts.panel_jobs.c.scope_id)
                    .where(*condition).order_by(facts.panel_jobs.c.scope_id)))
                assert actual == expected, enqueue.__name__
                if rollback:
                    connection.rollback()


def test_global_repair_rotates_families_instead_of_scanning_one_catalog_first(fixture,monkeypatch):
    engine,factory,project,_=fixture
    with factory() as session:
        session.add_all(main.MigrationProject(name=f'fair-{index:02}') for index in range(40))
        source=main.Source(name='fair-source',s3_bucket='fair-source',aws_region='us-east-1',
            destination_bucket='fair-source',migration_project_id=project,status='DISCOVERED')
        session.add(source);session.flush();source_id=source.id;session.commit()
    monkeypatch.setattr(panels,'_repair_source_ready',lambda *_args:True)
    with panels._repair_lock:panels._global_repair_cursors.pop(engine,None)
    with engine.begin() as connection:
        control=rm.state(connection);stamp=rm.now();owner=rm.route_owner(control)
        connection.execute(rm.routes.insert(),[dict(tenant_id=owner,route=family,scope_id=0,
            enabled=True,verified_version=control['version'],verified_at=stamp) for family in ('operations','source-summary')])
        assert panels.enqueue_missing_global_panel(connection,control,control['version']+1)==1
        assert panels.enqueue_missing_global_panel(connection,control,control['version']+1)==1
        jobs=list(connection.execute(select(facts.panel_jobs.c.family,facts.panel_jobs.c.scope_id).where(
            facts.panel_jobs.c.tenant_id==control['tenant_id'],facts.panel_jobs.c.family.in_(['operations','source-summary']))))
        assert any(family=='operations' for family,_ in jobs)
        assert ('source-summary',source_id) in jobs


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_inherited_project_operations_are_published_by_existing_worker(request,backend):
    engine,factory,project,source=request.getfixturevalue(backend)
    with factory() as session:
        expected=session.query(main.ObjectRecord).filter(main.ObjectRecord.source_id==source).count()
    with panels._repair_lock:panels._global_repair_cursors.pop(engine,None)
    with engine.begin() as connection:
        control=rm.state(connection);stamp=rm.now()
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(control),route='operations',
            scope_id=0,enabled=True,verified_version=control['version'],verified_at=stamp))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==control['tenant_id'],
            rm.snapshots.c.scope_type=='ui/operations',rm.snapshots.c.scope_id==project))
        assert panels.enqueue_missing_global_panel(connection,control,control['version']+1)==1
    with factory() as session:
        assert main.operations_overview(session,project_id=project,managed_read=True).status_code==202
    settle(engine)
    with factory() as session:
        data=main.operations_overview(session,project_id=project,managed_read=True)
        assert data['objects']==expected and data['read_model']['availability']=='AVAILABLE'


def test_builder_forbids_inventory_scans_and_domain_mutations(fixture):
    engine, _, _, _ = fixture
    with engine.begin() as connection:
        tenant = rm.state(connection)["tenant_id"]
        with panels.building(connection, tenant) as view:
            with pytest.raises(RuntimeError, match="inventory/backlog"):
                view.session.execute(text("SELECT count(*) FROM objects"))
            with pytest.raises(RuntimeError, match="inventory/backlog"):
                view.session.execute(text('SELECT count(*) FROM "main"."objects"'))
            with pytest.raises(RuntimeError, match="domain write"):
                view.session.commit()
            with pytest.raises(RuntimeError, match="domain write"):
                view.session.flush()
            with pytest.raises(RuntimeError, match="domain write"):
                view.session.execute(text("UPDATE sources SET name='not allowed'"))


def test_expired_sql_backoff_does_not_overtake_waiting_panels(pipeline_postgres, monkeypatch):
    engine, _, _, source = pipeline_postgres
    settle(engine)
    jobs = facts.panel_jobs
    clock = rm.now()
    monkeypatch.setattr(rm, 'now', lambda: clock)
    attempts = []

    def build(session, family, identity):
        attempts.append(family)
        if len(attempts) == 1:
            session.execute(text("SET LOCAL statement_timeout = '30ms'"))
            session.execute(text('SELECT pg_sleep(0.2)'))
        return {'items': []}

    monkeypatch.setattr(panels, 'build_payload', build)
    with engine.begin() as connection:
        control = rm.state(connection)
        connection.execute(delete(jobs))
        for minutes, family, scope in [(2,'source-summary',source),(1,'sources',0)]:
            stamp = clock - timedelta(minutes=minutes)
            connection.execute(jobs.insert().values(tenant_id=control['tenant_id'], family=family,
                scope_id=scope, queued_at=stamp, due_at=stamp, attempts=0, requested_version=control['version']))
        assert panels.tick(connection, control, 1) == 1
        retry = connection.execute(select(jobs).where(jobs.c.family=='source-summary')).mappings().one()
        assert (retry['attempts'], retry['error_code']) == (1, 'STATEMENT_CANCELED')
        assert retry['due_at'] == clock + timedelta(seconds=5)

    # A slow worker may not return to the queue until the backoff is over.
    clock += timedelta(seconds=6)
    with engine.begin() as connection:
        assert panels.tick(connection, control, 3) == 1
        assert attempts == ['source-summary','sources']
        assert panels.tick(connection, control, 4) == 1
        assert attempts[-1] == 'source-summary'
        assert not connection.execute(select(jobs)).first()


def test_bad_panel_isolated_backoff_preserves_snapshot_and_does_not_poison_outbox(fixture, monkeypatch):
    engine, _, _, source = fixture
    with engine.connect() as connection:
        previous = rm.read_snapshot(connection, "ui/source-summary", source)["payload"]
    def fail(*_args, **_kwargs):
        raise ValueError("PRIVATE_PAR_TOKEN_SHOULD_NOT_BE_STORED")
    monkeypatch.setattr(main, "_calculate_source_summary", fail)
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET size_bytes=1100 WHERE object_key='copied'"))
    settle(engine)
    with engine.connect() as connection:
        job = connection.execute(select(facts.panel_jobs).where(
            facts.panel_jobs.c.family == "source-summary")).mappings().one()
        assert job["attempts"] == 1 and job["error_code"] == "ValueError"
        assert "PRIVATE" not in str(dict(job))
        assert connection.execute(select(rm.changes)).first() is None
        assert rm.read_snapshot(connection, "source", source)["payload"]["totals"]["bytes"] == 2100
        assert rm.read_snapshot(connection, "ui/source-summary", source)["payload"] == previous


def test_expiration_is_revisited_without_a_new_domain_write_and_is_idempotent(fixture):
    engine, _, _, source = fixture
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET restore_requested_at=:at, restored_at=:at, "
            "restore_expires_at=:expiry WHERE object_key='waiting'"),
            {"at": rm.now(), "expiry": rm.now() + timedelta(seconds=30)})
    settle(engine)
    future = rm.now() + timedelta(minutes=2)
    from unittest.mock import patch
    with patch.object(rm, "now", return_value=future):
        settle(engine)
        with engine.connect() as connection:
            totals = rm.read_snapshot(connection, "source", source)["payload"]["all_totals"]
            assert totals["expired_objects"] == 1
        settle(engine)
        with engine.connect() as connection:
            assert rm.read_snapshot(connection, "source", source)["payload"]["all_totals"]["expired_objects"] == 1


def test_waiting_time_refresh_and_failed_panel_are_explicitly_stale(fixture):
    engine, factory, _, source = fixture
    with engine.begin() as connection:
        control = rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=control["tenant_id"], route="source-summary",
            scope_id=0, enabled=True, verified_version=control["version"], verified_at=rm.now()))
        connection.execute(facts.panel_jobs.insert().values(tenant_id=control["tenant_id"], family="source-summary",
            scope_id=source, queued_at=rm.now()-timedelta(minutes=2), due_at=rm.now(),
            attempts=0, requested_version=control["version"]))
        connection.execute(update(facts.facts).where(facts.facts.c.entity_type == "objects").values(
            expires_at=rm.now()-timedelta(minutes=1), expiry_accounted=False))
    with factory() as session:
        report = main.source_summary(source, session)
        assert report["read_model"]["availability"] == "STALE"
        assert {"PANEL_LAG", "TIMING_LAG"} <= set(report["read_model"]["reason_codes"])
    with engine.connect() as connection:
        assert "TIMING_LAG" in rm.status_report(connection)["reason_codes"]


def test_v21_metadata_replays_in_bounded_pages_and_blocks_facts_readiness(fixture):
    engine, _, _, source = fixture
    with engine.begin() as connection:
        control = rm.state(connection)
        connection.execute(delete(facts.facts))
        connection.execute(delete(facts.checkpoint))
        rows = connection.execute(select(rm.ledger)).mappings().all()
        for row in rows:
            payload = json.loads(row["payload_json"])
            for key in list(payload):
                if key == "panel_version" or key.startswith("fact_"):
                    del payload[key]
            connection.execute(update(rm.ledger).where(rm.ledger.c.tenant_id == row["tenant_id"],
                rm.ledger.c.entity_type == row["entity_type"], rm.ledger.c.entity_id == row["entity_id"]).values(
                    payload_json=json.dumps(payload)))
        facts.prepare(connection, control["tenant_id"])
        assert not facts.ready(connection, control["tenant_id"])
    for _ in range(100):
        result = rm.consume(engine, batch_size=3)
        assert result["processed"] + result.get("inventory_processed", 0) <= 3
        if not result.get("facts_pending") and not result.get("panels_pending"):
            break
    else:
        pytest.fail("Facts replay did not converge")
    with engine.connect() as connection:
        assert facts.ready(connection, control["tenant_id"])
        # Only the copied object has a timestamp; untouched inventory is not
        # duplicated in this sparse timing index.
        assert len(connection.execute(select(facts.facts).where(facts.facts.c.entity_type == "objects")).all()) == 1
        assert rm.read_snapshot(connection, "source", source)["payload"]["totals"]["objects"] == 3


@pytest.mark.parametrize("family", sorted(panels.FAMILIES))
def test_explicit_reference_comparison_and_scoped_promotion(fixture, family):
    engine, factory, project, source = fixture
    identity = 0 if family in {"sources", "projects", "operational-alerts", "observability", "console-security"} else project if family in {"project-summary", "discovery-queue", "deep-audits", "active-operations", "transfer-queue", "operations"} else source
    if family == 'wave-cost':
        # Financial publication is deliberately optional. Exercise the same
        # promotion contract with it enabled, not an invented empty snapshot.
        with factory() as session:
            session.get(main.RuntimeSettings, 1).cost_estimation_enabled = True
            wave = main.Wave(source_id=source, name='Financial promotion fixture', max_bytes=10000,
                restore_tier='BULK', restore_days=3)
            session.add(wave); session.flush(); identity = wave.id
            session.commit()
        settle(engine)
    report = panels.configure_reader(engine, family, identity)
    assert report["matches"] is True
    assert report["promoted"] is False
    assert panels.configure_reader(engine, family, identity, promote=True)["promoted"] is True
    with factory() as session:
        assert panels.read(session, family, identity) is not None
    assert panels.configure_reader(engine, family, identity, demote=True)["enabled"] is False
    with factory() as session:
        assert panels.read(session, family, identity) is None


def test_panel_divergence_cannot_be_promoted_or_hidden_by_existing_flag(fixture):
    engine, factory, _, source = fixture
    panels.configure_reader(engine, "source-summary", source, promote=True)
    with engine.begin() as connection:
        row = rm.read_snapshot(connection, "ui/source-summary", source)
        payload = row["payload"]
        payload["objects"] = 99
        connection.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type == "ui/source-summary",
            rm.snapshots.c.scope_id == source).values(payload_json=json.dumps(payload)))
    assert panels.configure_reader(engine, "source-summary", source)["matches"] is False
    with pytest.raises(rm.ProjectionUnavailable, match="Divergência"):
        panels.configure_reader(engine, "source-summary", source, promote=True)
    with factory() as session:
        assert main.source_summary(source, session)["objects"] == 99  # still the published version, never fallback


def test_scope_flag_does_not_enable_another_source(fixture):
    engine, factory, _, source = fixture
    panels.configure_reader(engine, "source-summary", source, promote=True)
    with factory() as session:
        assert panels.read(session, "source-summary", source) is not None
        assert panels.read(session, "source-summary", source+1) is None


def test_scoped_demotion_overrides_a_global_flag(fixture):
    engine, factory, _, source = fixture
    with engine.begin() as connection:
        control = rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=control["tenant_id"], route="source-summary",
            scope_id=0, enabled=True, verified_version=control["version"], verified_at=rm.now()))
        connection.execute(rm.routes.insert().values(tenant_id=control["tenant_id"], route="source-summary",
            scope_id=source, enabled=True, verified_version=control["version"], verified_at=rm.now()))
    panels.configure_reader(engine, "source-summary", source, demote=True)
    with factory() as session:
        assert panels.read(session, "source-summary", source) is None


@pytest.mark.parametrize("family", ["source-summary", "waves", "source-report"])
def test_orphan_snapshot_does_not_resurrect_a_deleted_source(fixture, family):
    engine, factory, _, source = fixture
    panels.configure_reader(engine, family, source, promote=True)
    with engine.begin() as connection:
        connection.execute(text("DELETE FROM sources WHERE id=:id"), {"id": source})
    # Do not consume deletion yet: an old response deliberately still exists.
    with factory() as session, pytest.raises(HTTPException) as failure:
        panels.read(session, family, source)
    assert failure.value.status_code == 404


@pytest.mark.parametrize("family,identity", [("unknown", 1), ("sources", 1), ("waves", 0), ("project-summary", -1)])
def test_invalid_panel_scope_is_rejected(fixture, family, identity):
    with pytest.raises(ValueError, match="scope"):
        panels.configure_reader(fixture[0], family, identity, promote=True)


def test_existing_ledger_seeds_new_panels_without_a_domain_change(fixture):
    engine, _, project, source = fixture
    with engine.begin() as connection:
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type.like("ui/%")))
        connection.execute(delete(facts.panel_bootstrap))
        connection.execute(delete(facts.panel_jobs))
        assert connection.execute(select(rm.changes)).first() is None
    settle(engine)
    with engine.connect() as connection:
        for family in panels.FAMILIES:
            identity = 0 if family in {"sources", "projects", "operational-alerts", "observability", "console-security"} else project if family in {"project-summary", "discovery-queue", "deep-audits", "active-operations", "transfer-queue", "operations"} else source
            if family == 'wave-cost':
                # Cost remains disabled in this fixture, with no waves. Its
                # dedicated enabled fixture covers financial bootstrap/readers.
                assert rm.read_snapshot(connection, 'ui/'+family, identity)['payload'] is None
                continue
            assert rm.read_snapshot(connection, "ui/"+family, identity)["payload"] is not None


def test_erasing_a_timestamp_removes_the_sparse_fact_and_corrects_extrema(fixture):
    engine, _, _, source = fixture
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET transferred_at=NULL, state='DISCOVERED' WHERE object_key='copied'"))
    settle(engine)
    with engine.connect() as connection:
        assert connection.execute(select(facts.facts.c.entity_id).where(facts.facts.c.entity_type == "objects")).first() is None
        assert facts.edge(connection, rm.state(connection)["tenant_id"], "objects", "source", source,
            "completed_at", last=True) is None


def test_scheduler_changes_invalidate_project_without_an_object_write(fixture):
    engine, factory, project, _ = fixture
    with factory() as session:
        # Capture identity is the unique project ID, not this row's surrogate ID.
        session.add(main.ProjectSchedulerState(id=77, project_id=project, selection_count=9))
        session.commit()
    settle(engine)
    with engine.connect() as connection:
        assert rm.published_payload(connection, "ui/project-summary", project)["scheduler"]["selection_count"] == 9
    with engine.begin() as connection:
        connection.execute(text("DELETE FROM project_scheduler_states WHERE id=77"))
    settle(engine)
    with engine.connect() as connection:
        assert rm.published_payload(connection, "ui/project-summary", project)["scheduler"]["selection_count"] == 0


def test_active_pipeline_lookup_is_sparse_even_with_newer_completed_history(fixture):
    engine, factory, _, source = fixture
    with factory() as session:
        active = main.DynamicPipelineRun(source_id=source, status="SCHEDULED", scheduled_restores=True)
        session.add(active); session.flush()
        active_id = active.id
        session.add_all([main.DynamicPipelineRun(source_id=source, status="COMPLETED", scheduled_restores=True)
                         for _ in range(25)])
        session.commit()
    settle(engine)
    with engine.begin() as connection:
        with panels.building(connection, rm.state(connection)["tenant_id"]) as view:
            row = view.latest(main.DynamicPipelineRun, "dynamic_pipeline_runs", source,
                scheduled=True, exclude_states=("COMPLETED", "HISTORICAL"))
            assert row.id == active_id
    with engine.begin() as connection:
        connection.execute(text("UPDATE dynamic_pipeline_runs SET status='COMPLETED' WHERE id=:id"), {"id": active_id})
    settle(engine)
    with engine.begin() as connection:
        with panels.building(connection, rm.state(connection)["tenant_id"]) as view:
            assert view.latest(main.DynamicPipelineRun, "dynamic_pipeline_runs", source,
                scheduled=True, exclude_states=("COMPLETED", "HISTORICAL")) is None


def test_source_catalog_retains_sequential_head_and_refreshes_position_only_changes(fixture):
    engine, factory, _, source = fixture
    with factory() as session:
        original = main.DynamicPipelineRun(source_id=source, status='HISTORICAL', scheduled_restores=True)
        session.add(original); session.flush()
        queued = main.DynamicPipelineRun(source_id=source, status='SCHEDULED', scheduled_restores=True, restore_days=12)
        session.add(queued); session.flush()
        clone = main.DynamicPipelineRun(source_id=source, status='IN_PROGRESS', scheduled_restores=True,
            queue_position=original.id, restore_days=7)
        session.add(clone); session.commit()
        clone_id = clone.id
    settle(engine)
    def published():
        with engine.connect() as connection:
            return next(row for row in rm.published_payload(connection, 'ui/sources', 0)['items'] if row['id'] == source)
    with factory() as session:
        legacy = next(row for row in main.list_sources(session, compact=False) if row['id'] == source)
    assert legacy['pipeline_status'] == 'IN_PROGRESS' and legacy['pipeline_restore_days'] == 7
    assert published()['pipeline_status'] == legacy['pipeline_status']
    assert published()['pipeline_restore_days'] == legacy['pipeline_restore_days']
    panels.configure_reader(engine, 'sources', 0, promote=True)
    # No event is inserted and no numeric aggregate changes. The existing
    # durable metadata capture must still invalidate/rebuild the source DTO.
    with engine.begin() as connection:
        connection.execute(text('UPDATE dynamic_pipeline_runs SET queue_position=:position WHERE id=:id'),
            dict(position=clone_id + 100, id=clone_id))
    settle(engine)
    assert published()['pipeline_status'] == 'SCHEDULED'
    assert published()['pipeline_restore_days'] == 12
    statements = []
    def record(_c, _cu, sql, *_a):
        statements.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', record)
    try:
        with factory() as session:
            result = next(row for row in main.list_sources(session, compact=False) if row['id'] == source)
            assert result['pipeline_status'] == 'SCHEDULED' and result['pipeline_restore_days'] == 12
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    assert not any(' from dynamic_pipeline_runs' in sql or ' from objects' in sql for sql in statements)
