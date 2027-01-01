"""Emergency diagnostics stay administrative, never maintenance work."""
from datetime import timedelta
from contextlib import contextmanager
import io
import json
import zipfile

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import insert, select, text, update
from sqlalchemy.orm import Session
from sqlalchemy.orm import sessionmaker
from fastapi import HTTPException

from app import main, maintenance as m
from app.diagnostic_collection import Collector, maintenance_snapshot
from test_maintenance_http import http_runtime, client_for
from test_maintenance_postgres import postgres

PAR = 'https://objectstorage.test/p/private-test-token/n/ns/b/bucket/o/'
STATES = ['NORMAL', 'DRAINING', 'QUIESCENT', 'UPDATING', 'ERROR_PAUSED', 'PAUSED_AFTER_UPDATE', 'UNKNOWN']


def prepare(engine, state):
    with engine.begin() as connection:
        m.locked_control(connection)
    if state != 'NORMAL':
        m.enter(engine, actor='test', reason='diagnostic incident')
        with engine.begin() as connection:
            connection.execute(update(m.control).values(state=state))
    with engine.begin() as connection:
        connection.execute(insert(m.operations).values(id='d'*32, process_id='e'*32,
            component='HTTP GET /api/sources/{source_id}/inventory.csv', generation=0, started_at=m.now()))


def barrier(engine):
    with engine.connect() as connection:
        return {table.name: [tuple(row) for row in connection.execute(select(table))]
                for table in (m.control, m.runs, m.operations, m.participants)}


@pytest.mark.parametrize('state', STATES)
def test_complete_par_workflow_during_every_state_preserves_barrier_and_logs(http_runtime, monkeypatch, state):
    engine, root = http_runtime
    prepare(engine, state)
    before = barrier(engine)
    monkeypatch.setenv('RAIJIN_APPLICATION_LOG_REQUEST_FILE', str(root / 'request-log.json'))
    monkeypatch.setenv('RAIJIN_APPLICATION_LOG_RESULT_FILE', str(root / 'result-log.json'))
    def no_admission(*args, **kwargs):
        raise AssertionError('Diagnostics must not acquire a durable operation token')
    monkeypatch.setattr(m, 'admit', no_admission)
    client = client_for('ADMIN')
    assert client.get('/diagnostics').status_code == 200
    assert client.put('/api/admin/diagnostic-bundle/par', json={'par_url': PAR, 'prefix':'incident/'}).status_code == 200
    configuration = client.get('/api/admin/diagnostic-bundle')
    assert configuration.json()['configured'] is True and 'private-test-token' not in configuration.text
    assert not any(p['active'] for p in configuration.json()['telemetry_processes'])
    if state == 'NORMAL':
        with engine.begin() as connection:
            connection.execute(update(main.RuntimeSettings).values(raiju_transfer_timing_enabled=True))
        options = client.get('/api/admin/diagnostic-bundle').json()['telemetry_processes']
        assert {p['id'] for p in options if p['active']} == {'transfer', 'controller'}
    end = main.utcnow() - timedelta(seconds=2)
    interval = dict(start_at=(end - timedelta(hours=1)).isoformat(), end_at=end.isoformat())
    response = client.post('/api/admin/application-logs', json={**interval,
        'component':'all', 'level':'all', 'full_export':True})
    assert response.status_code == 202
    request_file = root / 'request-log.json'
    assert json.loads(request_file.read_text())['full_export']
    request_file.unlink()  # Emulate the independently running host collector.
    log = b'collected while maintenance was blocked\n'
    timing = b'2026-12-20T22:00:00.123456789Z RAIJU_TRANSFER_TIMING {"source_id":24}\n'
    excluded = b'2026-12-20T22:00:01Z RAIJIN_REPLAN_TIMING {"source_id":24}\n'
    (root / 'bundle.log').write_bytes(log + (timing + excluded if state == 'NORMAL' else b''))
    (root / 'application.log').write_bytes(b'bounded log preview')
    (root / 'bundle-result.json').write_text(json.dumps(dict(status='SUCCEEDED',
        component='all', level='all', full_export=True, truncated=False,
        **{'from': interval['start_at'], 'until': interval['end_at'], 'collected_at':main.utcnow().isoformat()})))
    assert client.get('/api/admin/application-logs?bundle=true&include_content=false').json()['available']
    assert client.get('/api/admin/application-logs/download').content == b'bounded log preview'
    uploaded = []
    monkeypatch.setattr(main, 'diagnostic_par_preflight', lambda *args: None)
    def broken_optional(*args, **kwargs):
        raise RuntimeError(PAR)  # Provider details/credentials must not leak.
    monkeypatch.setattr(main, 'list_sources', broken_optional)
    class Accepted:
        def __enter__(self): return self
        def __exit__(self, *args): return None
        def getcode(self): return 200
    def upload(request, *, timeout):
        assert timeout == 90 and hasattr(request.data, 'read')
        uploaded.append(request.data.read())
        # Statistics locks were released BEFORE the network upload.
        with engine.connect() as connection:
            assert connection.execute(select(m.control.c.state)).scalar_one() == state
        return Accepted()
    monkeypatch.setattr(main, 'urlopen', upload)
    if state == 'NORMAL':
        for invalid in (['audit'], ['../../secret'], ['transfer', 'transfer']):
            assert client.post('/api/admin/diagnostic-bundle', json={
                **interval, 'telemetry_processes':invalid}).status_code == 409
        assert not uploaded
        interval['telemetry_processes'] = ['transfer']
    response = client.post('/api/admin/diagnostic-bundle', json=interval)
    assert response.status_code == 200, response.text
    assert response.json()['uploaded'] and response.json()['partial']
    assert 'sources.json' in response.json()['unavailable_datasets']
    with zipfile.ZipFile(io.BytesIO(uploaded[0])) as archive:
        assert archive.read('application-log.txt') == log
        manifest = json.loads(archive.read('manifest.json'))
        if state == 'NORMAL':
            assert archive.read('telemetry/transfer.log') == timing
            assert 'telemetry/transfer.log' in manifest['contains']
            assert 'telemetry/controller.log' not in archive.namelist()
            assert response.json()['telemetry_samples'] == manifest['telemetry_samples'] == {'transfer':1}
        assert manifest['partial'] and 'sources.json' in manifest['unavailable_datasets']
        assert 'async-read-metadata.json' in manifest['contains']
        assert 'available' in json.loads(archive.read('async-read-metadata.json'))
        assert json.loads(archive.read('sources.json'))['available'] is False
        errors = archive.read('collection-errors.json')
        assert b'private-test-token' not in errors
        assert all(b'private-test-token' not in archive.read(name)
                   for name in archive.namelist() if name.endswith('.json'))
        evidence = json.loads(archive.read('maintenance.json'))
        assert evidence['control']['state'] == state and len(evidence['operations']) == 1
    assert not (root / 'bundle.log').exists()
    assert client.delete('/api/admin/diagnostic-bundle/par?confirm=true').status_code == 200
    assert client.put('/api/admin/diagnostic-bundle/par', json={'par_url': PAR, 'prefix':'renewed/'}).status_code == 200
    assert barrier(engine) == before


def test_bundle_bounds_independent_lane_measurements(http_runtime):
    engine, root = http_runtime
    at = main.utcnow()
    with engine.begin() as connection:
        connection.execute(main.raiju_throughput.points.insert(), [
            dict(observed_at=at-timedelta(seconds=5*i), mbps=100, rates=raw)
            for i,raw in enumerate(['{"12345:67890":80}', '{"12345:67890":120}', '{"private-key":20}'])])
        connection.execute(insert(main.RuntimeLaneMeasurement), [
            dict(observed_at=at-timedelta(seconds=20*i), aggregate_mbps=i, active_workers=6)
            for i in range(1001)])
    log = root/'sample.log'
    log.write_text('test', encoding='utf-8')
    archive_path = root/'sample.zip'
    with Session(engine) as session:
        main.build_diagnostic_bundle(session, app_logs={}, log_path=log, archive_path=archive_path)
    with zipfile.ZipFile(archive_path) as archive:
        name = 'runtime-lane-measurements.json'
        assert name in json.loads(archive.read('manifest.json'))['contains']
        data = json.loads(archive.read(name))
        body = archive.read('raiju-display-samples.json')
        assert 'express-production.json' in json.loads(archive.read('manifest.json'))['contains']
        assert json.loads(archive.read('express-production.json'))['available']
        assert json.loads(archive.read('express-admission-timeline.json'))['available']
        for name in ('express-planning.json', 'express-active-items.json', 'transfer-active-leases.json',
                     'raiju-limits.json', 'raiju-controller.json', 'raiju-batches.json', 'express-capacity.json'):
            assert name in json.loads(archive.read('manifest.json'))['contains']
            assert json.loads(archive.read(name))['available']
        decisions = json.loads(archive.read('raiju-scheduling.json'))
        assert decisions['available'] and decisions['coverage']['limit'] == 250
        assert json.loads(archive.read('raiju-dispatches.json'))['available']
        assert json.loads(archive.read('raiju-wave-samples.json'))['available']
        assert json.loads(archive.read('restore-risk-decisions.json'))['safety_seconds'] == 3600
        assert b'12345:67890' not in body and b'private-key' not in body
        latest, prior, invalid = json.loads(body)['rows']
        assert latest['workers'] == [{'attempt':1, 'mbps':80}]
        assert latest['interval_seconds']==5 and latest['finished_estimate_mbps']==20
        assert prior['workers'][0]['attempt']==1 and prior['active_exceeds_total']
        assert not invalid['valid']
    assert data['coverage']['more'] and len(data['rows']) == 1000
    assert [row['aggregate_mbps'] for row in data['rows']] == list(range(1000))
    assert set(data['rows'][0]) == {'id', 'observed_at', 'aggregate_mbps', 'active_workers'}


@pytest.mark.parametrize('preparation', [False, True])
def test_bundle_includes_global_reader_metadata_without_snapshot_body(http_runtime, monkeypatch, preparation):
    from app import console_read_facts as facts,console_read_models as models
    monkeypatch.setattr(main.express_priority, 'PREPARATION_SCOPE', 'private-route')
    monkeypatch.setattr(main.express_priority, 'PREPARATION_OPERATOR_APPROVED', preparation)
    engine,root=http_runtime
    boot_id='12345678-1234-4567-89ab-123456789abc'
    monkeypatch.setattr(main, 'boot_identity', lambda: boot_id)
    for table in (models.control,models.routes,models.snapshots,facts.panel_jobs):table.create(engine,checkfirst=True)
    now=main.utcnow()
    with engine.begin() as connection:
        connection.execute(models.control.insert().values(id=1,tenant_id='physical',capture_tenant_id='logical',
            capture_enabled=True,baseline_complete=True,state='SHADOW',generation='a'*32,version=42,updated_at=now))
        connection.execute(models.routes.insert().values(tenant_id='logical',route='operations',scope_id=0,
            enabled=True,verified_version=40,verified_at=now))
        connection.execute(models.snapshots.insert().values(tenant_id='physical',scope_type='ui/operations',scope_id=0,
            generation='a'*32,contract_version=models.CONTRACT_VERSION,version=41,computed_at=now,
            payload_json='private snapshot payload'))
    log=root/'small-diagnostic.log';log.write_text('test log',encoding='utf-8')
    archive_path=root/'test-diagnostic.zip'
    with Session(engine) as session:
        _,metadata=main.build_diagnostic_bundle(session,app_logs={'status':'SUCCEEDED'},log_path=log,archive_path=archive_path)
    with zipfile.ZipFile(archive_path) as archive:
        runtime = json.loads(archive.read('runtime.json'))
        assert runtime['boot_id'] == boot_id
        assert runtime['express_pilot_enabled'] is False
        assert runtime['express_restore_index'] == 'UNCONFIRMED'
        absent = dict(state='ABSENT', revision=0)
        assert runtime['express_grants'] == dict(preparation=absent, dispatch=absent, multipart_reserved=False)
        assert runtime['express_preparation_enabled'] is preparation
        assert 'private-route' not in str(runtime)
        manifest=json.loads(archive.read('manifest.json'))
        assert 'async-read-metadata.json' in manifest['contains']
        assert 'async-read-metadata.json' not in metadata['unavailable_datasets']
        raw=archive.read('async-read-metadata.json')
        assert b'private snapshot payload' not in raw
        report=json.loads(raw)
        operations=next(row for row in report['panels'] if row['family']=='operations')
        assert operations['route_policy']=='ON' and operations['snapshot_version']==41
        assert operations['snapshot_generation_matches'] and operations['snapshot_contract_matches']


def test_bundle_survives_unavailable_async_metadata_without_leaking_error(http_runtime,monkeypatch):
    from app import diagnostic_async_reads
    engine,root=http_runtime
    def fail(_session):raise RuntimeError('private-test-token')
    monkeypatch.setattr(diagnostic_async_reads,'snapshot',fail)
    log=root/'small-diagnostic.log';log.write_text('test log',encoding='utf-8')
    archive_path=root/'partial-diagnostic.zip'
    with Session(engine) as session:
        _,metadata=main.build_diagnostic_bundle(session,app_logs={'status':'SUCCEEDED'},log_path=log,archive_path=archive_path)
    assert metadata['partial'] and 'async-read-metadata.json' in metadata['unavailable_datasets']
    with zipfile.ZipFile(archive_path) as archive:
        assert json.loads(archive.read('async-read-metadata.json'))['available'] is False
        assert json.loads(archive.read('runtime.json'))['service_version']
        assert b'private-test-token' not in archive.read('collection-errors.json')


def test_diagnostics_do_not_bypass_authentication_roles_csrf_or_allow_other_operations(http_runtime):
    engine, root = http_runtime
    prepare(engine, 'ERROR_PAUSED')
    before = barrier(engine)
    anonymous = TestClient(main.app)
    page = anonymous.get('/diagnostics', follow_redirects=False)
    assert page.status_code == 303 and page.headers['location'] == '/login?diagnostics=1'
    for method, path in m.DIAGNOSTIC_REQUESTS:
        assert anonymous.request(method, path, json={}).status_code == 401
        for role in ('VIEWER',):
            assert client_for(role).request(method, path, json={}).status_code == 403
        if method not in ('GET', 'HEAD'):
            assert client_for('ADMIN').request(method, path, json={}, headers={'x-raijin-csrf-token':'wrong'}).status_code == 403
    assert client_for('VIEWER').get('/diagnostics').status_code == 403
    assert client_for('OPERATOR').get('/diagnostics').status_code == 200
    assert client_for('ADMIN').post('/api/sources', json={}).status_code == 423
    assert barrier(engine) == before


def test_single_flight_and_log_validation_still_apply_in_maintenance(http_runtime):
    engine, _ = http_runtime
    prepare(engine, 'UPDATING')
    before = barrier(engine)
    client = client_for('ADMIN')
    end = main.utcnow() - timedelta(seconds=2)
    payload = dict(start_at=(end - timedelta(hours=1)).isoformat(), end_at=end.isoformat())
    assert main.DIAGNOSTIC_BUNDLE_LOCK.acquire(blocking=False)
    try:
        response = client.post('/api/admin/diagnostic-bundle', json=payload)
        assert response.status_code == 409 and 'já está' in response.json()['detail']
    finally:
        main.DIAGNOSTIC_BUNDLE_LOCK.release()
    # Absent/stale logs are not silently uploaded merely because maintenance is active.
    assert client.post('/api/admin/diagnostic-bundle', json=payload).status_code == 409
    assert barrier(engine) == before


def test_exception_is_exact_not_an_admin_prefix_bypass():
    for method, path in m.DIAGNOSTIC_REQUESTS:
        assert not m.request_requires_admission(path, method)
    for path in ['/api/admin/diagnostic-bundle/extra', '/api/admin/application-logs-extra',
                 '/api/admin/users', '/api/sources', '/api/admin/diagnostic-bundle/par']:
        assert m.request_requires_admission(path, 'POST')


def test_index_lookup_error_preserves_runtime_and_other_evidence(postgres, monkeypatch):
    from app import express_restore_index

    def lookup_failure(connection):
        connection.exec_driver_sql("SELECT 1/0")

    with Session(postgres) as session:
        assert express_restore_index.bundle_status(session) == 'MISSING'
        monkeypatch.setattr(express_restore_index, 'status', lookup_failure)
        capture = Collector(session)
        result = capture.get('runtime.json', lambda: dict(
            index=express_restore_index.bundle_status(session), other=session.scalar(select(1))))
        assert result == dict(index='UNCONFIRMED', other=1)
        assert not capture.errors


@pytest.mark.parametrize('table', ['express_dispatch_control', 'express_multipart_window_reservations'])
def test_locked_grant_table_preserves_runtime_and_other_evidence(postgres, table):
    from app import express_grant_observation
    from app.express_window_reservation import reservation
    from app.express_authorization import grants
    from app.express_dispatch_control import dispatch_control

    grants.create(postgres, checkfirst=True)
    dispatch_control.create(postgres, checkfirst=True)
    reservation.create(postgres, checkfirst=True)
    with postgres.connect() as blocker, Session(postgres) as session:
        blocker.exec_driver_sql(f'LOCK {table} IN ACCESS EXCLUSIVE MODE')
        capture = Collector(session)
        result = capture.get('runtime.json', lambda: dict(
            express_grants=express_grant_observation.bundle_snapshot(session),
            other=session.scalar(select(1))))
        assert result == dict(express_grants=None, other=1)
        assert express_grant_observation.observe(postgres) is None
        assert not capture.errors
    assert express_grant_observation.observe(postgres)['dispatch']['state'] == 'ABSENT'


def test_optional_locked_postgres_dataset_does_not_abort_following_evidence(postgres):
    with postgres.begin() as connection:
        connection.exec_driver_sql('CREATE TABLE diagnostic_blocked_fixture (id INTEGER)')
    blocker = postgres.connect()
    try:
        blocker.exec_driver_sql('LOCK diagnostic_blocked_fixture IN ACCESS EXCLUSIVE MODE')
        with Session(postgres) as session:
            capture = Collector(session)
            failed = capture.get('blocked.json', lambda: session.execute(text('SELECT * FROM diagnostic_blocked_fixture')).all())
            assert not failed['available'] and failed['reason'] == 'DIAGNOSTIC_DATASET_UNAVAILABLE'
            assert not session.in_transaction()
            assert capture.get('next.json', lambda: {'answer':session.scalar(text('SELECT 42'))}) == {'answer':42}
            assert not session.in_transaction() and list(capture.errors) == ['blocked.json']
    finally:
        blocker.close()


def test_maintenance_evidence_never_calls_status_or_recovers_an_operation(postgres, monkeypatch):
    m.enter(postgres, actor='test', reason='keep held')
    with postgres.begin() as connection:
        connection.execute(insert(m.operations).values(id='a'*32, process_id='b'*32,
            component='HTTP READONLY v1 /api/sources/{source_id}/inventory.csv', generation=0, started_at=m.now()))
    before = barrier(postgres)
    monkeypatch.setattr(m, 'status', lambda *args, **kwargs: pytest.fail('Diagnostics must not reconcile maintenance'))
    with Session(postgres) as session:
        result = Collector(session).get('maintenance.json', lambda: maintenance_snapshot(session))
    assert result['available'] and result['control']['state'] == 'DRAINING'
    assert len(result['operations']) == 1 and barrier(postgres) == before


def test_required_diagnostic_configuration_queries_are_bounded_too(postgres, monkeypatch):
    monkeypatch.setattr(main, 'SessionLocal', sessionmaker(bind=postgres))
    with postgres.begin() as connection:
        connection.exec_driver_sql('CREATE TABLE diagnostic_configuration_fixture (id INTEGER)')
    blocker = postgres.connect()
    try:
        blocker.exec_driver_sql('LOCK diagnostic_configuration_fixture IN ACCESS EXCLUSIVE MODE')
        with pytest.raises(HTTPException) as raised:
            with contextmanager(main.get_diagnostic_session)() as session:
                assert session.scalar(text('SHOW statement_timeout')) == '2s'
                assert session.scalar(text('SHOW lock_timeout')) == '250ms'
                session.execute(text('SELECT * FROM diagnostic_configuration_fixture'))
        assert raised.value.status_code == 503
        assert 'manutenção' in raised.value.detail
    finally:
        blocker.close()
