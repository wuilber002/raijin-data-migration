"""Actual request-path evidence is bounded and carries no scope identifiers."""
import json
import zipfile

from fastapi import HTTPException
from fastapi.responses import JSONResponse
from sqlalchemy.orm import Session

from app import main
from test_maintenance_http import client_for,http_runtime


def test_http_evidence_distinguishes_persisted_waiting_and_legacy_without_ids(http_runtime,monkeypatch):
    engine,_=http_runtime
    with Session(engine) as session:
        project=main.MigrationProject(name='private project')
        session.add(project);session.commit();project_id=project.id
    phase={'value':'persisted'}
    def read_projection(*_args,**_kwargs):
        if phase['value']=='persisted':return {'marker':'value'}
        if phase['value']=='waiting':return JSONResponse(status_code=202,content={'raijin_async_read':{'state':'WAITING'}})
        if phase['value']=='error':raise HTTPException(status_code=503,detail='unavailable')
        return None
    monkeypatch.setattr(main.console_read_admission,'read_projection',read_projection)
    monkeypatch.setattr(main.console_read_admission,'try_admit',lambda *_args:True)
    from app import console_operations_metrics
    original_current=main.console_read_panels.current
    monkeypatch.setattr(console_operations_metrics,'build',lambda *_args:{'marker':'on-demand'})
    with main.API_TIMING_LOCK:
        previous=list(main.API_TIMING_SAMPLES);main.API_TIMING_SAMPLES.clear()
    try:
        client=client_for('ADMIN')
        assert client.get('/api/operations?token=should-not-appear').status_code==200
        assert client.get(f'/api/operations?project_id={project_id}').status_code==200
        phase['value']='waiting'
        assert client.get('/api/transfer-queue?managed_read=true').status_code==202
        phase['value']='legacy'
        monkeypatch.setattr(main.console_read_admission,'try_admit',lambda *_args:False)
        assert client.get('/api/operations?managed_read=true').status_code==202
        monkeypatch.setattr(main.console_read_admission,'try_admit',lambda *_args:True)
        assert client.get('/api/transfer-queue?operational=true').status_code==200
        monkeypatch.setattr(main.console_read_panels,'current',lambda _session:object())
        assert client.get('/api/operations').status_code==200
        monkeypatch.setattr(main.console_read_panels,'current',original_current)
        phase['value']='error'
        for path in main._DIAGNOSTIC_GLOBAL_PANELS:
            assert client.get(path).status_code==503
            if path != '/api/observability':
                assert client.get(f'{path}?project_id={project_id}').status_code==503
        assert client.get('/api/operations?project_id=987654').status_code==404
        evidence=main.api_latency_snapshot()
    finally:
        with main.API_TIMING_LOCK:
            main.API_TIMING_SAMPLES.clear();main.API_TIMING_SAMPLES.extend(previous)
    rows={(row['path'],row['scope'],row['mode']):row for row in evidence['reader_paths']}
    assert rows[('/api/operations','GLOBAL','PERSISTED')]['requests']==1
    assert rows[('/api/operations','PROJECT','PERSISTED')]['requests']==1
    assert rows[('/api/transfer-queue','GLOBAL','WAITING')]['requests']==1
    assert rows[('/api/operations','GLOBAL','WAITING')]['requests']==1
    assert rows[('/api/operations','GLOBAL','PROJECTED_ON_DEMAND')]['requests']==1
    assert rows[('/api/transfer-queue','GLOBAL','LEGACY')]['requests']==1
    assert rows[('/api/operations','UNKNOWN','UNCLASSIFIED')]['errors']==1
    for path in main._DIAGNOSTIC_GLOBAL_PANELS:
        assert rows[(path,'GLOBAL','UNCLASSIFIED')]['errors']==1
        if path != '/api/observability':
            assert rows[(path,'PROJECT','UNCLASSIFIED')]['errors']==1
    failures = [s for s in evidence['global_panel_samples'] if s['status_code'] >= 400]
    assert sorted((s['path'], s['status_code'], s['reader_mode']) for s in failures) == sorted(
        (path, 503, 'UNCLASSIFIED') for path in main._DIAGNOSTIC_GLOBAL_PANELS)
    assert 'project_id' not in str(evidence)
    assert 'private project' not in str(evidence) and 'should-not-appear' not in str(evidence)
    assert not any('project_id' in sample or 'source_id' in sample for sample in evidence['samples'])


def test_remaining_global_panels_report_actual_reader(http_runtime, monkeypatch):
    paths = ['/api/active-operations', '/api/discovery-queue', '/api/deep-audits', '/api/observability']
    client = client_for('ADMIN')
    with main.API_TIMING_LOCK:
        previous = list(main.API_TIMING_SAMPLES)
        main.API_TIMING_SAMPLES.clear()
    try:
        for mode in ('PERSISTED', 'WAITING', 'LEGACY'):
            result = {'items': []} if mode == 'PERSISTED' else (
                main.console_read_admission.pending() if mode == 'WAITING' else None)
            monkeypatch.setattr(main.console_read_admission, 'read_projection', lambda *a, **kw: result)
            for path in paths:
                response = client.get(path)
                assert response.status_code == (202 if mode == 'WAITING' else 200), path
        monkeypatch.setattr(main.console_read_admission, 'try_admit', lambda *a: False)
        for path in paths:
            assert client.get(path + '?managed_read=true').status_code == 202
        rows = main.api_latency_snapshot()['reader_paths']
    finally:
        with main.API_TIMING_LOCK:
            main.API_TIMING_SAMPLES.clear()
            main.API_TIMING_SAMPLES.extend(previous)
    assert {(r['path'], r['scope'], r['mode']): r['requests'] for r in rows} == {
        (path, 'GLOBAL', mode): count for path in paths
        for mode, count in [('PERSISTED', 1), ('WAITING', 2), ('LEGACY', 1)]}


def test_timeline_anonymous_paths(http_runtime, monkeypatch):
    from app import console_flight_private_reader as reader
    engine, _ = http_runtime
    with Session(engine) as session:
        session.add(main.Source(id=24, name='private-source', s3_bucket='test',
                                destination_bucket='dest', aws_region='us-east-1'))
        session.commit()
    client = client_for('ADMIN')
    path = '/api/flight-board?managed_read=true'
    monkeypatch.setattr(reader, 'read', lambda *a, **kw: None)
    monkeypatch.setattr(main.console_read_admission, 'try_admit', lambda *_: False)
    with main.API_TIMING_LOCK:
        previous = list(main.API_TIMING_SAMPLES)
        main.API_TIMING_SAMPLES.clear()
    try:
        assert client.get(path+'&run_id=987654').status_code == 202
        assert client.get(path+'&source_id=24&run_id=987654&published_only=true').status_code == 409
        monkeypatch.setattr(main.console_read_admission, 'try_admit', lambda *_: True)
        assert client.get(path).status_code == 200
        monkeypatch.setattr(reader, 'read', lambda *a, **kw: {'waves': []})
        assert client.get(path+'&source_id=24').status_code == 200
        def unavailable(*a, **kw):
            raise HTTPException(status_code=503)
        monkeypatch.setattr(reader, 'read', unavailable)
        assert client.get(path+'&run_id=987654').status_code == 503
        evidence = main.api_latency_snapshot()
    finally:
        with main.API_TIMING_LOCK:
            main.API_TIMING_SAMPLES.clear()
            main.API_TIMING_SAMPLES.extend(previous)
    rows = {(row['scope'], row['mode']): row['errors'] for row in evidence['reader_paths']
            if row['path'] == '/api/flight-board'}
    assert rows == {('RUN','WAITING'):0, ('SOURCE_RUN','DISABLED'):1, ('GLOBAL','LEGACY'):0,
                    ('SOURCE','PERSISTED'):0, ('RUN','PERSISTED'):1}
    assert all(value not in str(evidence) for value in ('private-source','run_id','source_id','987654'))


def test_source_read_paths_are_anonymous_and_separate_waits_from_calculations(http_runtime,monkeypatch):
    from app import console_pipeline_history
    engine,_=http_runtime
    with Session(engine) as session:
        session.add(main.Source(id=24,name='private-source',s3_bucket='test',destination_bucket='dest',aws_region='us-east-1'))
        session.commit()
    monkeypatch.setattr(main.console_read_admission,'read_projection',lambda *_a,**_kw:None)
    monkeypatch.setattr(console_pipeline_history,'read',lambda *_a,**_kw:None)
    monkeypatch.setattr(main.console_read_admission,'try_admit',lambda *_:False)
    with main.API_TIMING_LOCK:
        previous=list(main.API_TIMING_SAMPLES);main.API_TIMING_SAMPLES.clear()
    client=client_for('ADMIN')
    paths=['waves/preview?max_bytes=100&prefix=private-prefix','waves/dynamic-preview?restore_days=3',
           'pipeline-history?operational=true','waves?published_only=false']
    def read(path):
        return client.get('/api/sources/24/'+path+'&managed_read=true')
    try:
        # Unknown coverage blocks automatic reads before SQL admission.
        assert read('waves?automatic_totals=true').status_code==409
        unavailable=read(paths[1])
        assert unavailable.status_code==409
        assert unavailable.headers['X-Raijin-Error-Code']=='DYNAMIC_PREVIEW_UNAVAILABLE'
        with Session(engine) as session:
            session.get(main.Source,24).discovery_inventory_objects=0
            session.commit()
        for path in paths:
            waiting=read(path)
            assert waiting.status_code==202 and 'X-Raijin-Reader-Mode' not in waiting.headers
        monkeypatch.setattr(main.console_read_admission,'try_admit',lambda *_:True)
        for path in paths[:3]:
            result=read(path)
            assert result.status_code==200
            assert result.headers.get('X-Raijin-Reader-Mode')==('OPERATIONAL' if path==paths[2] else None)
        monkeypatch.setattr(main.console_read_admission,'read_projection',lambda *_a,**_kw:
            dict(items=[],read_model=dict(version=1,availability='CURRENT')))
        waves=read(paths[3])
        assert waves.status_code==200 and waves.headers['X-Raijin-Reader-Mode']=='PERSISTED'
        evidence=main.api_latency_snapshot()
    finally:
        client.close()
        with main.API_TIMING_LOCK:
            main.API_TIMING_SAMPLES.clear();main.API_TIMING_SAMPLES.extend(previous)
    rows={(r['path'],r['scope'],r['mode']) for r in evidence['reader_paths']}
    assert ('/api/sources/:id/waves','SOURCE','TOTALS_SKIPPED') in rows
    assert 'automatic_totals' not in str(evidence)
    for path,mode in zip(paths,['MANAGED_PREVIEW','MANAGED_PREVIEW','OPERATIONAL','PERSISTED']):
        route='/api/sources/:id/'+path.split('?')[0]
        assert (route,'SOURCE','WAITING') in rows and (route,'SOURCE',mode) in rows
    assert all(key not in str(evidence) for key in ('private-prefix','private-source','/sources/24/'))


def test_wave_pages_distinguish_project_wait_and_source_headers(http_runtime,monkeypatch):
    engine,_=http_runtime
    with Session(engine) as session:
        project=main.MigrationProject(name='private-project')
        session.add(main.Source(id=24,name='private-source',migration_project=project,
                                s3_bucket='bucket',destination_bucket='dest',aws_region='us-east-1'))
        session.commit()
        pid=project.id
    with main.API_TIMING_LOCK:
        previous=list(main.API_TIMING_SAMPLES);main.API_TIMING_SAMPLES.clear()
    client=client_for('ADMIN')
    try:
        path=f'/api/migration-projects/{pid}/waves?operational=true&managed_read=true&limit=100&source_id=24'
        monkeypatch.setattr(main.console_read_admission,'try_admit',lambda *_:False)
        assert client.get(path).status_code==202
        monkeypatch.setattr(main.console_read_admission,'try_admit',lambda *_:True)
        assert client.get(path).status_code==200
        assert client.get('/api/sources/24/waves/heads?after_id=8888&limit=101').status_code==200
        assert client.get('/api/sources/24/waves/heads').status_code==200
        evidence=main.api_latency_snapshot()
    finally:
        client.close()
        with main.API_TIMING_LOCK:
            main.API_TIMING_SAMPLES.clear();main.API_TIMING_SAMPLES.extend(previous)
    assert {(r['path'],r['scope'],r['mode']) for r in evidence['reader_paths']} == {
        ('/api/migration-projects/:id/waves','PROJECT','WAITING'),
        ('/api/migration-projects/:id/waves','PROJECT','OPERATIONAL'),
        ('/api/sources/:id/waves/heads','SOURCE','OPERATIONAL'),
        ('/api/sources/:id/waves/heads','SOURCE','LEGACY')}
    assert not any(v in str(evidence) for v in ('private-project','private-source','/sources/24/','after_id','source_id'))


def test_report_cost_and_closure_paths_distinguish_no_work_from_computation(http_runtime, monkeypatch):
    from collections import deque
    from types import SimpleNamespace
    from app import console_cost_parent_reads, console_source_report_pages

    engine, _ = http_runtime
    with Session(engine) as session:
        session.add(main.MigrationProject(id=42, name='private-project'))
        session.add(main.Source(id=24, name='private-source', s3_bucket='test',
                                destination_bucket='dest', aws_region='us-east-1'))
        session.commit()
    monkeypatch.setattr(main, 'API_TIMING_SAMPLES', deque(maxlen=2000))
    monkeypatch.setattr(main, 'cost_estimation_enabled_for_read', lambda *_: True)
    monkeypatch.setattr(main, 'cost_settings_for_read', lambda *_: SimpleNamespace(cost_estimation_enabled=True))
    monkeypatch.setattr(main.console_read_admission, 'try_admit', lambda *_: False)
    monkeypatch.setattr(main.console_read_panels, 'read', lambda *a, **kw: None)
    monkeypatch.setattr(console_cost_parent_reads, 'read', lambda *a, **kw: None)
    monkeypatch.setattr(console_source_report_pages, 'read', lambda *a, **kw: None)
    client = client_for('ADMIN')
    for prefix in ('/api/sources/24', '/api/waves/13'):
        path = prefix + '/cost-estimate'
        assert client.get(path+'?persisted_only=true').json() == {'summary_available': False}
        assert client.get(path+'?managed_read=true').status_code == 202
    assert client.get('/api/sources/24/report').status_code == 200
    assert client.get('/api/waves/13/report?managed_read=true').status_code == 202
    assert client.get('/api/migration-projects/42/closure-preview?managed_read=true').status_code == 202
    monkeypatch.setattr(console_cost_parent_reads, 'read', lambda *a, **kw: {'summary': True})
    assert client.get('/api/sources/24/cost-estimate?persisted_only=true').status_code == 200
    evidence = main.api_latency_snapshot()
    assert not evidence['global_panel_samples']
    assert {(s['path'], s['reader_scope'], s['reader_mode']) for s in evidence['samples']} == {
        ('/api/sources/:id/cost-estimate', 'SOURCE', 'SUMMARY_MISS'),
        ('/api/sources/:id/cost-estimate', 'SOURCE', 'WAITING'),
        ('/api/sources/:id/cost-estimate', 'SOURCE', 'PERSISTED'),
        ('/api/waves/:id/cost-estimate', 'WAVE', 'SUMMARY_MISS'),
        ('/api/waves/:id/cost-estimate', 'WAVE', 'WAITING'),
        ('/api/waves/:id/report', 'WAVE', 'WAITING'),
        ('/api/sources/:id/report', 'SOURCE', 'LEGACY'),
        ('/api/migration-projects/:id/closure-preview', 'PROJECT', 'WAITING')}
    assert not any(s in str(evidence) for s in ('private-', '/24/', '/13/', '/42/', 'persisted_only'))


def test_unclassified_request_is_not_assumed_to_be_legacy():
    with main.API_TIMING_LOCK:
        previous=list(main.API_TIMING_SAMPLES);main.API_TIMING_SAMPLES.clear()
        main.API_TIMING_SAMPLES.append(dict(at='2026-12-19T00:00:00+00:00',method='GET',path='/api/operations',
            status_code=503,elapsed_ms=25.0))
    try: evidence=main.api_latency_snapshot()
    finally:
        with main.API_TIMING_LOCK:
            main.API_TIMING_SAMPLES.clear();main.API_TIMING_SAMPLES.extend(previous)
    assert evidence['reader_paths']==[dict(path='/api/operations',scope='UNKNOWN',mode='UNCLASSIFIED',
        requests=1,errors=1,first_at='2026-12-19T00:00:00+00:00',last_at='2026-12-19T00:00:00+00:00',
        mean_ms=25.0,p95_ms=25.0)]


def test_bundle_contains_grouped_reader_paths(http_runtime):
    engine,root=http_runtime
    with main.API_TIMING_LOCK:
        previous=list(main.API_TIMING_SAMPLES);main.API_TIMING_SAMPLES.clear()
        main.API_TIMING_SAMPLES.append(dict(at='2026-12-19T00:00:00+00:00',method='GET',path='/api/operations',
            status_code=200,elapsed_ms=12.0,reader_mode='PERSISTED',reader_scope='GLOBAL'))
    try:
        log=root/'reader-paths.log';log.write_text('test log',encoding='utf-8')
        archive_path=root/'reader-paths.zip'
        with Session(engine) as session:
            main.build_diagnostic_bundle(session,app_logs={'status':'SUCCEEDED'},log_path=log,archive_path=archive_path)
        with zipfile.ZipFile(archive_path) as archive:
            evidence=json.loads(archive.read('api-latency.json'))
            assert evidence['reader_paths']==[dict(path='/api/operations',scope='GLOBAL',mode='PERSISTED',
                requests=1,errors=0,first_at='2026-12-19T00:00:00+00:00',last_at='2026-12-19T00:00:00+00:00',
                mean_ms=12.0,p95_ms=12.0)]
            assert 'restart clears history' in evidence['reader_paths_note']
    finally:
        with main.API_TIMING_LOCK:
            main.API_TIMING_SAMPLES.clear();main.API_TIMING_SAMPLES.extend(previous)
def test_bundle_keeps_global_panel_samples_outside_general_slice(monkeypatch):
    from collections import deque
    from app import main

    common = dict(at='2026-12-19T00:00:00+00:00', method='GET', status_code=200,
                  elapsed_ms=10, reader_mode='PERSISTED')
    global_read = dict(common, path='/api/operations', reader_scope='GLOBAL')
    project_read = dict(common, path='/api/operations', reader_scope='PROJECT')
    recent = dict(common, path='/api/sources/:id/waves', reader_scope='SOURCE')
    monkeypatch.setattr(main, 'API_TIMING_SAMPLES', deque([global_read, project_read, recent], maxlen=2000))
    bundle = main.api_latency_snapshot(limit=1)
    assert bundle['timing_started_at'] == main.API_TIMING_STARTED_AT
    assert bundle['timing_started_at'] <= bundle['captured_at']
    assert bundle['samples'] == [recent]
    assert bundle['global_panel_samples'] == [global_read]
    assert not bundle['sample_ring_full']
    monkeypatch.setattr(main, 'API_TIMING_SAMPLES', deque([global_read, recent], maxlen=2))
    full = main.api_latency_snapshot(limit=1)
    assert full['sample_ring_full'] and full['oldest_retained_at'] == global_read['at']
