from sqlalchemy.orm import Session
import json

from test_maintenance_http import http_runtime, client_for
from app import main, aws_permission_jobs


def test_operational_certification_progress_is_scoped_and_never_infers_success(http_runtime):
    engine, _ = http_runtime
    with Session(engine) as session:
        project = main.MigrationProject(name='Certification progress')
        other = main.MigrationProject(name='Different project')
        source = main.Source(name='archive', s3_bucket='archive', aws_region='us-east-1',
                             destination_bucket='destination', migration_project=project)
        session.add_all([source, other]); session.flush()
        wave = main.Wave(source_id=source.id, name='certification', max_bytes=1,
                         restore_days=3, restore_tier='BULK', status='RESTORE_REQUESTED',
                         planner_mode='PERMISSION_OPERATIONAL')
        session.add(wave); session.flush()
        session.add(main.RestoreAttempt(wave_id=wave.id, aws_region='us-east-1',
                                        job_id='job-123', job_status='Active'))
        session.commit()
        project_id, other_id, wave_id = project.id, other.id, wave.id
    client = client_for('VIEWER')
    path = f'/api/migration-projects/{project_id}/aws-operational-certifications/{wave_id}'
    response = client.get(path)
    assert response.status_code == 200
    assert response.json()['batch_job_id'] == 'job-123'
    assert response.json()['certified'] is False
    assert response.json()['terminal'] is False
    assert client.get(f'/api/migration-projects/{other_id}/aws-operational-certifications/{wave_id}').status_code == 404
    with Session(engine) as session:
        session.get(main.Wave, wave_id).status = 'FAILED'
        session.commit()
    stream = client.get(path + '/stream')
    assert stream.status_code == 200
    assert 'event: certification' in stream.text and '"terminal":true' in stream.text
    assert '"certified":false' in stream.text
    with Session(engine) as session:
        session.add(main.Event(id=991, wave_id=wave_id, kind='BATCH_OPERATION_PERMISSION_CERTIFIED',
                               message='Batch completion accepted'))
        session.commit()
    historical = client.get(path).json()
    assert historical['evidence_recorded'] and historical['context_current'] is None
    assert not historical['certified']
    with Session(engine) as session:
        wave = session.get(main.Wave, wave_id)
        fingerprint = main.aws_permission_probe_fingerprint(wave.source)
        session.add(main.Event(id=992, wave_id=wave_id, kind='PERMISSION_PREFLIGHT_RESTORE_QUEUED',
                               message=f'permission_context_sha256={fingerprint}'))
        session.commit()
    assert client.get(path).json()['certified'] is True
    with Session(engine) as session:
        session.get(main.Wave, wave_id).source.s3_bucket = 'changed-bucket'
        session.commit()
    changed = client.get(path).json()
    assert changed['context_current'] is False and not changed['certified']


def test_preview_and_individual_probe_admission_are_scoped_and_authorized(http_runtime):
    engine, _ = http_runtime
    with engine.begin() as connection:
        aws_permission_jobs.install(connection)
    with Session(engine) as session:
        project = main.MigrationProject(name='Permission probes')
        session.add(project)
        session.flush()
        source = main.Source(name='Probe bucket', s3_bucket='bucket-probe', aws_region='us-east-1',
                             destination_bucket='destination', migration_project_id=project.id)
        session.add(source)
        session.commit()
        project_id, source_id = project.id, source.id
    base = f'/api/migration-projects/{project_id}'
    viewer, operator, admin = client_for('VIEWER'), client_for('OPERATOR'), client_for('ADMIN')
    preview = viewer.get(base + '/aws-permissions-preview')
    assert preview.status_code == 200
    assert preview.json()['sources'][0]['checks'][0]['status'] == 'UNKNOWN'
    request = {'source_id': source_id, 'scope': 'SOURCE', 'permission': 's3:ListBucket', 'prefix': ''}
    assert viewer.post(base + '/aws-permission-probes', json=request).status_code == 403
    assert operator.post(base + '/aws-permission-probes', json=request).status_code == 403
    assert admin.post(base + '/aws-permissions-report').status_code == 410
    assert admin.post(base + '/aws-permissions-report/retry', json={'scope': 'SOURCE', 'scope_id': source_id}).status_code == 410
    response = admin.post(base + '/aws-permission-probes', json=request)
    assert response.status_code == 202
    duplicate = admin.post(base + '/aws-permission-probes', json=request)
    assert duplicate.status_code == 202 and duplicate.json()['reused']
    assert duplicate.json()['id'] == response.json()['id']
    batch = admin.post(base + '/aws-permission-batches', json={'scope': 'SOURCE', 'source_id': source_id})
    assert batch.status_code == 202
    project_batch = admin.post(base + '/aws-permission-batches', json={'scope': 'PROJECT'})
    assert project_batch.status_code == 202 and project_batch.json()['total'] == 4
    assert response.json()['id'] in project_batch.json()['job_ids']
    state = viewer.get(base + '/aws-permission-batches/' + batch.json()['id'])
    assert state.status_code == 200 and len(state.json()['items']) == 4
    assert response.json()['id'] in [item['id'] for item in state.json()['items']]
    assert admin.post(base + '/aws-permission-probes', json={**request, 'permission': 's3:PutObject'}).status_code == 422
    job_id = response.json()['id']
    with engine.begin() as connection:
        assert aws_permission_jobs.claim(connection, job_id, 'test-worker')
        assert aws_permission_jobs.finish(connection, job_id, 'test-worker', {'checks': [{'status': 'PASSED'}]})
    stream = viewer.get(base + f'/aws-permission-probes/{job_id}/stream')
    assert stream.status_code == 200 and 'event: probe' in stream.text and 'COMPLETED' in stream.text
    history = viewer.get(base + '/aws-permission-probes').json()
    assert any(item['id'] == job_id and item['state'] == 'COMPLETED' for item in history['items'])
    with engine.begin() as connection:
        for item in state.json()['items']:
            if item['id'] == job_id:
                continue
            assert aws_permission_jobs.claim(connection, item['id'], 'test-worker')
            assert aws_permission_jobs.finish(connection, item['id'], 'test-worker', {'checks': [{'status': 'UNKNOWN'}]})
    batch_stream = viewer.get(base + f"/aws-permission-batches/{batch.json()['id']}/stream")
    assert batch_stream.status_code == 200
    assert batch_stream.text.count('event: probe') == 4
    assert 'event: complete' in batch_stream.text
    with Session(engine) as session:
        session.add(main.Source(name='Other bucket', s3_bucket='bucket-other', aws_region='us-east-1',
                                destination_bucket='destination-other', migration_project_id=project_id))
        session.commit()
    assert any(item['id'] == job_id for item in viewer.get(base + '/aws-permission-probes').json()['items'])
    assert viewer.get(base + f'/aws-permission-probes/{job_id}').json()['context_current']
    with Session(engine) as session:
        session.get(main.Source, source_id).s3_bucket = 'bucket-changed'
        session.commit()
    assert not viewer.get(base + f'/aws-permission-probes/{job_id}').json()['context_current']
    assert all(item['id'] != job_id for item in viewer.get(base + '/aws-permission-probes').json()['items'])


def test_project_batch_keeps_regional_connections_separate(http_runtime):
    engine, _ = http_runtime
    with engine.begin() as connection:
        aws_permission_jobs.install(connection)
    with Session(engine) as session:
        project = main.MigrationProject(name='Multi-region project')
        connection = main.AwsConnection(label='AWS', secret_ocid='ocid1.vaultsecret.oc1..test',
            aws_account_id='123456789012', default_region='us-east-1', control_bucket='control-bucket')
        session.add_all([project, connection]); session.flush()
        source_ids = []
        for n, region in enumerate(('us-east-1', 'sa-east-1'), 1):
            profile = main.AwsConnectionRegion(aws_connection=connection, aws_region=region,
                control_bucket=f'control-bucket-{n}', active=True, s3_addressing_style='auto')
            source = main.Source(name=f'source-{n}', s3_bucket=f'source-bucket-{n}',
                aws_region=region, aws_bucket_region=region, aws_connection=connection,
                aws_connection_region=profile, migration_project_id=project.id, destination_bucket=f'dest-{n}',
                aws_endpoint_snapshot_json=json.dumps({'sts_endpoint_url': None, 's3_endpoint_url': None,
                    's3control_endpoint_url': None, 's3_addressing_style': 'auto', 'tls_ca_bundle_path': None}))
            session.add(source); session.flush(); source_ids.append(source.id)
        session.commit(); project_id = project.id
    client = client_for('ADMIN')
    base = f'/api/migration-projects/{project_id}'
    preview = client.get(base + '/aws-permissions-preview')
    assert preview.status_code == 200
    assert {section['region'] for section in preview.json()['connections']} == {'us-east-1', 'sa-east-1'}
    batch = client.post(base + '/aws-permission-batches', json={'scope': 'PROJECT'})
    assert batch.status_code == 202 and batch.json()['total'] == 14
    items = client.get(base + '/aws-permission-batches/' + batch.json()['id']).json()['items']
    regional = [item for item in items if item['scope'] == 'CONNECTION']
    assert len(regional) == 6 and {item['source_id'] for item in regional} == set(source_ids)
    assert not {'s3:PutObject', 's3:CreateJob', 'iam:PassRole'} & {item['permission'] for item in regional}
    for permission in ('s3:PutObject', 's3:CreateJob', 'iam:PassRole'):
        response = client.post(base + '/aws-permission-probes', json={'scope': 'CONNECTION',
            'source_id': source_ids[0], 'permission': permission})
        assert response.status_code == 409
