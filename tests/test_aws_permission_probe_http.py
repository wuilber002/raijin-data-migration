from sqlalchemy.orm import Session

from test_maintenance_http import http_runtime, client_for
from app import main, aws_permission_jobs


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
