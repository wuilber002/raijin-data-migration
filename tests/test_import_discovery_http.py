from uuid import uuid4

from fastapi.testclient import TestClient
from sqlalchemy import func,select

from app import main as m,import_discovery as discovery,maintenance
from test_maintenance_http import client_for,http_runtime


def aligned_source(session, *, name, prefix=None):
    connection=m.AwsConnection(label=f'{name}-connection',secret_ocid='test-secret',
        aws_account_id='123456789012',default_region='us-east-1',control_bucket='control')
    profile=m.AwsConnectionRegion(aws_connection=connection,aws_region='us-east-1',
        control_bucket='control',active=True,s3_addressing_style='auto')
    session.add_all([connection,profile]);session.flush()
    source=m.Source(name=name,s3_bucket='test-bucket',s3_prefix=prefix,aws_region='us-east-1',
        aws_bucket_region='us-east-1',aws_connection_id=connection.id,aws_connection_region_id=profile.id,
        aws_connection=connection,aws_connection_region=profile,destination_bucket='dest',status='DISCOVERED')
    m.freeze_source_endpoint_configuration(source,connection)
    session.add(source);session.commit()
    return source.id


def test_concurrent_owner_reads_keep_page_boundaries_and_draft(http_runtime):
    from concurrent.futures import ThreadPoolExecutor
    from sqlalchemy import event

    engine, _ = http_runtime
    with m.SessionLocal() as session:
        source_id = aligned_source(session, name='paged-read')
    draft = str(uuid4())
    path = f'/api/sources/{source_id}/waves/import-discovery/{draft}'
    body = dict(content='\n'.join(f's3://test-bucket/key-{i}' for i in range(205)),
                max_bytes=1024, restore_days=3, restore_tier='BULK')
    result = client_for('OPERATOR').post(path, json=body)
    assert result.status_code == 202, result.text
    reads = []

    def observe(_connection, _cursor, sql, *_):
        reads.append(' '.join(sql.lower().split()))

    def fetch(position):
        # As in the other HTTP fixtures, do not run application startup
        # (migrations and background services) for each individual request.
        client = client_for('OPERATOR')
        try:
            response = client.get(path, params={'after':position})
            assert response.status_code == 200
            page = response.json()
            assert page['draft_id'] == draft
            assert page['next_after'] == (position + 100 if position < 200 else None)
            assert all(row['draft_id'] == draft for row in page['items'])
            return [row['sequence'] for row in page['items']]
        finally:
            client.close()

    event.listen(engine, 'before_cursor_execute', observe)
    try:
        with ThreadPoolExecutor(max_workers=4) as pool:
            pages = list(pool.map(fetch, [0, 100, 200] * 4))
        assert client_for('ADMIN').get(path, params={'after':100}).status_code == 404
    finally:
        event.remove(engine, 'before_cursor_execute', observe)
    for offset in range(0, 12, 3):
        assert sum(pages[offset:offset+3], []) == list(range(1, 206))
    queries = [sql for sql in reads if 'from '+discovery.items.name+' ' in sql]
    assert len(queries) == 12 and all(' limit ' in sql for sql in queries)
    assert not any('from objects ' in sql for sql in reads)


def test_http_roles_csrf_owner_and_maintenance_cancel(http_runtime,monkeypatch):
    def forbidden(*_a,**_k):raise AssertionError('No cloud in an HTTP handler')
    from app import real_worker
    monkeypatch.setattr(real_worker,'aws_clients',forbidden)
    with m.SessionLocal() as session:
        source_id=aligned_source(session,name='http-targeted',prefix='allowed/')
    identity=str(uuid4());path=f'/api/sources/{source_id}/waves/import-discovery/{identity}'
    body=dict(content='s3://test-bucket/allowed/new',max_bytes=1024,restore_days=3,restore_tier='BULK')
    assert TestClient(m.app).post(path,json=body).status_code==401
    assert client_for('VIEWER').post(path,json=body).status_code==403
    operator=client_for('OPERATOR')
    assert operator.post(path,json=body,headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    result=operator.post(path,json=body)
    assert result.status_code==202,result.text
    assert result.json()['total']==1
    assert operator.get(path).status_code==200
    assert client_for('ADMIN').get(path).status_code==404
    assert client_for('VIEWER').get(path).status_code==404
    assert operator.get(path+'?after=-1').status_code==422
    assert operator.post(path,json=body).status_code==202
    maintenance.enter(http_runtime[0],actor='test',reason='targeted')
    assert operator.post(path,json=body).status_code==423
    assert operator.get(path).status_code==200
    assert operator.delete(path,headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    assert operator.delete(path).status_code==200
    assert operator.get(path).json()['state']=='CANCELLED'
    with m.SessionLocal() as session:
        assert session.scalar(select(func.count()).select_from(discovery.holds))==0
        assert session.scalar(select(func.count()).select_from(m.Wave))==0


def test_schema23_upgrade_is_empty_and_keeps_old_migration_receipts(http_runtime):
    from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION
    from sqlalchemy import text,event
    engine,_=http_runtime
    assert migrate(engine,m.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=23'))
        discovery.metadata.drop_all(connection)
        receipts=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
    statements=[]
    def capture(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        assert migrate(engine,m.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,m.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',capture)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<23 ORDER BY version')))==receipts
        assert connection.execute(select(discovery.drafts)).first() is None
        assert connection.execute(select(discovery.items)).first() is None
        assert connection.execute(select(discovery.holds)).first() is None
    assert not any('from '+table in sql or 'join '+table in sql for sql in statements for table in ('objects','tasks','sources'))


def test_http_discover_preview_save_is_owner_bound_and_consumes_holds(http_runtime,monkeypatch):
    from datetime import timedelta
    from types import SimpleNamespace
    from app import real_worker as worker
    monkeypatch.setattr(worker,'aws_clients',lambda *_a,**_kw:(SimpleNamespace(head_object=lambda **_k:
        dict(ContentLength=100,StorageClass='DEEP_ARCHIVE',LastModified=m.utcnow(),ETag='"test"')),None,None))
    monkeypatch.setattr(m,'release_dynamic_restore_horizon',lambda *_:0)
    with m.SessionLocal() as session:
        source_id=aligned_source(session,name='http-save')
    identity=str(uuid4());path=f'/api/sources/{source_id}/waves/import-discovery/{identity}'
    body=dict(content='s3://test-bucket/key',max_bytes=1024**4,restore_days=3,restore_tier='BULK')
    operator=client_for('OPERATOR')
    assert operator.post(path,json=body).status_code==202
    with m.SessionLocal() as session:
        row=discovery.get(session,source_id,identity)
        job=session.get(m.DiscoveryJob,row['job_id'])
        job.state='RUNNING';job.worker_id=worker.WORKER_ID;job.lease_expires_at=m.utcnow()+timedelta(minutes=5)
        session.commit();discovery.execute(session,session.get(m.Source,source_id),m.runtime_settings(session),job)
        assert session.scalar(select(func.count()).select_from(m.Wave))==0
        assert session.scalar(select(func.count()).select_from(m.Task))==0
    own={**body,'discovery_draft_id':identity}
    preview=f'/api/sources/{source_id}/waves/prioritized-import/preview'
    save=f'/api/sources/{source_id}/waves/import-pipeline'
    assert operator.post(preview,json=body).json()['unavailable']==1
    assert client_for('ADMIN').post(preview,json=own).status_code==404
    assert client_for('ADMIN').post(save,json=own).status_code==404
    assert operator.post(preview,json=own).json()['objects']==1
    saved=operator.post(save,json=own)
    assert saved.status_code==201,saved.text
    assert operator.get(path).json()['state']=='CONSUMED'
    assert operator.delete(path).status_code==409
    with m.SessionLocal() as session:
        assert session.scalar(select(func.count()).select_from(discovery.holds))==0
        assert session.scalar(select(func.count()).select_from(m.ImportPipelineItem))==1
