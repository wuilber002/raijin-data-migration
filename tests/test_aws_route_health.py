from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from app import aws_route_health as health
from test_maintenance_http import http_runtime, client_for
from test_cost_pricing_reads_postgres import pricing_postgres


def test_evidence_expires_and_route_changes_invalidate_it():
    region=SimpleNamespace(id=1,aws_connection_id=2,aws_region='sa-east-1',active=True,
        sts_endpoint_url=None,s3_endpoint_url='https://private.example',s3_addressing_style='auto',tls_ca_bundle_path=None)
    now=datetime(2026,12,15,tzinfo=timezone.utc)
    stamp=health.fingerprint(region,'S3')
    row={'fingerprint':stamp,'status':'UNAVAILABLE','expires_at':now+timedelta(minutes=5)}
    assert health.effective_status(row,stamp,now)=='UNAVAILABLE'
    assert health.effective_status(row,stamp,now+timedelta(minutes=5))=='UNKNOWN'
    region.s3_endpoint_url='https://different.example'
    assert health.effective_status(row,health.fingerprint(region,'S3'),now)=='UNKNOWN'
    assert health.fingerprint(region,'S3')!=health.fingerprint(region,'STS')


def test_tls_timeout_is_classified_without_claiming_aws_access(monkeypatch):
    def timeout(*_args,**_kwargs):
        raise TimeoutError('sensitive network detail')
    monkeypatch.setattr(health.socket,'create_connection',timeout)
    result=health.check_tls('sa-east-1','https://private.example',None,'S3')
    assert result=={'status':'UNAVAILABLE','reason':'TimeoutError'}
    assert 'sensitive' not in str(result)


def test_tls_probe_uses_configured_endpoint_hostname_for_certificate(monkeypatch):
    calls=[]
    class Connection:
        def __enter__(self):return self
        def __exit__(self,*_args):pass
    class Context:
        def wrap_socket(self,connection,*,server_hostname):
            calls.append(('tls',server_hostname))
            return connection
    monkeypatch.setattr(health.ssl,'create_default_context',lambda **kwargs: calls.append(('ca',kwargs['cafile'])) or Context())
    monkeypatch.setattr(health.socket,'create_connection',lambda address,timeout: calls.append(('tcp',address,timeout)) or Connection())
    result=health.check_tls('sa-east-1','https://private.example:8443','/tmp/example-ca.pem','S3')
    assert result=={'status':'AVAILABLE','reason':None}
    assert calls==[('ca','/tmp/example-ca.pem'),('tcp',('private.example',8443),5),('tls','private.example')]


def test_manual_route_validation_records_separate_service_results(monkeypatch):
    import test_maintenance_http  # initialise isolated application settings
    from app import main
    from sqlalchemy import create_engine, select
    from sqlalchemy.orm import Session
    engine=create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        health.install(connection)
    with Session(engine) as session:
        session.add(main.AwsConnection(id=1,label='test',secret_ocid='secret',aws_account_id='123456789012',default_region='',control_bucket=''))
        session.add(main.AwsConnectionRegion(id=2,aws_connection_id=1,aws_region='sa-east-1',control_bucket='bucket',active=True))
        session.commit()
        monkeypatch.setattr(health,'check_tls',lambda _region,_endpoint,_ca,service:
            {'status':'AVAILABLE' if service=='STS' else 'UNAVAILABLE','reason':None if service=='STS' else 'TimeoutError'})
        result=main.test_aws_region_route(1,2,session)
        rows=session.execute(select(health.observations)).mappings().all()
        assert result['scope']=='TCP_TLS_ONLY'
        assert {row['service']:row['status'] for row in rows}=={'S3':'UNAVAILABLE','STS':'AVAILABLE'}
        assert all(row['expires_at']>row['observed_at'] for row in rows)
        listed=main.list_aws_connection_regions(1,session)
        assert listed[0]['route_health']['S3']['status']=='UNAVAILABLE'
        assert listed[0]['route_health']['STS']['status']=='AVAILABLE'
        session.get(main.AwsConnectionRegion,2).s3_endpoint_url='https://new.example'
        session.commit()
        assert main.list_aws_connection_regions(1,session)[0]['route_health']['S3']['status']=='UNKNOWN'
    engine.dispose()


def test_manual_route_validation_discards_result_after_configuration_change(monkeypatch, tmp_path):
    import test_maintenance_http
    import pytest
    from fastapi import HTTPException
    from app import main
    from sqlalchemy import create_engine, select
    from sqlalchemy.orm import Session
    engine=create_engine(f'sqlite+pysqlite:///{tmp_path / "route.sqlite"}')
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        health.install(connection)
    with Session(engine) as session:
        session.add(main.AwsConnection(id=1,label='test',secret_ocid='secret',aws_account_id='123456789012',default_region='',control_bucket=''))
        session.add(main.AwsConnectionRegion(id=2,aws_connection_id=1,aws_region='sa-east-1',control_bucket='bucket',active=True))
        session.commit()
        def probe(_region,_endpoint,_ca,service):
            if service=='S3':
                with Session(engine) as other:
                    other.get(main.AwsConnectionRegion,2).s3_endpoint_url='https://changed.example'
                    other.commit()
            return {'status':'AVAILABLE','reason':None}
        monkeypatch.setattr(health,'check_tls',probe)
        with pytest.raises(HTTPException) as error:
            main.test_aws_region_route(1,2,session)
        assert error.value.status_code==409
        session.rollback()
        assert session.execute(select(health.observations)).all()==[]
    engine.dispose()


def test_route_validation_requires_administrator():
    import test_maintenance_http
    from app import main
    assert main.auth_route_requirement('/api/aws-connections/1/regions/2/test-route','POST') == main.ConsoleRole.ADMIN


def test_older_route_test_cannot_replace_newer_evidence(monkeypatch, tmp_path):
    import pytest
    from fastapi import HTTPException
    from app import main
    from sqlalchemy import create_engine, insert, select
    from sqlalchemy.orm import Session
    engine=create_engine(f'sqlite+pysqlite:///{tmp_path / "newer.sqlite"}')
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        health.install(connection)
    with Session(engine) as session:
        session.add(main.AwsConnection(id=1,label='test',secret_ocid='secret',aws_account_id='123456789012',default_region='',control_bucket=''))
        region=main.AwsConnectionRegion(id=2,aws_connection_id=1,aws_region='sa-east-1',control_bucket='bucket',active=True)
        session.add(region);session.commit()
        stamp=health.fingerprint(region,'S3')
        def probe(_region,_endpoint,_ca,service):
            if service=='S3':
                observed=datetime.now(timezone.utc)+timedelta(seconds=1)
                with engine.begin() as connection:
                    connection.execute(insert(health.observations).values(region_id=2,service='S3',check_kind='TCP_TLS',
                        fingerprint=stamp,status='UNAVAILABLE',observed_at=observed,expires_at=observed+timedelta(minutes=5),reason='TimeoutError'))
            return {'status':'AVAILABLE','reason':None}
        monkeypatch.setattr(health,'check_tls',probe)
        with pytest.raises(HTTPException) as error:
            main.test_aws_region_route(1,2,session)
        assert error.value.status_code==409
        session.rollback()
        assert session.execute(select(health.observations.c.status)).scalar_one()=='UNAVAILABLE'
    engine.dispose()


def test_route_validation_http_requires_admin_and_csrf(http_runtime,monkeypatch):
    from app import main
    from sqlalchemy.orm import Session
    engine,_=http_runtime
    with engine.begin() as connection:
        health.install(connection)
    with Session(engine) as session:
        session.add(main.AwsConnection(id=1,label='test',secret_ocid='secret',aws_account_id='123456789012',default_region='',control_bucket=''))
        session.add(main.AwsConnectionRegion(id=2,aws_connection_id=1,aws_region='sa-east-1',control_bucket='bucket',active=True))
        session.commit()
    calls=[]
    monkeypatch.setattr(health,'check_tls',lambda _region,_endpoint,_ca,service:
        calls.append(service) or {'status':'AVAILABLE','reason':None})
    path='/api/aws-connections/1/regions/2/test-route'
    assert client_for('VIEWER').post(path).status_code==403
    assert client_for('OPERATOR').post(path).status_code==403
    assert client_for('ADMIN').post(path,headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    assert calls==[]
    response=client_for('ADMIN').post(path)
    assert response.status_code==200 and response.json()['scope']=='TCP_TLS_ONLY'
    assert calls==['S3','STS']


def test_concurrent_postgres_route_tests_do_not_replace_newer_evidence(pricing_postgres,monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event, Lock
    from fastapi import HTTPException
    from app import main
    from sqlalchemy import select
    from sqlalchemy.orm import Session
    engine=pricing_postgres
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:health.install(connection)
    with Session(engine) as session:
        session.add(main.AwsConnectionRegion(id=2,aws_connection_id=1,aws_region='sa-east-1',control_bucket='bucket',active=True))
        session.commit()
    first_started,release=Event(),Event();lock=Lock();counts={'s3':0}
    def probe(_region,_endpoint,_ca,service):
        if service=='S3':
            with lock:
                counts['s3']+=1;number=counts['s3']
            if number==1:
                first_started.set()
                assert release.wait(10)
                return {'status':'UNAVAILABLE','reason':'TimeoutError'}
        return {'status':'AVAILABLE','reason':None}
    monkeypatch.setattr(health,'check_tls',probe)
    def execute():
        with Session(engine) as session:
            try:return main.test_aws_region_route(1,2,session)
            except HTTPException as error:return error
    with ThreadPoolExecutor(max_workers=2) as pool:
        older=pool.submit(execute)
        try:
            assert first_started.wait(5)
            newer=pool.submit(execute)
            assert newer.result(timeout=10)['services']['S3']['status']=='AVAILABLE'
        finally:release.set()
        assert older.result(timeout=10).status_code==409
    with engine.connect() as connection:
        assert connection.scalar(select(health.observations.c.status).where(
            health.observations.c.region_id==2,health.observations.c.service=='S3'))=='AVAILABLE'


def test_revalidation_skips_recent_unavailable_route_and_uses_healthy_route(monkeypatch, tmp_path):
    import test_maintenance_http
    from app import main
    from sqlalchemy import create_engine, insert
    from sqlalchemy.orm import Session
    engine=create_engine(f'sqlite+pysqlite:///{tmp_path / "selection.sqlite"}')
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        health.install(connection)
    with Session(engine,expire_on_commit=False) as session:
        session.add(main.AwsConnection(id=1,label='test',secret_ocid='secret',aws_account_id='123456789012',default_region='',control_bucket=''))
        south=main.AwsConnectionRegion(id=2,aws_connection_id=1,aws_region='sa-east-1',control_bucket='south',active=True)
        east=main.AwsConnectionRegion(id=3,aws_connection_id=1,aws_region='us-east-1',control_bucket='east',active=True)
        session.add_all([south,east,main.Source(id=1,name='source',s3_bucket='bucket',destination_bucket='dest',
            aws_region='',aws_connection_id=1)])
        session.commit()
        now=datetime.now(timezone.utc)
        for region,status in ((south,'UNAVAILABLE'),(east,'AVAILABLE')):
            for service in ('S3','STS'):
                session.execute(insert(health.observations).values(region_id=region.id,service=service,
                    check_kind='TCP_TLS',fingerprint=health.fingerprint(region,service),status=status,observed_at=now,
                    expires_at=now+timedelta(minutes=5),reason=None,message=None))
        # A future authentication result must not be mistaken for route health.
        session.execute(insert(health.observations).values(region_id=east.id,service='STS',check_kind='AUTH',
            fingerprint=health.fingerprint(east,'STS'),status='UNAVAILABLE',observed_at=now,
            expires_at=now+timedelta(minutes=5),reason='AuthFailure',message=None))
        session.commit()
        assert [item.id for item in main.usable_aws_probe_profiles(session,[south,east])]==[3]
        seen=[]
        def probe(source):
            seen.append(source.aws_region)
            return {'bucket_region':'sa-east-1','bucket_access_confirmed':False}
        monkeypatch.setattr(main,'inspect_source_aws_topology',probe)
        result=main.revalidate_unstarted_source_region(1,session)
        assert seen==['us-east-1']
        assert result['status']=='ALIGNED' and result['bucket_access_confirmed'] is False
        assert session.get(main.Source,1).aws_region=='sa-east-1'
        from sqlalchemy import update
        from fastapi import HTTPException
        import pytest
        session.execute(update(health.observations).values(status='UNAVAILABLE',expires_at=now+timedelta(minutes=5)))
        session.commit()
        with pytest.raises(HTTPException) as error:
            main.revalidate_unstarted_source_region(1,session)
        assert error.value.status_code==503 and seen==['us-east-1']
        session.rollback()
        session.execute(update(health.observations).where(health.observations.c.region_id==3)
            .values(status='AVAILABLE'))
        session.execute(update(health.observations).where(health.observations.c.region_id==2)
            .values(expires_at=now-timedelta(seconds=1)))
        session.commit()
        assert [item.id for item in main.usable_aws_probe_profiles(session,[south,east])]==[3,2]
    engine.dispose()


def test_route_health_production_migration_on_disposable_postgres():
    import os
    import pytest
    import test_maintenance_http
    from sqlalchemy import create_engine, inspect, select, text
    from sqlalchemy.engine import make_url
    from app import main, production_migrations
    raw=os.getenv('RAIJIN_TEST_POSTGRES_URL')
    if not raw:
        pytest.skip('Requires disposable PostgreSQL')
    url=make_url(raw)
    assert url.host in {'127.0.0.1','localhost'} and url.database=='maintenance_test'
    engine=create_engine(url)
    try:
        assert production_migrations.migrate(engine,main.Base.metadata)==production_migrations.PRODUCTION_SCHEMA_VERSION
        assert production_migrations.migrate(engine,main.Base.metadata)==production_migrations.PRODUCTION_SCHEMA_VERSION
        assert inspect(engine).has_table(health.observations.name)
        assert 'check_kind' in {column['name'] for column in inspect(engine).get_columns(health.observations.name)}
        with engine.connect() as connection:
            assert connection.execute(select(health.observations)).all()==[]
        with engine.begin() as connection:
            connection.execute(text('CREATE TABLE route_health_upgrade_sentinel (id integer primary key)'))
            connection.execute(text('INSERT INTO route_health_upgrade_sentinel VALUES (42)'))
            health.observations.drop(connection)
            connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=127'))
        assert production_migrations.migrate(engine,main.Base.metadata)==production_migrations.PRODUCTION_SCHEMA_VERSION
        with engine.connect() as connection:
            assert connection.scalar(text('SELECT id FROM route_health_upgrade_sentinel'))==42
            assert connection.execute(select(health.observations)).all()==[]
        with engine.begin() as connection:
            health.observations.drop(connection)
        with pytest.raises(production_migrations.ProductionMigrationError,match='route health schema'):
            production_migrations.migrate(engine,main.Base.metadata)
        assert not inspect(engine).has_table(health.observations.name)
    finally:
        engine.dispose()


def test_new_source_uses_healthy_bootstrap_profile(monkeypatch, tmp_path):
    from app import main
    from sqlalchemy import create_engine, insert
    from sqlalchemy.orm import Session
    engine=create_engine(f'sqlite+pysqlite:///{tmp_path / "create.sqlite"}')
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:health.install(connection)
    with Session(engine,expire_on_commit=False) as session:
        session.add(main.AwsConnection(id=12,label='connection',secret_ocid='secret',aws_account_id='123456789012',default_region='',control_bucket=''))
        south=main.AwsConnectionRegion(id=1,aws_connection_id=12,aws_region='sa-east-1',control_bucket='south',active=True)
        east=main.AwsConnectionRegion(id=2,aws_connection_id=12,aws_region='us-east-1',control_bucket='east',active=True)
        session.add_all([south,east,main.MigrationProject(id=1,name='project'),main.OciBucketCache(id=1,bucket_ocid='id',name='destination')])
        session.commit();now=datetime.now(timezone.utc)
        for region,status in ((south,'UNAVAILABLE'),(east,'AVAILABLE')):
            for service in ('S3','STS'):
                session.execute(insert(health.observations).values(region_id=region.id,service=service,check_kind='TCP_TLS',
                    fingerprint=health.fingerprint(region,service),status=status,observed_at=now,
                    expires_at=now+timedelta(minutes=5),reason=None))
        session.commit();seen=[]
        monkeypatch.setattr(main,'detect_bucket_aws_region',lambda _connection,_bucket,profile: seen.append(profile.aws_region) or 'us-east-1')
        monkeypatch.setattr(main,'precheck_source_aws_topology',lambda _source:{'bucket_region':'us-east-1','endpoint_mode':'PUBLIC'})
        result=main.create_source(main.SourceCreate(name='new-source',s3_bucket='bucket',aws_connection_id=12,
            destination_bucket='destination',migration_project_id=1,destination_identity_copy=True),session)
        assert seen==['us-east-1']
        assert session.get(main.Source,result['id']).aws_connection_region_id==2
    engine.dispose()


def test_upgrade_from_126_installs_empty_health_without_touching_existing_rows():
    import test_maintenance_http
    from app import production_migrations
    from sqlalchemy import Column, Integer, MetaData, Table, create_engine, select, text
    engine=create_engine('sqlite+pysqlite:///:memory:')
    metadata=MetaData()
    sentinel=Table('route_health_migration_sentinel',metadata,Column('id',Integer,primary_key=True))
    assert production_migrations.migrate(engine,metadata)==production_migrations.PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        connection.execute(sentinel.insert().values(id=42))
        health.observations.drop(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=127'))
    assert production_migrations.migrate(engine,metadata)==production_migrations.PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        assert connection.execute(select(sentinel.c.id)).scalar_one()==42
        assert connection.execute(select(health.observations)).all()==[]
    engine.dispose()


def test_missing_current_route_health_schema_fails_closed():
    import pytest
    from app import production_migrations
    from sqlalchemy import MetaData, create_engine, inspect
    engine=create_engine('sqlite+pysqlite:///:memory:')
    metadata=MetaData()
    assert production_migrations.migrate(engine,metadata)==production_migrations.PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        health.observations.drop(connection)
    with pytest.raises(production_migrations.ProductionMigrationError,match='route health schema'):
        production_migrations.migrate(engine,metadata)
    assert not inspect(engine).has_table(health.observations.name)
    engine.dispose()
