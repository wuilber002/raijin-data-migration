import json
import os
import uuid
from datetime import timedelta

import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import sessionmaker

from test_maintenance_http import http_runtime, client_for
from app import main, maintenance

OLD = 'https://bucket.vpce-old.s3.sa-east-1.vpce.amazonaws.com'
NEW = 'https://bucket.vpce-new.s3.sa-east-1.vpce.amazonaws.com'


def test_rollout_requires_safe_maintenance_and_updates_all_snapshots(http_runtime, monkeypatch):
    engine, _ = http_runtime
    with main.SessionLocal() as session:
        connection = main.AwsConnection(label='rollout',secret_ocid='secret-test',aws_account_id='123456789012',
            default_region='sa-east-1',control_bucket='control-test')
        session.add(connection);session.flush()
        region = main.AwsConnectionRegion(aws_connection_id=connection.id,aws_region='sa-east-1',
            control_bucket='control-test',s3_endpoint_url=OLD,s3_addressing_style='auto',active=True)
        session.add(region);session.flush()
        snapshot = json.dumps(main.regional_endpoint_configuration(region))
        for identity in (11,12):
            session.add(main.Source(id=identity,name=f'source-{identity}',s3_bucket=f'source-{identity}',
                destination_bucket=f'dest-{identity}',aws_region='sa-east-1',aws_bucket_region='sa-east-1',
                aws_connection_id=connection.id,aws_connection_region_id=region.id,aws_endpoint_snapshot_json=snapshot))
        session.commit()
        path=f'/api/admin/aws-connections/{connection.id}/regions/{region.id}/s3-endpoint-rollout'
    admin=client_for('ADMIN')
    assert client_for('OPERATOR').get(path).status_code==403
    preview=admin.get(path).json()
    body=dict(endpoint_url=NEW,preview_token=preview['preview_token'])
    assert admin.post(path,json=body).status_code==409
    entry=maintenance.enter(engine,actor='test',reason='rollout')
    assert admin.post(path,json=body).status_code==409
    for component in maintenance.COMPONENTS:
        maintenance.admit(engine,component,worker=True)
    assert maintenance.status(engine)['state']=='QUIESCENT'
    assert admin.post(path,json={**body,'preview_token':'0'*64}).status_code==409
    assert admin.post(path,json=body,headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    with main.SessionLocal() as session:
        source=session.get(main.Source,11)
        data=json.loads(source.aws_endpoint_snapshot_json);data['sts_endpoint_url']='https://different.example'
        source.aws_endpoint_snapshot_json=json.dumps(data);session.commit()
    assert admin.post(path,json=body).status_code==409
    divergent=admin.get(path).json()
    assert divergent['divergent_source_ids']==[11]
    assert admin.post(path,json={**body,'preview_token':divergent['preview_token']}).status_code==409
    with main.SessionLocal() as session:
        source=session.get(main.Source,11);source.aws_endpoint_snapshot_json=snapshot;session.commit()
    body['preview_token']=admin.get(path).json()['preview_token']
    original_record=main.record_event
    def fail_second(session,kind,message,source_id=None,**kwargs):
        if source_id==12:
            raise RuntimeError('simulated failure')
        return original_record(session,kind,message,source_id=source_id,**kwargs)
    with monkeypatch.context() as patch:
        patch.setattr(main,'record_event',fail_second)
        with pytest.raises(RuntimeError,match='simulated failure'):
            admin.post(path,json=body)
    with main.SessionLocal() as session:
        assert session.scalar(select(main.AwsConnectionRegion)).s3_endpoint_url==OLD
        assert all(json.loads(source.aws_endpoint_snapshot_json)['s3_endpoint_url']==OLD
                   for source in session.scalars(select(main.Source)))
    result=admin.post(path,json=body)
    assert result.status_code==200, result.text
    assert result.json()['source_count']==2
    with main.SessionLocal() as session:
        region=session.scalar(select(main.AwsConnectionRegion))
        assert region.s3_endpoint_url==NEW
        assert all(json.loads(source.aws_endpoint_snapshot_json)['s3_endpoint_url']==NEW
                   for source in session.scalars(select(main.Source)))
    assert maintenance.status(engine)['active']


def test_rollout_on_postgres(http_runtime, monkeypatch):
    raw=os.getenv('RAIJIN_TEST_POSTGRES_URL')
    if not raw:
        pytest.skip('Requires isolated PostgreSQL')
    url=make_url(raw)
    assert url.host in {'127.0.0.1','localhost'} and url.database=='maintenance_test'
    schema='rollout_test_'+uuid.uuid4().hex[:12]
    admin=create_engine(url)
    with admin.begin() as connection:
        connection.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine=create_engine(url,connect_args={'options':f'-c search_path={schema}'})
    try:
        main.Base.metadata.create_all(engine)
        factory=sessionmaker(bind=engine,expire_on_commit=False)
        monkeypatch.setattr(main,'SessionLocal',factory)
        with factory() as session:
            session.add(main.RuntimeSettings(id=1,continuous_transfer_drain_requested=True))
            for role in ('ADMIN','OPERATOR'):
                user=main.ConsoleUser(username=role.lower(),role=role,password_hash='test',must_change_password=False)
                session.add(user);session.flush()
                session.add(main.ConsoleSession(user_id=user.id,token_hash=main.hash_opaque_token(role),
                    csrf_hash=main.hash_opaque_token('csrf'),idle_expires_at=main.utcnow()+timedelta(hours=1),
                    expires_at=main.utcnow()+timedelta(hours=1)))
            session.commit()
        test_rollout_requires_safe_maintenance_and_updates_all_snapshots((engine,None),monkeypatch)
        # The same locks used by apply must fence both maintenance release and
        # the key-share lock acquired by a concurrent source FK insertion.
        with factory.begin() as locked:
            maintenance.locked_control(locked.connection())
            region=locked.scalar(select(main.AwsConnectionRegion))
            main._s3_rollout_snapshot(locked,region.aws_connection_id,region.id,lock=True)
            for statement in (
                'UPDATE maintenance_control SET active=false WHERE id=1',
                f'SELECT id FROM aws_connection_regions WHERE id={region.id} FOR KEY SHARE',
            ):
                with engine.begin() as other:
                    other.execute(text("SET LOCAL lock_timeout='100ms'"))
                    with pytest.raises(DBAPIError) as error:
                        other.execute(text(statement))
                    assert getattr(error.value.orig,'sqlstate',None)=='55P03'
    finally:
        engine.dispose()
        with admin.begin() as connection:
            connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        admin.dispose()
