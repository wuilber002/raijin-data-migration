"""Real RBAC/CSRF/admission and real worker authentication path, fake providers."""
from datetime import datetime, timedelta, timezone
import json

from fastapi.testclient import TestClient
import pytest
from sqlalchemy import func, select, update

from app import main, maintenance, real_worker as worker, aws_auth_blocker as auth
from test_maintenance_http import client_for, http_runtime
from test_aws_auth_blocker import connected, invalid


@pytest.fixture
def incident(http_runtime,monkeypatch):
    with main.SessionLocal() as session:
        source,wave,obj,item=connected(session)
        source.aws_connection.sts_endpoint_url='https://other-profile.test'
        profile=main.source_endpoint_configuration(source)
        profile['sts_endpoint_url']='https://frozen-sts.test'
        source.aws_connection_region.sts_endpoint_url='https://frozen-sts.test'
        source.aws_endpoint_snapshot_json=json.dumps(profile)
        auth.record_failure(session,source,invalid());session.commit()
        block=dict(session.execute(select(auth.blocks)).mappings().one())
        identifiers=dict(source_id=source.id,wave_id=wave.id,item_id=item.id,object_id=obj.id)
    calls=[]
    def values(connection):
        calls.append(('vault',connection.secret_ocid))
        return dict(aws_account_id='123456789012',access_key_id='test-key',secret_access_key='test-secret')
    class Sts:
        def assume_role(self,**kwargs):
            calls.append(('assume',kwargs))
            return {'Credentials':dict(AccessKeyId='assumed-key',SecretAccessKey='assumed-secret',
                SessionToken='test-token',Expiration=datetime.now(timezone.utc)+timedelta(hours=2))}
        def get_caller_identity(self):
            calls.append(('identity',None));return {'Account':'123456789012'}
    class Session:
        def client(self,service,**kwargs):
            calls.append(('client',service,kwargs.get('endpoint_url')))
            return Sts() if service=='sts' else object()
    monkeypatch.setattr(worker,'connection_values',values)
    monkeypatch.setattr(worker,'audited_session',lambda **_kwargs:Session())
    return block,identifiers,calls


def route(block):
    return f"/api/aws-connections/{block['connection_id']}/auth-blocks/{block['context_key']}/validate-unlock"


def payload(block,identifiers):
    return dict(source_id=identifiers['source_id'],incident_id=block['incident_id'],confirmed=True)


def test_identity_probe_does_not_clear_existing_incident(incident, monkeypatch):
    block, ids, _ = incident
    monkeypatch.setattr(main, 'aws_secret_payload', lambda _: {'aws_account_id': '123456789012',
        'access_key_id': 'key', 'secret_access_key': 'secret'})
    class Sts:
        def get_caller_identity(self): return {'Account': '123456789012'}
    class Session:
        def client(self, service, **kwargs):
            assert service == 'sts'
            return Sts()
    monkeypatch.setattr(main, 'audited_session', lambda **kwargs: Session())
    response = client_for('ADMIN').post(f"/api/aws-connections/{block['connection_id']}/test-identity")
    assert response.status_code == 200 and response.json()['status'] == 'VALID'
    with main.SessionLocal() as session:
        assert session.execute(select(auth.blocks)).mappings().one()['state'] == 'BLOCKED'


def test_admin_csrf_confirmation_stale_preview_and_read_only_get(incident):
    block,ids,calls=incident;path=route(block);body=payload(block,ids)
    assert TestClient(main.app).post(path,json=body).status_code==401
    for role in ['VIEWER','OPERATOR']:
        assert client_for(role).post(path,json=body).status_code==403
    admin=client_for('ADMIN')
    assert admin.post(path,json=body,headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    assert admin.post(path,json={**body,'confirmed':False}).status_code==409
    assert admin.post(path,json={**body,'confirmed':'true'}).status_code==422
    assert admin.post(path,json={**body,'incident_id':'f'*32}).status_code==409
    assert admin.get(f"/api/aws-connections/{block['connection_id']}/auth-blocks").json()['items'][0]['source_id']==ids['source_id']
    assert calls==[]


def test_validation_uses_worker_frozen_sts_role_and_account_without_restore_or_policy_changes(incident):
    block,ids,calls=incident
    result=client_for('ADMIN').post(route(block),json=payload(block,ids))
    assert result.status_code==200,result.text
    assert result.json()==dict(state='CLEARED',validated=True,restore_submitted=False,pauses_preserved=True)
    assert ('identity',None) in calls
    assert all(entry[2]=='https://frozen-sts.test' for entry in calls if entry[0]=='client' and entry[1]=='sts')
    assert [entry[1]['RoleArn'] for entry in calls if entry[0]=='assume']==['arn:aws:iam::123456789012:role/migration']
    assert len([entry for entry in calls if entry[0]=='vault'])==1
    with main.SessionLocal() as session:
        row=session.execute(select(auth.blocks)).mappings().one()
        assert row['state']=='CLEARED' and row['unblocked_by'] and row['unblocked_at']
        assert main.runtime_settings(session).continuous_transfer_drain_requested
        assert session.get(main.TransferQueueItem,ids['item_id']).state=='READY'
        assert session.get(main.ObjectRecord,ids['object_id']).state=='RESTORED'
        assert session.scalar(select(func.count(main.Task.id)))==0
        assert session.scalar(select(func.count(main.RestoreAttempt.id)))==0
        assert session.scalar(select(func.count(main.Event.id)).where(main.Event.kind=='AWS_AUTH_CONTEXT_UNBLOCKED'))==1
    # Double clicks or a generic successful pre-check are not another unlock.
    previous=len(calls)
    assert client_for('ADMIN').post(route(block),json=payload(block,ids)).status_code==409
    assert len(calls)==previous


def test_failed_validation_preserves_block_and_sanitizes_provider_error(incident,monkeypatch):
    block,ids,_=incident
    def fail(*_a,**_k):raise invalid()
    monkeypatch.setattr(worker,'aws_clients',fail)
    result=client_for('ADMIN').post(route(block),json=payload(block,ids))
    assert result.status_code==422 and 'InvalidClientTokenId' in result.text
    assert 'SECRET' not in result.text and 'patient' not in result.text
    with main.SessionLocal() as session:
        assert session.scalar(select(auth.blocks.c.state))=='BLOCKED'
        assert auth.is_blocked(session,session.get(main.Source,ids['source_id']))
        messages = list(session.scalars(select(main.Event.message).where(
            main.Event.kind == 'AWS_AUTH_UNLOCK_VALIDATION_FAILED')))
        assert len(messages) == 1 and 'InvalidClientTokenId' in messages[0]
        assert 'SECRET' not in messages[0] and 'patient' not in messages[0]


def test_wrong_aws_account_cannot_unlock_even_when_sts_calls_succeed(incident,monkeypatch):
    block,ids,_=incident
    class WrongAccount:
        def client(self, *_args, **_kwargs):return self
        def assume_role(self, **_kwargs):
            return {'Credentials':dict(AccessKeyId='test',SecretAccessKey='test',SessionToken='test',
                Expiration=datetime.now(timezone.utc)+timedelta(hours=2))}
        def get_caller_identity(self):return {'Account':'999999999999'}
    monkeypatch.setattr(worker,'audited_session',lambda **_kwargs:WrongAccount())
    result=client_for('ADMIN').post(route(block),json=payload(block,ids))
    assert result.status_code==422
    with main.SessionLocal() as session:assert session.scalar(select(auth.blocks.c.state))=='BLOCKED'


def test_generic_connection_precheck_does_not_clear_a_scoped_incident(incident,monkeypatch):
    block,_,_=incident
    monkeypatch.setattr(main,'validate_aws_connection',lambda _connection:dict(aws_account_id='123456789012'))
    assert client_for('ADMIN').post(f"/api/aws-connections/{block['connection_id']}/precheck").status_code==200
    with main.SessionLocal() as session:assert session.scalar(select(auth.blocks.c.state))=='BLOCKED'


@pytest.mark.parametrize('race',['failure','configuration'])
def test_new_incident_or_configuration_during_validation_cannot_be_cleared(incident,monkeypatch,race):
    block,ids,_=incident
    def probe(*_a,**_k):
        with main.SessionLocal() as session:
            source=session.get(main.Source,ids['source_id'])
            if race=='failure':auth.record_failure(session,source,invalid())
            else:source.aws_connection.migration_role_arn='arn:aws:iam::123456789012:role/changed'
            session.commit()
    monkeypatch.setattr(worker,'aws_clients',probe)
    result=client_for('ADMIN').post(route(block),json=payload(block,ids))
    assert result.status_code==409,result.text
    with main.SessionLocal() as session:assert session.scalar(select(auth.blocks.c.state))=='BLOCKED'


def test_maintenance_rejects_validation_before_any_provider_call(incident):
    block,ids,calls=incident
    with main.SessionLocal.begin() as session:
        maintenance.locked_control(session.connection())
        session.execute(update(maintenance.control).values(active=True,state='QUIESCENT'))
    assert client_for('ADMIN').post(route(block),json=payload(block,ids)).status_code==423
    assert calls==[]
