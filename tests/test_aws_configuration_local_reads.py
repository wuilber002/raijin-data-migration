"""Display registration without Vault access, writes, or raw Secret fields."""
from datetime import datetime, timezone
import json

import pytest
from sqlalchemy import event, text

from app import main, maintenance
from test_restored_transfer_priority import session
from test_maintenance_http import http_runtime, client_for


@pytest.fixture
def no_cloud(monkeypatch):
    def forbidden(*_args, **_kwargs):
        raise AssertionError("Display GET must never access cloud/credentials")
    monkeypatch.setattr(main, 'aws_secret_payload', forbidden)
    monkeypatch.setattr(main, 'validate_aws_connection', forbidden)
    return forbidden


def seed(session, *, state='compatible', archived=False, retired=False):
    stamp = datetime(2026, 12, 1, 10, 11, 12, tzinfo=timezone.utc)
    connection = main.AwsConnection(label='Local <example>', secret_ocid='ocid1.vaultsecret.oc1..local-read',
        aws_account_id='123456789012', default_region='us-east-1', control_bucket='control',
        migration_role_arn='arn:aws:iam::123456789012:role/current-migration',
        batch_operations_role_arn='arn:aws:iam::123456789012:role/current-batch',
        s3_endpoint_url='https://s3.example.invalid', s3_addressing_style='path',
        archived_at=stamp if archived else None)
    connection.regions = [main.AwsConnectionRegion(aws_region=region, control_bucket='control-'+region,
        sts_endpoint_url='https://sts.example.invalid', active=region=='us-east-1')
        for region in ('us-east-1', 'sa-east-1')]
    session.add(connection)
    session.flush()
    if retired:
        connection.secret_ocid = main.retired_secret_reference(connection)
    if state != 'missing':
        session.add(main.AwsSecretCache(secret_ocid=connection.secret_ocid, name='Different cache name',
            compartment_id='dummy-compartment', schema_version=1 if state=='old-schema' else 2,
            aws_account_id='999999999999' if state=='mismatch' else connection.aws_account_id,
            valid=state!='invalid', validation_error='unsafe raw error must never be fetched',
            refreshed_at=stamp))
    session.commit()
    identity = connection.id
    session.expunge_all()
    return identity


@pytest.mark.parametrize('state,expected', [
    ('compatible', 'COMPATIBLE_AT_LAST_REFRESH'), ('missing', 'UNKNOWN'),
    ('invalid', 'INCOMPATIBLE_AT_LAST_REFRESH'), ('old-schema', 'INCOMPATIBLE_AT_LAST_REFRESH'),
    ('mismatch', 'ACCOUNT_MISMATCH_AT_LAST_REFRESH'),
])
def test_get_is_local_read_only_and_preserves_registered_parameters(session, no_cloud, state, expected):
    identity = seed(session, state=state)
    if session.bind.dialect.name == 'postgresql':
        session.execute(text('SET TRANSACTION READ ONLY'))
    statements = []
    def guard(_connection, _cursor, statement, *_args):
        sql = ' '.join(statement.lower().split())
        statements.append(sql)
        assert not sql.startswith(('insert ', 'update ', 'delete ', 'create ', 'alter '))
        assert not any(token in sql for token in ('validation_error', 'count(', 'sum(', 'group by'))
        assert not any(' from '+table+' ' in sql for table in ('sources', 'objects', 'tasks', 'events'))
    connection = session.connection()
    event.listen(connection, 'before_cursor_execute', guard)
    try:
        result = main.get_aws_connection_configuration(identity, session)
    finally:
        event.remove(connection, 'before_cursor_execute', guard)
    assert result['id'] == identity and result['label'] == 'Local <example>'
    assert result['aws_account_id'] == '123456789012'  # Cache does not replace registered identity.
    assert result['default_region'] == 'us-east-1' and result['control_bucket'] == 'control'
    assert result['migration_role_arn'] == 'arn:aws:iam::123456789012:role/current-migration'
    assert result['batch_operations_role_arn'] == 'arn:aws:iam::123456789012:role/current-batch'
    assert result['private_endpoint']['s3_endpoint_url'] == 'https://s3.example.invalid'
    assert result['private_endpoint']['s3_addressing_style'] == 'path'
    assert [(row['aws_region'], row['active']) for row in result['regions']] == [
        ('sa-east-1', False), ('us-east-1', True)]
    assert result['configuration_origin'] == 'LOCAL_REGISTRY'
    assert result['credentials_validation'] == 'NOT_PERFORMED'
    assert result['secret_metadata']['status'] == expected
    assert (result['secret_metadata']['refreshed_at'] is None) == (state=='missing')
    assert result['schema_version'] == (None if state=='missing' else 1 if state=='old-schema' else 2)
    assert result['expected_schema_version'] == 2
    assert result['redacted_fields'] == ['access_key_id', 'secret_access_key']
    assert 'unsafe raw error' not in json.dumps(result, default=str)
    assert not any(isinstance(item, main.AwsSecretCache) for item in session.identity_map.values())
    assert len(statements) == 3  # One PK, one unique lookup and region metadata; no domain scan.


@pytest.mark.parametrize('retired', [False, True])
def test_archived_and_frozen_metadata_do_not_fetch_credentials(session, no_cloud, retired):
    identity = seed(session, archived=True, retired=retired)
    result = main.get_aws_connection_configuration(identity, session)
    assert result['aws_account_id'] == '123456789012'
    assert result['archived'] is True
    assert [(row['aws_region'], row['active']) for row in result['regions']] == [
        ('sa-east-1', False), ('us-east-1', True)]
    if retired:
        assert result['historical_snapshot'] is True and result['secret_ocid'] is None
        assert result['schema_version'] is None
        assert result['migration_role_arn'] == 'Unavailable in frozen metadata'
    else:
        assert result['configuration_origin'] == 'LOCAL_REGISTRY'
        assert result['secret_metadata']['status'] == 'COMPATIBLE_AT_LAST_REFRESH'


def test_unknown_connection_remains_404_without_cloud_fallback(session, no_cloud):
    with pytest.raises(main.HTTPException) as error:
        main.get_aws_connection_configuration(90001, session)
    assert error.value.status_code == 404


def test_local_configuration_is_available_in_maintenance_but_actions_are_not(http_runtime, no_cloud):
    engine, _ = http_runtime
    with main.SessionLocal() as session:
        identity = seed(session)
    maintenance.enter(engine, actor='local-test', reason='local metadata access')
    path = f'/api/aws-connections/{identity}/configuration'
    assert client_for('ADMIN').get(path).status_code == 200
    assert client_for('VIEWER').get(path).status_code == 403
    assert client_for('OPERATOR').get(path).status_code == 403
    admin = client_for('ADMIN')
    assert admin.post(f'/api/aws-connections/{identity}/precheck', json={}).status_code == 423
    assert admin.post('/api/aws-secrets/refresh', json={}).status_code == 423
    assert maintenance.status(engine)['operations'] == []


def test_precheck_is_still_explicit_admin_csrf_protected_action(http_runtime, monkeypatch):
    with main.SessionLocal() as session:
        identity = seed(session)
    calls = []
    monkeypatch.setattr(main, 'validate_aws_connection', lambda connection: calls.append(connection.id) or {
        'id': connection.id, 'status': 'VALIDATED', 'aws_account_id': connection.aws_account_id})
    admin = client_for('ADMIN')
    path = f'/api/aws-connections/{identity}/precheck'
    assert admin.get(path).status_code == 405
    assert admin.post(path, json={}, headers={'x-raijin-csrf-token': 'wrong'}).status_code == 403
    assert client_for('OPERATOR').post(path, json={}).status_code == 403
    assert calls == []
    assert admin.post(path, json={}).status_code == 200
    assert calls == [identity]
    # A later display must not rerun the precheck.
    assert admin.get(f'/api/aws-connections/{identity}/configuration').status_code == 200
    assert calls == [identity]
