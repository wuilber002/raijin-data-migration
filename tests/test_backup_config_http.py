from datetime import datetime, timedelta, timezone

import pytest
from app import backup_config, backup_oci_identity, console_read_admission
from app import main, maintenance
from test_maintenance_http import http_runtime, client_for

ROOT = '/api/admin/postgres-backup'


@pytest.mark.parametrize('endpoint,family',[
    ('configuration','backup-configuration'),('buckets','backup-bucket-catalog')])
def test_managed_backup_reads_wait_and_legacy_contract_is_preserved(http_runtime,monkeypatch,endpoint,family):
    calls=[]
    monkeypatch.setattr(console_read_admission,'try_admit',lambda _connection,name:calls.append(name) or False)
    assert client_for('VIEWER').get(f'{ROOT}/{endpoint}?managed_read=true').status_code==403
    admin=client_for('ADMIN')
    response=admin.get(f'{ROOT}/{endpoint}?managed_read=true')
    assert response.status_code==202 and response.json()['raijin_async_read']['state']=='WAITING'
    assert calls==[family]
    assert admin.get(f'{ROOT}/{endpoint}').status_code==200
    assert calls==[family]


def draft(**changes):
    return dict(revision=0, bucket='backup',
                automatic_prefix='postgres/daily', update_prefix='postgres/update', restore_prefix='postgres/restore',
                automatic_enabled=False, cron='0 2 * * *', timezone='America/Sao_Paulo') | changes


def test_admin_csrf_discovery_and_revision(http_runtime, monkeypatch):
    calls = []
    def discover(region, bucket, *, expected_bucket_id):
        calls.append((region, bucket, expected_bucket_id))
        return {'namespace': 'real-ns', 'tenancy_id': 'ocid1.tenancy.test', 'region': region,
                'bucket': bucket, 'read_checked': True, 'write_checked': False}
    monkeypatch.setattr(backup_oci_identity, 'discover_and_check_bucket', discover)
    with main.SessionLocal.begin() as session:
        session.add(main.OciBucketCache(id=1, bucket_ocid='ocid1.bucket.oc1.vcp.example', name='backup', lifecycle_state='active'))
    assert client_for('VIEWER').get(ROOT + '/configuration').status_code == 403
    admin = client_for('ADMIN')
    assert admin.post(ROOT + '/configuration', json=draft(),
                      headers={'x-raijin-csrf-token': 'wrong'}).status_code == 403
    assert calls == []
    assert admin.get(ROOT + '/configuration').json() == {'configured': False, 'last_executions': {}, 'recent_executions': []}
    result = admin.post(ROOT + '/configuration', json=draft())
    assert result.status_code == 200, result.text
    assert result.json()['namespace'] == 'real-ns'
    assert result.json()['region'] == 'sa-vinhedo-1'
    assert calls[0] == ('sa-vinhedo-1', 'backup', 'ocid1.bucket.oc1.vcp.example')
    assert result.json()['revision'] == 1
    assert 'tenancy_id' not in result.json()
    assert admin.post(ROOT + '/configuration', json=draft()).status_code == 409
    assert admin.post(ROOT + '/configuration', json=draft(revision=1, namespace='spoofed')).status_code == 422
    assert admin.post(ROOT + '/configuration', json=draft(revision=1, region='sa-saopaulo-1')).status_code == 422
    access = admin.post(ROOT + '/test-access', json={'bucket': 'backup'})
    assert access.status_code == 200 and access.json()['write_checked'] is False
    run = admin.post(ROOT + '/run', json={'request_id': 'a' * 32})
    assert run.status_code == 202 and run.json()['state'] == 'PENDING'
    assert admin.post(ROOT + '/run', json={'request_id': 'a' * 32}).status_code == 202
    assert admin.post(ROOT + '/run', json={'request_id': 'b' * 32}).status_code == 409
    assert admin.get(ROOT + '/configuration').json()['manual_pending'] is True


def test_failed_cloud_discovery_never_saves_or_exposes_error(http_runtime, monkeypatch):
    def fail(*args): raise RuntimeError('do-not-expose-token')
    monkeypatch.setattr(backup_oci_identity, 'discover_and_check_bucket', fail)
    with main.SessionLocal.begin() as session:
        session.add(main.OciBucketCache(id=1, bucket_ocid='ocid1.bucket.oc1.vcp.example', name='backup', lifecycle_state='ACTIVE'))
    admin = client_for('ADMIN')
    result = admin.post(ROOT + '/configuration', json=draft())
    assert result.status_code == 502 and 'do-not-expose-token' not in result.text
    assert admin.get(ROOT + '/configuration').json() == {'configured': False, 'last_executions': {}, 'recent_executions': []}


def test_update_without_backup_configuration_never_enters_maintenance(http_runtime, monkeypatch):
    engine, _ = http_runtime
    revision = 'a' * 40
    monkeypatch.setattr(main, 'console_update_control_state', lambda: {
        'pending': False, 'state': 'AVAILABLE', 'available_revision': revision})
    result = client_for('ADMIN').post('/api/admin/updates/apply', json={
        'revision': revision, 'enter_maintenance': True})
    assert result.status_code == 409
    assert 'backup pré-atualização' in result.json()['detail']
    assert not maintenance.status(engine)['active']


def test_latest_update_is_not_hidden_by_many_daily_backups(http_runtime):
    engine, _ = http_runtime
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    rows = [dict(id=f'{number:032x}', kind='daily', state='FAILED',
                 configuration_revision=1, started_at=start + timedelta(days=number))
            for number in range(1, 56)]
    rows.append(dict(id='f' * 32, kind='update', state='FAILED',
                     configuration_revision=1, started_at=start))
    with engine.begin() as connection:
        connection.execute(backup_config.executions.insert(), rows)
    result = client_for('ADMIN').get(ROOT + '/configuration')
    assert result.status_code == 200
    assert result.json()['last_executions']['update']['id'] == 'f' * 32
    assert len(result.json()['recent_executions']) == 20


def test_inventory_marks_all_projects_and_rejects_used_or_unknown_bucket(http_runtime, monkeypatch):
    calls = []
    monkeypatch.setattr(backup_oci_identity, 'discover_and_check_bucket', lambda *args: calls.append(args))
    with main.SessionLocal.begin() as session:
        session.add_all([main.OciBucketCache(id=1, bucket_ocid='oci-1', name='backup', lifecycle_state='ACTIVE'),
                         main.OciBucketCache(id=2, bucket_ocid='oci-2', name='used', lifecycle_state='active'),
                         main.OciBucketCache(id=3, bucket_ocid='oci-3', name='inactive', lifecycle_state='deleted'),
                         main.OciBucketCache(id=4, bucket_ocid='oci-4', name='unknown', lifecycle_state=None),
                         main.MigrationProject(id=1, name='Projeto A'), main.MigrationProject(id=2, name='Projeto B')])
        session.add_all([main.Source(id=1, name='source-a', s3_bucket='a', aws_region='us-east-1', destination_bucket='used', migration_project_id=1),
                         main.Source(id=2, name='source-b', s3_bucket='b', aws_region='us-east-1', destination_bucket='used', migration_project_id=2)])
    admin = client_for('ADMIN')
    result = admin.get(ROOT + '/buckets')
    assert result.status_code == 200
    assert next(item for item in result.json()['buckets'] if item['name'] == 'used')['projects'] == ['Projeto A', 'Projeto B']
    for bucket in ('used', 'missing', 'inactive', 'unknown'):
        assert admin.post(ROOT + '/configuration', json=draft(bucket=bucket)).status_code == 409
    assert calls == []


def test_bucket_becoming_used_during_oci_check_is_not_saved(http_runtime, monkeypatch):
    with main.SessionLocal.begin() as session:
        session.add(main.OciBucketCache(id=1, bucket_ocid='ocid1.bucket.oc1.vcp.example', name='backup', lifecycle_state='ACTIVE'))
    def discover(region, bucket, *, expected_bucket_id):
        with main.SessionLocal.begin() as session:
            session.add(main.Source(id=1, name='source', s3_bucket='s3', aws_region='us-east-1', destination_bucket='backup'))
        return {'namespace': 'ns', 'tenancy_id': 'tenancy', 'region': region, 'bucket': bucket}
    monkeypatch.setattr(backup_oci_identity, 'discover_and_check_bucket', discover)
    admin = client_for('ADMIN')
    assert admin.post(ROOT + '/configuration', json=draft()).status_code == 409
    assert admin.get(ROOT + '/configuration').json()['configured'] is False


def test_ambiguous_and_unresolvable_region_never_call_oci(http_runtime, monkeypatch):
    calls = []
    monkeypatch.setattr(backup_oci_identity, 'discover_and_check_bucket', lambda *args, **kwargs: calls.append(args))
    with main.SessionLocal.begin() as session:
        session.add_all([main.OciBucketCache(id=1, bucket_ocid='ocid1.bucket.oc1.gru.one', name='duplicate', lifecycle_state='active'),
                         main.OciBucketCache(id=2, bucket_ocid='ocid1.bucket.oc1.vcp.two', name='duplicate', lifecycle_state='active'),
                         main.OciBucketCache(id=3, bucket_ocid='private:ns:bucket', name='unknown', lifecycle_state='active')])
    admin = client_for('ADMIN')
    listing = admin.get(ROOT + '/buckets').json()['buckets']
    assert all(item['ambiguous'] for item in listing if item['name'] == 'duplicate')
    assert next(item for item in listing if item['name'] == 'unknown')['region'] is None
    for bucket in ('duplicate', 'unknown'):
        assert admin.post(ROOT + '/test-access', json={'bucket':bucket}).status_code == 409
        assert admin.post(ROOT + '/configuration', json=draft(bucket=bucket)).status_code == 409
    assert calls == []


def test_wrong_ocid_is_explained_without_saving(http_runtime, monkeypatch):
    with main.SessionLocal.begin() as session:
        session.add(main.OciBucketCache(id=1, bucket_ocid='ocid1.bucket.oc1.vcp.example', name='backup', lifecycle_state='active'))
    def mismatch(*args, **kwargs):
        raise ValueError('bucket OCID mismatch')
    monkeypatch.setattr(backup_oci_identity, 'discover_and_check_bucket', mismatch)
    admin = client_for('ADMIN')
    result = admin.post(ROOT + '/configuration', json=draft())
    assert result.status_code == 409 and result.json()['code'] == 'BACKUP_BUCKET_IDENTITY_MISMATCH'
    assert admin.get(ROOT + '/configuration').json()['configured'] is False


def test_private_inventory_resolves_region_before_saving(http_runtime, monkeypatch):
    with main.SessionLocal.begin() as session:
        session.add(main.OciBucketCache(id=1, bucket_ocid='private:ns:backup', name='backup', lifecycle_state='ACTIVE'))
    calls = []
    def lookup(bucket, synthetic):
        calls.append((bucket, synthetic))
        return {'namespace':'ns', 'tenancy_id':'tenancy', 'region':'sa-vinhedo-1', 'bucket':bucket,
                'read_checked':True, 'write_checked':False}
    monkeypatch.setattr(backup_oci_identity, 'discover_private_bucket', lookup)
    admin = client_for('ADMIN')
    item = admin.get(ROOT + '/buckets').json()['buckets'][0]
    assert item['region'] is None and item['resolvable'] is True
    assert admin.post(ROOT + '/test-access', json={'bucket':'backup'}).json()['region'] == 'sa-vinhedo-1'
    saved = admin.post(ROOT + '/configuration', json=draft())
    assert saved.status_code == 200 and saved.json()['region'] == 'sa-vinhedo-1'
    assert calls == [('backup', 'private:ns:backup')] * 2
