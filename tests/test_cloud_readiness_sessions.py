"""Exercise the authenticated pre-check without contacting either provider."""
import sys
from types import SimpleNamespace

import pytest
from sqlalchemy import event
from sqlalchemy.orm import sessionmaker

from test_maintenance_http import client_for, http_runtime, main
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend', ['http_runtime', 'pricing_postgres'])
def test_cloud_probes_return_database_connections_before_external_io(request, backend, monkeypatch):
    if backend == 'pricing_postgres':
        engine = request.getfixturevalue(backend)
        main.Base.metadata.create_all(engine)
        monkeypatch.setattr(main, 'SessionLocal', sessionmaker(bind=engine))
    else:
        engine, _ = request.getfixturevalue(backend)
    with main.SessionLocal.begin() as session:
        session.add_all([main.MigrationProject(id=i, name=f'project-{i}') for i in (1, 2)])
        for i in range(1, 5):
            connection = main.AwsConnection(id=100+i, label=f'aws-{i}', secret_ocid=f'fake-{i}',
                aws_account_id='000000000000', default_region='us-east-1', control_bucket='control',
                regions=[main.AwsConnectionRegion(aws_region='us-east-1')])
            session.add(main.Source(name=f'source-{i}', migration_project_id=2 if i==3 else 1,
                aws_connection=connection, aws_region='us-east-1', s3_bucket='input',
                destination_bucket=f'output-{i}', archived_at=main.utcnow() if i==4 else None))

    observations = []
    region_reads = []
    def observe(name):
        observations.append((name, engine.pool.checkedout()))
    def validate(connection):
        observe(connection.label)
        return dict(aws_account_id=connection.aws_account_id,
                    regions=[r.aws_region for r in connection.regions if r.active])
    def capture(_conn, _cursor, statement, *_args):
        if 'FROM aws_connection_regions' in statement:
            region_reads.append(1)
    storage = SimpleNamespace(list_objects=lambda ns, bucket, limit: observe(bucket))
    sdk = SimpleNamespace(auth=SimpleNamespace(signers=SimpleNamespace(
        InstancePrincipalsSecurityTokenSigner=lambda: observe('signer'))),
        secrets=SimpleNamespace(SecretsClient=lambda *args, **kwargs: None))
    monkeypatch.setitem(sys.modules, 'oci', sdk)
    monkeypatch.setattr(main, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(main, 'oci_object_storage_client', lambda *_: storage)
    monkeypatch.setattr(main, 'resolve_object_storage_namespace', lambda *a, **kw: ('test','configured'))
    monkeypatch.setattr(main, 'validate_aws_connection', validate)
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        if backend == 'http_runtime':
            client = client_for('ADMIN')
            try:
                assert client.get('/api/readiness?project_id=999').status_code == 404
                assert not observations
                with engine.begin() as c:
                    main.console_validation_evidence.install(c)
                response = client.post('/api/readiness/validate?project_id=1', json={'request_key':'a'*32})
                assert response.status_code == 200
                result = response.json()
            finally:
                client.close()
        else:
            with main.SessionLocal() as session:
                result = main.collect_oci_readiness(1, session=session)
        assert observations == [(name, 0) for name in ('signer','aws-1','aws-2','output-1','output-2')]
        assert len(region_reads) == 1
        assert sum(c['status']=='VALIDATED' for c in result['checks']) == 2
        observations.clear()
        with main.SessionLocal() as session:
            main.collect_oci_readiness(session=session)
        assert observations == [(name, 0) for name in (
            'signer','aws-1','aws-2','aws-3','output-1','output-2','output-3')]
        assert len(region_reads) == 2
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
