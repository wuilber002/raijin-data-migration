"""Keep the published legacy-region guard while developing async reads."""
import pytest
from fastapi import HTTPException
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

import test_maintenance_http  # Register SQLite BigInteger primary-key adapter.
from app import main


@pytest.mark.parametrize('checkpoint', [False, True])
def test_failed_legacy_source_is_only_revalidated_without_a_checkpoint(monkeypatch, checkpoint):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add_all([
            main.AwsConnection(id=1, label='account', secret_ocid='secret', aws_account_id='123456789012',
                default_region='us-east-1', control_bucket='legacy'),
            main.AwsConnectionRegion(id=1, aws_connection_id=1, aws_region='us-east-1', control_bucket='east', active=True),
            main.AwsConnectionRegion(id=2, aws_connection_id=1, aws_region='sa-east-1', control_bucket='south', active=True),
            main.Source(id=1, name='source', s3_bucket='bucket', destination_bucket='dest', aws_connection_id=1,
                aws_connection_region_id=1, aws_region='us-east-1', aws_bucket_region=None,
                discovery_pages_completed=int(checkpoint)),
            main.DiscoveryJob(id=1, source_id=1, state=main.TaskState.FAILED),
        ])
    monkeypatch.setattr(main, 'inspect_source_aws_topology', lambda probe: {
        'bucket_region':'sa-east-1', 'bucket_access_confirmed':probe.aws_region=='sa-east-1'})
    monkeypatch.setattr(main, 'precheck_source_aws_topology', lambda probe: None)
    with Session() as session:
        if checkpoint:
            with pytest.raises(HTTPException) as error:
                main.revalidate_unstarted_source_region(1, session)
            assert error.value.status_code == 409
            session.rollback()
            assert session.get(main.Source, 1).aws_connection_region_id == 1
        else:
            assert main.revalidate_unstarted_source_region(1, session)['status'] == 'ALIGNED'
            source = session.get(main.Source, 1)
            assert (source.aws_region, source.aws_bucket_region, source.aws_connection_region_id) == ('sa-east-1','sa-east-1',2)
        assert session.get(main.DiscoveryJob, 1).state == main.TaskState.FAILED
    engine.dispose()
