"""Read-only bootstrap must not turn a connection default into a source route."""
from types import SimpleNamespace
import json

import pytest
from sqlalchemy import BigInteger, create_engine, event, select
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from fastapi import HTTPException

from app import main
from test_cost_pricing_reads_postgres import pricing_postgres


def test_source_without_regional_profile_does_not_advertise_legacy_endpoint():
    account = main.AwsConnection(id=1, label='account', secret_ocid='secret',
        aws_account_id='123456789012', default_region='us-east-1', control_bucket='legacy',
        s3_endpoint_url='https://legacy-private.example')
    source = main.Source(name='source', s3_bucket='bucket', destination_bucket='dest',
        aws_region='us-east-1', aws_bucket_region='us-east-1', aws_connection_id=1,
        aws_connection=account, aws_endpoint_snapshot_json='{}')
    assert main.source_s3_transfer_endpoint_mode(source) == 'UNCONFIGURED'


def test_freeze_source_endpoint_refuses_legacy_connection_fallback(monkeypatch):
    connection = SimpleNamespace(s3_endpoint_url='https://legacy.example')
    source = SimpleNamespace(aws_connection_region=None, aws_endpoint_snapshot_json='original')
    monkeypatch.setattr(main, 'connection_endpoint_configuration',
        lambda *_: pytest.fail('Não deve usar endpoint legado'))
    with pytest.raises(RuntimeError, match='no regional profile'):
        main.freeze_source_endpoint_configuration(source, connection)
    assert source.aws_endpoint_snapshot_json == 'original'


def test_freeze_source_endpoint_rejects_profile_from_another_connection():
    connection = SimpleNamespace(id=1)
    source = SimpleNamespace(aws_connection_region=SimpleNamespace(aws_connection_id=2),
                             aws_endpoint_snapshot_json='original')
    with pytest.raises(RuntimeError, match='does not belong'):
        main.freeze_source_endpoint_configuration(source, connection)
    assert source.aws_endpoint_snapshot_json == 'original'


def test_freeze_source_endpoint_rejects_profile_from_another_region():
    connection = SimpleNamespace(id=1)
    source = SimpleNamespace(aws_region='sa-east-1',
        aws_connection_region=SimpleNamespace(aws_connection_id=1, aws_region='us-east-1'),
        aws_endpoint_snapshot_json='original')
    with pytest.raises(RuntimeError, match='does not match'):
        main.freeze_source_endpoint_configuration(source, connection)
    assert source.aws_endpoint_snapshot_json == 'original'


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_persisted_source_panel_refreshes_regional_alignment(request, monkeypatch, backend):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        account = main.AwsConnection(id=222, label='panel', secret_ocid='secret',
            aws_account_id='123456789012', default_region='us-east-1', control_bucket='legacy')
        profile = main.AwsConnectionRegion(id=222, aws_connection=account, aws_region='us-east-1',
            control_bucket='regional', active=True, s3_addressing_style='auto')
        source = main.Source(id=222, name='panel-source', s3_bucket='bucket', destination_bucket='dest',
            aws_region='us-east-1', aws_bucket_region='us-east-1', aws_connection=account,
            aws_connection_region=profile)
        main.freeze_source_endpoint_configuration(source, account)
        session.add(source)
    stale = {'items':[{'id':222, 'name':'panel-source', 'aws_region_alignment':{'ready':True},
                       's3_transfer_endpoint_mode':'PUBLIC'}, {'id':999, 'name':'deleted',
                       'aws_region_alignment':{'ready':True}, 's3_transfer_endpoint_mode':'PRIVATE'}]}
    monkeypatch.setattr(main.console_read_panels, 'read', lambda *_args: stale)
    with Session() as session:
        assert main.list_sources(session)[0]['aws_region_alignment']['ready'] is True
        with Session.begin() as other:
            other.get(main.AwsConnectionRegion, 222).active = False
        rows = main.list_sources(session)
        assert rows[0]['aws_region_alignment']['status'] == 'INACTIVE_REGION_PROFILE'
        assert rows[0]['s3_transfer_endpoint_mode'] == 'UNCONFIGURED'
        assert rows[1]['aws_region_alignment']['ready'] is False
        assert rows[1]['s3_transfer_endpoint_mode'] == 'UNCONFIGURED'
        assert stale['items'][0]['aws_region_alignment']['ready'] is True
    if backend == 'sqlite':
        engine.dispose()


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_pricing_regions_include_regional_profiles_and_observed_buckets(request, backend):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        account = main.AwsConnection(id=222, label='pricing-test', secret_ocid='pricing-secret',
            aws_account_id='123456789012', default_region='us-east-1', control_bucket='legacy')
        session.add_all([account,
            main.AwsConnectionRegion(id=222, aws_connection=account, aws_region='us-west-2',
                control_bucket='regional', active=True),
            main.AwsConnectionRegion(id=223, aws_connection=account, aws_region='ap-south-1',
                control_bucket='inactive', active=False),
            main.Source(id=222, name='pricing-source', s3_bucket='bucket', destination_bucket='dest',
                aws_region='us-east-1', aws_bucket_region='sa-east-1', aws_connection=account)])
    with Session() as session:
        regions = main.active_pricing_regions(session)
        assert {'us-east-1', 'us-west-2', 'sa-east-1'}.issubset(regions)
        assert 'ap-south-1' not in regions
        session.add_all([
            main.GlobalAwsPricing(aws_region='us-east-1', currency='USD', fetched_at=main.utcnow(),
                                  rates_json=json.dumps({'aws_batch_job_usd': 0})),
            main.GlobalAwsPricing(aws_region='ap-south-1', currency='USD'),
            main.GlobalAwsPricing(aws_region='us-west-2', currency='USD', error='failed'),
        ])
        session.commit()
        expected = [main.global_pricing_summary(session, region) for region in regions]
        calls = []
        event.listen(session.connection(), 'before_cursor_execute', lambda *args: calls.append(args[2]))
        assert main.get_global_aws_pricing(session) == expected
        assert len(calls) == 1
    if backend == 'sqlite':
        engine.dispose()


def test_regional_profile_edits_preserve_associated_source_routes():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add(main.AwsConnection(id=1, label='connection', secret_ocid='secret',
            aws_account_id='123456789012', default_region='us-east-1', control_bucket='control'))
        session.add_all([
            main.AwsConnectionRegion(id=1, aws_connection_id=1, aws_region='us-east-1', control_bucket='old-control', active=True),
            main.AwsConnectionRegion(id=2, aws_connection_id=1, aws_region='sa-east-1', control_bucket='old-control', active=True),
            main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
                aws_connection_id=1, aws_connection_region_id=1, destination_bucket='dest'),
        ])
    with Session() as session:
        payload = main.AwsConnectionRegionUpdate(aws_region='us-east-1', control_bucket='new-control', access_mode='PUBLIC')
        with pytest.raises(HTTPException) as error:
            main.update_aws_connection_region(1, 1, payload, session)
        assert error.value.status_code == 409
        assert session.get(main.AwsConnectionRegion, 1).control_bucket == 'old-control'
        session.rollback()
        unchanged = main.AwsConnectionRegionUpdate(aws_region='us-east-1', control_bucket='old-control', access_mode='PUBLIC')
        assert main.update_aws_connection_region(1, 1, unchanged, session)['control_bucket'] == 'old-control'
        free = main.AwsConnectionRegionUpdate(aws_region='sa-east-1', control_bucket='new-control', access_mode='PUBLIC')
        assert main.update_aws_connection_region(1, 2, free, session)['control_bucket'] == 'new-control'
    engine.dispose()


@pytest.mark.parametrize('has_history', [False, True])
def test_revalidate_unused_source_never_starts_work(monkeypatch, has_history):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add(main.AwsConnection(id=1, label='connection', secret_ocid='secret',
            aws_account_id='123456789012', default_region='us-east-1', control_bucket='control'))
        session.add(main.AwsConnectionRegion(id=1, aws_connection_id=1, aws_region='us-east-1',
            control_bucket='control', active=True))
        session.add(main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection_id=1, destination_bucket='dest'))
        if has_history:
            session.add(main.DiscoveryJob(source_id=1, state=main.TaskState.SUCCEEDED))
    checked = []
    def check(probe):
        checked.append(probe.aws_connection_region.aws_region)
        return {'bucket_region': 'us-east-1', 'bucket_access_confirmed': True}
    monkeypatch.setattr(main, 'inspect_source_aws_topology', check)
    with Session() as session:
        if has_history:
            with pytest.raises(HTTPException) as error:
                main.revalidate_unstarted_source_region(1, session)
            assert error.value.status_code == 409
            session.rollback()
            assert session.get(main.Source, 1).aws_connection_region_id is None
        else:
            result = main.revalidate_unstarted_source_region(1, session)
            assert result['status'] == 'ALIGNED' and result['work_started'] is False
            assert session.get(main.Source, 1).aws_connection_region_id == 1
        assert checked == ([] if has_history else ['us-east-1'])
    engine.dispose()


@pytest.mark.parametrize('known', [False, True])
@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_region_detection_uses_other_route_without_testing_matching_endpoint(monkeypatch,request,known,backend):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add_all([
            main.AwsConnection(id=12,label='connection',secret_ocid='secret',
                aws_account_id='123456789012',default_region='sa-east-1',control_bucket='legacy'),
            main.AwsConnectionRegion(id=1,aws_connection_id=12,aws_region='sa-east-1',control_bucket='south',active=True),
            main.AwsConnectionRegion(id=2,aws_connection_id=12,aws_region='us-east-1',control_bucket='east',active=True),
            main.Source(id=1,name='source',s3_bucket='bucket',destination_bucket='dest',aws_connection_id=12,
                aws_connection_region_id=1 if known else None,aws_region='sa-east-1',
                aws_bucket_region='sa-east-1' if known else None),
            main.DiscoveryJob(id=1,source_id=1,state=main.TaskState.FAILED),
        ])
    calls=[]
    def inspect(probe):
        calls.append(probe.aws_region)
        if probe.aws_region=='sa-east-1':raise RuntimeError('private endpoint timeout')
        return {'bucket_region':'sa-east-1','bucket_access_confirmed':False}
    monkeypatch.setattr(main,'inspect_source_aws_topology',inspect)
    monkeypatch.setattr(main,'precheck_source_aws_topology',lambda *_:pytest.fail('Location check repeated access validation'))
    with Session() as session:
        result=main.revalidate_unstarted_source_region(1,session)
        source=session.get(main.Source,1)
        assert calls==['sa-east-1','us-east-1']
        assert (source.aws_region,source.aws_bucket_region,source.aws_connection_region_id)==('sa-east-1','sa-east-1',1)
        assert result['status']=='ALIGNED' and not result['work_started'] and not result['bucket_access_confirmed']
        assert session.get(main.DiscoveryJob,1).state==main.TaskState.FAILED
    if backend=='sqlite':engine.dispose()


@pytest.mark.parametrize('condition', ['safe', 'inventory', 'checkpoint', 'missing_profile', 'concurrent_inventory'])
@pytest.mark.parametrize('old_profile', [None, 1])
@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_revalidate_legacy_failed_discovery_preserves_work_and_confirms_route(monkeypatch, request, condition, old_profile, backend, tmp_path):
    engine = (create_engine(f'sqlite+pysqlite:///{tmp_path / "concurrent.sqlite"}') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add_all([
            main.AwsConnection(id=12, label='connection', secret_ocid='secret',
                aws_account_id='123456789012', default_region='us-east-1', control_bucket='legacy'),
            main.AwsConnectionRegion(id=1, aws_connection_id=12, aws_region='us-east-1', control_bucket='east', active=True),
            main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
                aws_bucket_region=None, aws_connection_id=12, aws_connection_region_id=old_profile,
                destination_bucket='dest', discovery_pages_completed=1 if condition == 'checkpoint' else 0),
            main.DiscoveryJob(id=1, source_id=1, state=main.TaskState.FAILED),
        ])
        if condition != 'missing_profile':
            session.add(main.AwsConnectionRegion(id=2, aws_connection_id=12, aws_region='sa-east-1', control_bucket='south', active=True))
        if condition == 'inventory':
            session.add(main.ObjectRecord(source_id=1, object_key='existing', size_bytes=1))
    from threading import Event
    inventory_written = Event()
    def inspect(probe):
        if condition == 'concurrent_inventory' and probe.aws_region == 'sa-east-1':
            with Session.begin() as other:
                other.add(main.ObjectRecord(source_id=1, object_key='concurrent', size_bytes=1))
            inventory_written.set()
        elif condition == 'concurrent_inventory':
            assert inventory_written.wait(5)
        return {'bucket_region':'sa-east-1', 'bucket_access_confirmed':probe.aws_region == 'sa-east-1'}
    monkeypatch.setattr(main, 'inspect_source_aws_topology', inspect)
    checked=[]
    monkeypatch.setattr(main, 'precheck_source_aws_topology', lambda probe: checked.append(probe.aws_region))
    with Session() as session:
        if condition == 'safe':
            result=main.revalidate_unstarted_source_region(1, session)
            assert result['status']=='ALIGNED'
            source=session.get(main.Source, 1)
            assert (source.aws_region, source.aws_bucket_region, source.aws_connection_region_id)==('sa-east-1','sa-east-1',2)
        elif condition == 'missing_profile' and old_profile is None:
            result=main.revalidate_unstarted_source_region(1, session)
            assert result['status']=='PROFILE_REVALIDATION_REQUIRED'
        else:
            with pytest.raises(HTTPException) as error:
                main.revalidate_unstarted_source_region(1, session)
            assert error.value.status_code==409
            session.rollback()
            source=session.get(main.Source, 1)
            assert (source.aws_region, source.aws_bucket_region, source.aws_connection_region_id)==('us-east-1',None,old_profile)
        assert session.get(main.DiscoveryJob, 1).state==main.TaskState.FAILED
    if backend == 'sqlite':
        engine.dispose()


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_revalidate_unknown_region_tries_another_active_profile(monkeypatch, request, backend):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add_all([
            main.AwsConnection(id=12, label='connection', secret_ocid='secret',
                aws_account_id='123456789012', default_region='', control_bucket='legacy'),
            main.AwsConnectionRegion(id=1, aws_connection_id=12, aws_region='sa-east-1',
                control_bucket='south', active=True),
            main.AwsConnectionRegion(id=2, aws_connection_id=12, aws_region='us-east-1',
                control_bucket='east', active=True),
            main.Source(id=1, name='source', s3_bucket='bucket', aws_region='',
                aws_bucket_region=None, aws_connection_id=12, destination_bucket='dest'),
        ])
    seen = []
    def inspect(probe):
        seen.append(probe.aws_region)
        if probe.aws_region == 'sa-east-1':
            raise RuntimeError('unreachable endpoint')
        return {'bucket_region':'us-east-1', 'bucket_access_confirmed':True}
    monkeypatch.setattr(main, 'inspect_source_aws_topology', inspect)
    with Session() as session:
        result = main.revalidate_unstarted_source_region(1, session)
        assert seen == ['sa-east-1', 'us-east-1']
        assert result['status'] == 'ALIGNED' and result['work_started'] is False
        assert session.get(main.Source, 1).aws_connection_region_id == 2
    if backend == 'sqlite':
        engine.dispose()


@pytest.mark.parametrize('confirmation', ['success', 'changed_profile', 'changed_discovery_profile'])
@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_revalidate_unknown_region_confirms_matching_profile_without_second_click(monkeypatch, request, confirmation, backend, tmp_path):
    engine = (create_engine(f'sqlite+pysqlite:///{tmp_path / "profile.sqlite"}') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add_all([
            main.AwsConnection(id=12, label='connection', secret_ocid='secret',
                aws_account_id='123456789012', default_region='', control_bucket='legacy'),
            main.AwsConnectionRegion(id=1, aws_connection_id=12, aws_region='sa-east-1',
                control_bucket='south', active=True),
            main.AwsConnectionRegion(id=2, aws_connection_id=12, aws_region='us-east-1',
                control_bucket='east', active=True),
            main.Source(id=1, name='source', s3_bucket='bucket', aws_region='',
                aws_bucket_region=None, aws_connection_id=12, destination_bucket='dest'),
        ])
    seen = []
    def inspect(probe):
        seen.append((probe.aws_region, probe.aws_connection_region.id))
        if probe.aws_region == 'us-east-1':
            raise RuntimeError('indisponível para o teste')
        if confirmation in ('changed_profile', 'changed_discovery_profile'):
            with Session.begin() as other:
                other.get(main.AwsConnectionRegion, 2 if confirmation == 'changed_profile' else 1).active = False
        return {'bucket_region':'us-east-1', 'bucket_access_confirmed':False}
    monkeypatch.setattr(main, 'inspect_source_aws_topology', inspect)
    with Session() as session:
        if confirmation == 'success':
            result = main.revalidate_unstarted_source_region(1, session)
            assert result['status'] == 'ALIGNED' and result['work_started'] is False
            assert ('sa-east-1', 1) in seen
            assert result['bucket_access_confirmed'] is False
            assert session.get(main.Source, 1).aws_connection_region_id == 2
        else:
            with pytest.raises(HTTPException) as error:
                main.revalidate_unstarted_source_region(1, session)
            assert error.value.status_code == 409
            session.rollback()
            assert session.get(main.Source, 1).aws_connection_region_id is None
    if backend == 'sqlite':
        engine.dispose()


@pytest.mark.parametrize('state,allowed', [(main.TaskState.FAILED, True),
    (main.TaskState.CANCELLED, True), (main.TaskState.READY, False),
    (main.TaskState.RUNNING, False), (main.TaskState.SUCCEEDED, False)])
@pytest.mark.parametrize('inventory', [False, True])
@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_revalidate_only_allows_failed_or_cancelled_discovery_without_inventory(monkeypatch, request, state, allowed, inventory, backend):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add_all([
            main.AwsConnection(id=12, label='connection', secret_ocid='secret',
                aws_account_id='123456789012', default_region='us-east-1', control_bucket='legacy'),
            main.AwsConnectionRegion(id=1, aws_connection_id=12, aws_region='us-east-1',
                control_bucket='regional', active=True),
            main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
                aws_bucket_region='us-east-1', aws_connection_id=12, destination_bucket='dest'),
            main.DiscoveryJob(id=1, source_id=1, state=state),
        ])
        if inventory:
            session.add(main.ObjectRecord(source_id=1, object_key='object', size_bytes=1))
    monkeypatch.setattr(main, 'inspect_source_aws_topology', lambda _probe: {
        'bucket_region':'us-east-1', 'bucket_access_confirmed':True})
    with Session() as session:
        if allowed and not inventory:
            assert main.revalidate_unstarted_source_region(1, session)['status'] == 'ALIGNED'
            assert session.get(main.Source, 1).aws_connection_region_id == 1
        else:
            with pytest.raises(HTTPException) as error:
                main.revalidate_unstarted_source_region(1, session)
            assert error.value.status_code == 409
            session.rollback()
            assert session.get(main.Source, 1).aws_connection_region_id is None
        assert session.get(main.DiscoveryJob, 1).state == state
    if backend == 'sqlite':
        engine.dispose()


@pytest.mark.parametrize('new_work', ['discovery', 'inventory'])
@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_revalidation_rejects_work_created_during_aws_probe(monkeypatch, request, new_work, backend, tmp_path):
    engine = (create_engine(f'sqlite+pysqlite:///{tmp_path / "new-work.sqlite"}') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add_all([
            main.AwsConnection(id=12, label='connection', secret_ocid='secret',
                aws_account_id='123456789012', default_region='us-east-1', control_bucket='legacy'),
            main.AwsConnectionRegion(id=1, aws_connection_id=12, aws_region='us-east-1',
                control_bucket='regional', active=True),
            main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
                aws_bucket_region='us-east-1', aws_connection_id=12, destination_bucket='dest'),
            main.DiscoveryJob(id=1, source_id=1, state=main.TaskState.FAILED),
        ])
    def probe(_source):
        with Session.begin() as other:
            if new_work == 'discovery':
                other.add(main.DiscoveryJob(id=2, source_id=1, state=main.TaskState.READY))
            else:
                other.add(main.ObjectRecord(source_id=1, object_key='new-object', size_bytes=1))
        return {'bucket_region':'us-east-1', 'bucket_access_confirmed':True}
    monkeypatch.setattr(main, 'inspect_source_aws_topology', probe)
    with Session() as session:
        with pytest.raises(HTTPException) as error:
            main.revalidate_unstarted_source_region(1, session)
        assert error.value.status_code == 409
        session.rollback()
        assert session.get(main.Source, 1).aws_connection_region_id is None
        assert session.get(main.DiscoveryJob, 1).state == main.TaskState.FAILED
        if new_work == 'discovery':
            assert session.get(main.DiscoveryJob, 2).state == main.TaskState.READY
        else:
            assert session.scalar(select(main.ObjectRecord.id).where(main.ObjectRecord.source_id == 1)) is not None
    if backend == 'sqlite':
        engine.dispose()


@pytest.mark.parametrize('changed', ['profile', 'connection', 'source'])
def test_revalidate_refuses_configuration_change_during_network_probe(monkeypatch, changed, tmp_path):
    engine = create_engine(f'sqlite+pysqlite:///{tmp_path / "changed.sqlite"}')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add(main.AwsConnection(id=1, label='connection', secret_ocid='secret',
            aws_account_id='123456789012', default_region='us-east-1', control_bucket='control'))
        session.add(main.AwsConnectionRegion(id=1, aws_connection_id=1, aws_region='us-east-1',
            control_bucket='old-control', active=True))
        session.add(main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection_id=1, destination_bucket='dest'))
    def change_during_probe(_probe):
        with Session.begin() as other:
            if changed == 'profile':
                other.get(main.AwsConnectionRegion, 1).control_bucket = 'new-control'
            elif changed == 'connection':
                other.get(main.AwsConnection, 1).secret_ocid = 'replacement-secret'
            else:
                other.get(main.Source, 1).s3_bucket = 'replacement-bucket'
        return {'bucket_region':'us-east-1', 'bucket_access_confirmed':True}
    monkeypatch.setattr(main, 'inspect_source_aws_topology', change_during_probe)
    with Session() as session:
        with pytest.raises(HTTPException, match='mudou durante a validação') as error:
            main.revalidate_unstarted_source_region(1, session)
        assert error.value.status_code == 409
        session.rollback()
        assert session.get(main.Source, 1).aws_connection_region_id is None
    engine.dispose()


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
@pytest.mark.parametrize('changed', ['source', 'connection', 'profile', 'failure', 'none'])
def test_source_precheck_does_not_apply_stale_or_failed_observation(monkeypatch, changed, backend, request):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        connection = main.AwsConnection(id=12, label='connection', secret_ocid='secret',
            aws_account_id='123456789012', default_region='us-east-1', control_bucket='control')
        profile = main.AwsConnectionRegion(id=1, aws_connection=connection, aws_region='us-east-1',
            control_bucket='control', active=True, s3_addressing_style='auto')
        source = main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection=connection, aws_connection_region=profile,
            destination_bucket='dest')
        main.freeze_source_endpoint_configuration(source, connection)
        session.add(source)
    def check(probe):
        if changed == 'failure':
            probe.aws_bucket_region = 'sa-east-1'
            raise RuntimeError('provider failure')
        if changed != 'none':
            with Session.begin() as other:
                if changed == 'source': other.get(main.Source, 1).s3_bucket = 'new-bucket'
                elif changed == 'connection': other.get(main.AwsConnection, 12).secret_ocid = 'new-secret'
                else: other.get(main.AwsConnectionRegion, 1).control_bucket = 'new-control'
        return {'bucket_region':'us-east-1', 'connection_region':'us-east-1', 'endpoint_mode':'PUBLIC'}
    monkeypatch.setattr(main, 'precheck_source_aws_topology', check)
    with Session() as session:
        if changed == 'none':
            assert main.precheck_source_aws(1, session)['bucket_region'] == 'us-east-1'
        else:
            with pytest.raises(HTTPException) as error:
                main.precheck_source_aws(1, session)
            assert error.value.status_code == (422 if changed == 'failure' else 409)
        session.rollback()
        assert session.get(main.Source, 1).aws_bucket_region == 'us-east-1'
        assert session.get(main.Source, 1).aws_connection_region_id == 1
    if backend == 'sqlite':
        engine.dispose()


def test_failed_unknown_region_revalidation_is_audited_without_mutating_source(monkeypatch):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add(main.AwsConnection(id=1, label='connection', secret_ocid='secret',
            aws_account_id='123456789012', default_region='', control_bucket=''))
        session.add(main.AwsConnectionRegion(id=1, aws_connection_id=1, aws_region='us-east-1',
            control_bucket='control', active=True))
        session.add(main.Source(id=1, name='source', s3_bucket='bucket', aws_region='',
            aws_bucket_region=None, aws_connection_id=1, destination_bucket='dest'))
    def fail(_probe):
        raise RuntimeError('sensitive AWS provider detail')
    monkeypatch.setattr(main, 'inspect_source_aws_topology', fail)
    with Session() as session:
        with pytest.raises(HTTPException) as error:
            main.revalidate_unstarted_source_region(1, session)
        assert error.value.status_code == 422
        assert 'sensitive' not in str(error.value.detail)
        assert session.get(main.Source, 1).aws_bucket_region is None
        assert session.get(main.Source, 1).aws_connection_region_id is None
        assert session.scalar(select(main.Event.id).where(
            main.Event.source_id == 1, main.Event.kind == 'SOURCE_BUCKET_REGION_DETECTION_FAILED')) is not None
    engine.dispose()


def test_failed_known_region_revalidation_reports_access_failure(monkeypatch):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add(main.AwsConnection(id=1, label='connection', secret_ocid='secret',
            aws_account_id='123456789012', default_region='', control_bucket=''))
        session.add(main.AwsConnectionRegion(id=1, aws_connection_id=1, aws_region='us-east-1',
            control_bucket='control', active=True))
        session.add(main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection_id=1, destination_bucket='dest'))
    def fail(_probe):
        raise RuntimeError('falha de teste')
    monkeypatch.setattr(main, 'inspect_source_aws_topology', fail)
    with Session() as session:
        with pytest.raises(HTTPException) as error:
            main.revalidate_unstarted_source_region(1, session)
        assert error.value.status_code == 422
        source = session.get(main.Source, 1)
        assert source.aws_bucket_region == 'us-east-1' and source.aws_connection_region_id is None
        assert session.scalar(select(main.Event.id).where(main.Event.source_id == 1,
            main.Event.kind == 'SOURCE_REGION_ACCESS_VALIDATION_FAILED')) is not None
    engine.dispose()


@pytest.mark.parametrize(('observed', 'allowed', 'expected'), [
    ('us-east-1', True, 'ALIGNED'),
    ('sa-east-1', False, 'PROFILE_REVALIDATION_REQUIRED'),
])
def test_revalidate_unknown_region_uses_observation_not_bootstrap(monkeypatch, observed, allowed, expected):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add(main.AwsConnection(id=1, label='connection', secret_ocid='secret',
            aws_account_id='123456789012', default_region='', control_bucket=''))
        session.add(main.AwsConnectionRegion(id=1, aws_connection_id=1, aws_region='us-east-1',
            control_bucket='control', active=True))
        session.add(main.Source(id=1, name='source', s3_bucket='bucket', aws_region='',
            aws_bucket_region=None, aws_connection_id=1, destination_bucket='dest'))
    monkeypatch.setattr(main, 'inspect_source_aws_topology', lambda probe: {
        'bucket_region': observed, 'bucket_access_confirmed': allowed})
    with Session() as session:
        result = main.revalidate_unstarted_source_region(1, session)
        source = session.get(main.Source, 1)
        assert result['status'] == expected and result['work_started'] is False
        assert source.aws_region == source.aws_bucket_region == observed
        assert source.aws_connection_region_id == (1 if expected == 'ALIGNED' else None)
        assert main.source_region_alignment(source)['ready'] == (expected == 'ALIGNED')
    engine.dispose()


@compiles(BigInteger, 'sqlite')
def _sqlite_bigint(_type, _compiler, **_kwargs):
    return 'INTEGER'


def test_bucket_region_probe_returns_aws_fact_not_connection_default(monkeypatch):
    connection = SimpleNamespace(id=1, default_region='')
    profile = SimpleNamespace(aws_region='us-east-1', aws_connection_id=1, active=True)
    seen = []
    def inspect(probe):
        seen.append(probe)
        return {'bucket_region': 'sa-east-1'}
    monkeypatch.setattr(main, 'inspect_source_aws_topology', inspect)
    assert main.detect_bucket_aws_region(connection, 'bucket', profile) == 'sa-east-1'
    assert len(seen) == 1 and seen[0].aws_connection is connection
    assert seen[0].aws_region == 'us-east-1'  # probe transport, not source config
    assert seen[0].aws_connection_region is profile and seen[0].id is None


def test_bucket_region_probe_fails_closed_if_aws_fact_missing(monkeypatch):
    connection = SimpleNamespace(id=1, default_region='')
    profile = SimpleNamespace(aws_region='us-east-1', aws_connection_id=1, active=True)
    monkeypatch.setattr(main, 'inspect_source_aws_topology', lambda _: {'bucket_region': ''})
    with pytest.raises(RuntimeError, match='did not provide'):
        main.detect_bucket_aws_region(connection, 'bucket', profile)


def test_probe_without_regional_route_never_uses_legacy_connection_default(monkeypatch):
    connection = SimpleNamespace(id=1, default_region='us-east-1')
    monkeypatch.setattr(main, 'inspect_source_aws_topology',
        lambda _: pytest.fail('Não deve iniciar consulta sem rota regional configurada'))
    with pytest.raises(RuntimeError, match='Nenhum perfil regional ativo'):
        main.detect_bucket_aws_region(connection, 'bucket', None)


def test_new_connection_without_profile_saves_source_blocked_without_network(monkeypatch):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add_all([
            main.AwsConnection(id=1, label='connection', secret_ocid='secret', aws_account_id='123456789012',
                default_region='', control_bucket=''),
            main.MigrationProject(id=1, name='project'),
            main.OciBucketCache(id=1, bucket_ocid='bucket-id', name='destination'),
        ])
    monkeypatch.setattr(main, 'detect_bucket_aws_region', lambda *_: pytest.fail('Consulta sem rota autorizada'))
    with Session() as session:
        result = main.create_source(main.SourceCreate(name='new-source', s3_bucket='bucket',
            aws_connection_id=1, destination_bucket='destination', migration_project_id=1,
            destination_identity_copy=True), session)
        source = session.get(main.Source, result['id'])
        assert result['aws_region_configuration'] == 'BUCKET_REGION_UNKNOWN'
        assert source.aws_bucket_region is None and not main.source_region_alignment(source)['ready']
    engine.dispose()


def test_failed_region_detection_saves_blocked_source_without_provider_error_text(monkeypatch):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add_all([
            main.AwsConnection(id=1, label='connection', secret_ocid='secret', aws_account_id='123456789012',
                default_region='', control_bucket=''),
            main.AwsConnectionRegion(id=1, aws_connection_id=1, aws_region='us-east-1',
                control_bucket='control', active=True),
            main.MigrationProject(id=1, name='project'),
            main.OciBucketCache(id=1, bucket_ocid='bucket-id', name='destination'),
        ])
    def fail(*_args):
        raise RuntimeError('sensitive AWS provider detail')
    monkeypatch.setattr(main, 'detect_bucket_aws_region', fail)
    with Session() as session:
        result = main.create_source(main.SourceCreate(name='new-source', s3_bucket='bucket',
            aws_connection_id=1, destination_bucket='destination', migration_project_id=1,
            destination_identity_copy=True), session)
        source = session.get(main.Source, result['id'])
        assert result['aws_region_detection'] == 'FAILED'
        assert result['aws_region_configuration'] == 'BUCKET_REGION_UNKNOWN'
        assert source.aws_bucket_region is None and not main.source_region_alignment(source)['ready']
        events = list(session.scalars(select(main.Event).where(main.Event.source_id == source.id)))
        assert any(event.kind == 'SOURCE_BUCKET_REGION_DETECTION_FAILED' for event in events)
        assert all('sensitive' not in event.message for event in events)
        listed = next(item for item in main.list_sources(session, compact=True) if item['id'] == source.id)
        assert listed['aws_region_detection_failed'] is True
    engine.dispose()


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_creation_tries_another_configured_route_when_first_probe_fails(monkeypatch, request, backend):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add_all([
            main.AwsConnection(id=12, label='connection', secret_ocid='secret', aws_account_id='123456789012',
                default_region='', control_bucket=''),
            main.AwsConnectionRegion(id=1, aws_connection_id=12, aws_region='sa-east-1',
                control_bucket='control-south', active=True),
            main.AwsConnectionRegion(id=2, aws_connection_id=12, aws_region='us-east-1',
                control_bucket='control-east', active=True),
            main.MigrationProject(id=1, name='project'),
            main.OciBucketCache(id=1, bucket_ocid='bucket-id', name='destination'),
        ])
    seen = []
    def probe(_connection, _bucket, profile):
        seen.append(profile.aws_region)
        if profile.aws_region == 'sa-east-1':
            raise RuntimeError('endpoint unavailable')
        return 'us-east-1'
    monkeypatch.setattr(main, 'detect_bucket_aws_region', probe)
    monkeypatch.setattr(main, 'precheck_source_aws_topology', lambda _source: {
        'bucket_region': 'us-east-1', 'endpoint_mode': 'PUBLIC'})
    with Session() as session:
        result = main.create_source(main.SourceCreate(name='new-source', s3_bucket='bucket',
            aws_connection_id=12, destination_bucket='destination', migration_project_id=1,
            destination_identity_copy=True), session)
        source = session.get(main.Source, result['id'])
        assert seen == ['sa-east-1', 'us-east-1']
        assert source.aws_bucket_region == 'us-east-1' and source.aws_connection_region_id == 2
        assert main.source_region_alignment(source)['ready']
    if backend == 'sqlite':
        engine.dispose()


def test_creation_does_not_try_inactive_profile_after_active_route_fails(monkeypatch):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add_all([
            main.AwsConnection(id=1, label='connection', secret_ocid='secret', aws_account_id='123456789012',
                default_region='us-east-1', control_bucket='legacy'),
            main.AwsConnectionRegion(id=1, aws_connection_id=1, aws_region='sa-east-1',
                control_bucket='active', active=True),
            main.AwsConnectionRegion(id=2, aws_connection_id=1, aws_region='us-east-1',
                control_bucket='inactive', active=False),
            main.MigrationProject(id=1, name='project'),
            main.OciBucketCache(id=1, bucket_ocid='bucket-id', name='destination'),
        ])
    seen = []
    def probe(_connection, _bucket, profile):
        seen.append(profile.aws_region)
        raise RuntimeError('sensitive endpoint failure')
    monkeypatch.setattr(main, 'detect_bucket_aws_region', probe)
    with Session() as session:
        result = main.create_source(main.SourceCreate(name='new-source', s3_bucket='bucket',
            aws_connection_id=1, destination_bucket='destination', migration_project_id=1,
            destination_identity_copy=True), session)
        assert seen == ['sa-east-1']
        assert result['aws_region_configuration'] == 'BUCKET_REGION_UNKNOWN'
        assert session.get(main.Source, result['id']).aws_connection_region_id is None
        assert all('sensitive' not in item.message for item in session.scalars(
            select(main.Event).where(main.Event.source_id == result['id'])))
    engine.dispose()


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_creation_rejects_bootstrap_changed_during_discovery_even_when_target_profile_missing(monkeypatch, request, backend):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add_all([
            main.AwsConnection(id=12, label='connection', secret_ocid='secret', aws_account_id='123456789012',
                default_region='', control_bucket=''),
            main.AwsConnectionRegion(id=1, aws_connection_id=12, aws_region='us-east-1',
                control_bucket='control', active=True),
            main.MigrationProject(id=1, name='project'),
            main.OciBucketCache(id=1, bucket_ocid='bucket-id', name='destination'),
        ])
    def probe(*_args):
        with Session.begin() as other:
            other.get(main.AwsConnectionRegion, 1).active = False
        return 'sa-east-1'
    monkeypatch.setattr(main, 'detect_bucket_aws_region', probe)
    with Session() as session:
        with pytest.raises(HTTPException) as error:
            main.create_source(main.SourceCreate(name='new-source', s3_bucket='bucket',
                aws_connection_id=12, destination_bucket='destination', migration_project_id=1,
                destination_identity_copy=True), session)
        assert error.value.status_code == 409
        session.rollback()
        assert not list(session.scalars(select(main.Source.id)))
    if backend == 'sqlite':
        engine.dispose()


@pytest.mark.parametrize('changed', ['profile', 'connection'])
def test_creation_refuses_configuration_changed_during_aws_probe(monkeypatch, changed):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add_all([
            main.AwsConnection(id=1, label='connection', secret_ocid='secret', aws_account_id='123456789012',
                default_region='', control_bucket=''),
            main.AwsConnectionRegion(id=1, aws_connection_id=1, aws_region='us-east-1',
                control_bucket='control', active=True),
            main.MigrationProject(id=1, name='project'),
            main.OciBucketCache(id=1, bucket_ocid='bucket-id', name='destination'),
        ])
    monkeypatch.setattr(main, 'detect_bucket_aws_region', lambda *_: 'us-east-1')
    def change_during_probe(source):
        with Session.begin() as other:
            if changed == 'profile':
                other.get(main.AwsConnectionRegion, 1).control_bucket = 'changed-control'
            else:
                other.get(main.AwsConnection, 1).archived_at = main.utcnow()
        return {'bucket_region': 'us-east-1', 'endpoint_mode': 'PUBLIC'}
    monkeypatch.setattr(main, 'precheck_source_aws_topology', change_during_probe)
    with Session() as session:
        with pytest.raises(HTTPException) as error:
            main.create_source(main.SourceCreate(name='new-source', s3_bucket='bucket',
                aws_connection_id=1, destination_bucket='destination', migration_project_id=1,
                destination_identity_copy=True), session)
        assert error.value.status_code == 409
        session.rollback()
        assert not list(session.scalars(select(main.Source.id)))
    engine.dispose()


@pytest.mark.parametrize('changed_profile', [None, 1, 2])
@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_creation_fences_both_discovery_and_matching_profiles(monkeypatch, request, backend, changed_profile):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add_all([
            main.AwsConnection(id=12, label='connection', secret_ocid='secret', aws_account_id='123456789012',
                default_region='', control_bucket=''),
            main.AwsConnectionRegion(id=1, aws_connection_id=12, aws_region='sa-east-1',
                control_bucket='south', active=True),
            main.AwsConnectionRegion(id=2, aws_connection_id=12, aws_region='us-east-1',
                control_bucket='east', active=True),
            main.MigrationProject(id=1, name='project'),
            main.OciBucketCache(id=1, bucket_ocid='bucket-id', name='destination'),
        ])
    monkeypatch.setattr(main, 'detect_bucket_aws_region', lambda _connection, _bucket, profile:
        'us-east-1' if profile.id == 1 else pytest.fail('Primeira rota deve identificar o bucket'))
    def confirm(source):
        assert source.aws_connection_region.id == 2
        if changed_profile:
            with Session.begin() as other:
                other.get(main.AwsConnectionRegion, changed_profile).control_bucket = 'changed-control'
        return {'bucket_region': 'us-east-1', 'endpoint_mode': 'PUBLIC'}
    monkeypatch.setattr(main, 'precheck_source_aws_topology', confirm)
    payload = main.SourceCreate(name='new-source', s3_bucket='bucket', aws_connection_id=12,
        destination_bucket='destination', migration_project_id=1, destination_identity_copy=True)
    with Session() as session:
        if changed_profile is None:
            result = main.create_source(payload, session)
            assert session.get(main.Source, result['id']).aws_connection_region_id == 2
        else:
            with pytest.raises(HTTPException) as error:
                main.create_source(payload, session)
            assert error.value.status_code == 409
            session.rollback()
            assert not list(session.scalars(select(main.Source.id)))
    if backend == 'sqlite':
        engine.dispose()


@pytest.mark.parametrize('contradictory', [False, True])
def test_failed_access_check_saves_blocked_source_without_provider_details(monkeypatch, contradictory):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add_all([
            main.AwsConnection(id=1, label='connection', secret_ocid='secret', aws_account_id='123456789012',
                default_region='', control_bucket=''),
            main.AwsConnectionRegion(id=1, aws_connection_id=1, aws_region='us-east-1',
                control_bucket='control', active=True),
            main.MigrationProject(id=1, name='project'),
            main.OciBucketCache(id=1, bucket_ocid='bucket-id', name='destination'),
        ])
    monkeypatch.setattr(main, 'detect_bucket_aws_region', lambda *_: 'us-east-1')
    def failed_check(source):
        if contradictory:
            source.aws_bucket_region = 'sa-east-1'
        raise RuntimeError('sensitive AWS provider detail')
    monkeypatch.setattr(main, 'precheck_source_aws_topology', failed_check)
    with Session() as session:
        result = main.create_source(main.SourceCreate(name='new-source', s3_bucket='bucket',
            aws_connection_id=1, destination_bucket='destination', migration_project_id=1,
            destination_identity_copy=True), session)
        source = session.get(main.Source, result['id'])
        assert source.aws_bucket_region == (None if contradictory else 'us-east-1')
        assert source.aws_region == ('' if contradictory else 'us-east-1')
        assert source.aws_connection_region_id is None
        assert not main.source_region_alignment(source)['ready']
        assert result['aws_region_configuration'] == ('BUCKET_REGION_UNKNOWN' if contradictory else 'REGION_VALIDATION_FAILED')
        events = list(session.scalars(select(main.Event).where(main.Event.source_id == source.id)))
        assert any(event.kind == ('SOURCE_BUCKET_REGION_DETECTION_FAILED' if contradictory else
                                  'SOURCE_REGION_ACCESS_VALIDATION_FAILED') for event in events)
        assert all('sensitive' not in event.message for event in events)
        assert not session.scalars(select(main.DiscoveryJob.id)).first()
        listed = next(item for item in main.list_sources(session, compact=True) if item['id'] == source.id)
        assert listed['aws_region_access_validation_failed'] is (not contradictory)
    engine.dispose()


def test_precheck_retains_detected_region_when_it_disagrees(monkeypatch):
    source = SimpleNamespace(aws_region='sa-east-1', aws_bucket_region=None, s3_bucket='bucket')
    monkeypatch.setattr(main, 'inspect_source_aws_topology', lambda _: {
        'bucket_region': 'us-east-1', 's3_endpoint_url': None, 's3_endpoint_region': None,
    })
    with pytest.raises(RuntimeError, match='region mismatch'):
        main.precheck_source_aws_topology(source)
    assert source.aws_bucket_region == 'us-east-1'


def test_head_bucket_error_header_does_not_prove_access(monkeypatch):
    class Denied(Exception):
        response = {'ResponseMetadata': {'HTTPHeaders': {'x-amz-bucket-region': 'us-east-1'}}}
    class Client:
        def head_bucket(self, **_kwargs):
            raise Denied()
    region, access = main.reported_s3_bucket_observation(Client(), 'bucket')
    assert (region, access) == ('us-east-1', False)
    source = SimpleNamespace(aws_region='us-east-1', aws_bucket_region=None, s3_bucket='bucket')
    monkeypatch.setattr(main, 'inspect_source_aws_topology', lambda _: {
        'bucket_region': region, 'bucket_access_confirmed': access,
        's3_endpoint_url': None, 's3_endpoint_region': None,
    })
    with pytest.raises(RuntimeError, match='acesso AWS ao bucket não foi confirmado'):
        main.precheck_source_aws_topology(source)


@pytest.mark.parametrize(('bucket', 'profile_region', 'connection_id', 'active', 'route', 'expected'), [
    (None, 'us-east-1', 1, True, 'us-east-1', 'BUCKET_REGION_UNKNOWN'),
    ('us-east-1', None, 1, True, 'us-east-1', 'MISSING_REGION_PROFILE'),
    ('us-east-1', 'us-east-1', 2, True, 'us-east-1', 'PROFILE_CONNECTION_MISMATCH'),
    ('us-east-1', 'us-east-1', 1, False, 'us-east-1', 'INACTIVE_REGION_PROFILE'),
    ('us-east-1', 'sa-east-1', 1, True, 'us-east-1', 'REGION_MISMATCH'),
    ('us-east-1', 'us-east-1', 1, True, 'sa-east-1', 'REGION_MISMATCH'),
    ('us-east-1', 'us-east-1', 1, True, 'us-east-1', 'ALIGNED'),
])
def test_region_alignment_never_infers_unknown_bucket(bucket, profile_region, connection_id, active, route, expected):
    endpoint_fields = dict(sts_endpoint_url=None, s3_endpoint_url=None, s3control_endpoint_url=None,
                           s3_addressing_style='auto', tls_ca_bundle_path=None)
    profile = (SimpleNamespace(aws_region=profile_region, aws_connection_id=connection_id, active=active,
                               control_bucket='control', **endpoint_fields)
               if profile_region else None)
    source = SimpleNamespace(aws_bucket_region=bucket, aws_connection_region=profile,
                             aws_connection_id=1, aws_connection=SimpleNamespace(archived_at=None), aws_region=route,
                             aws_endpoint_snapshot_json=json.dumps(endpoint_fields))
    result = main.source_region_alignment(source)
    assert result['status'] == expected
    assert result['ready'] is (expected == 'ALIGNED')


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_region_alignment_admission_sql_matches_python(request, backend):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        if backend == 'sqlite':
            session.add(main.AwsConnection(id=1, label='connection', secret_ocid='secret',
                aws_account_id='123456789012', default_region='us-east-1', control_bucket='control'))
        session.add(main.AwsConnectionRegion(id=1, aws_connection_id=1,
            aws_region='us-east-1', control_bucket='control', active=True))
        session.add(main.AwsConnection(id=2, label='archived', secret_ocid='archived-secret',
            aws_account_id='123456789012', default_region='', control_bucket='', archived_at=main.utcnow()))
        session.add(main.AwsConnectionRegion(id=2, aws_connection_id=2,
            aws_region='us-east-1', control_bucket='control', active=True))
        session.add(main.AwsConnectionRegion(id=3, aws_connection_id=1,
            aws_region='', control_bucket='control', active=True))
        for source_id, observed in ((1, 'us-east-1'), (2, None), (3, 'sa-east-1')):
            session.add(main.Source(id=source_id, name=f'source-{source_id}', s3_bucket=f'bucket-{source_id}',
                aws_region='us-east-1', aws_bucket_region=observed, aws_connection_id=1,
                aws_connection_region_id=1, destination_bucket='dest', aws_endpoint_snapshot_json=json.dumps(dict(
                    sts_endpoint_url=None, s3_endpoint_url=None, s3control_endpoint_url=None,
                    s3_addressing_style='auto', tls_ca_bundle_path=None))))
        session.add(main.Source(id=4, name='archived-source', s3_bucket='bucket-4',
            aws_region='us-east-1', aws_bucket_region='us-east-1', aws_connection_id=2,
            aws_connection_region_id=2, destination_bucket='dest'))
        session.add(main.Source(id=5, name='empty-source', s3_bucket='bucket-5',
            aws_region='', aws_bucket_region='', aws_connection_id=1, aws_connection_region_id=3,
            destination_bucket='dest', aws_endpoint_snapshot_json=json.dumps(dict(
                sts_endpoint_url=None, s3_endpoint_url=None, s3control_endpoint_url=None,
                s3_addressing_style='auto', tls_ca_bundle_path=None))))
    with Session() as session:
        all_sources = list(session.scalars(select(main.Source).order_by(main.Source.id)))
        admitted = set(session.scalars(select(main.Source.id).where(main.source_region_aligned_condition())))
        assert admitted == {s.id for s in all_sources if main.source_region_alignment(s)['ready']} == {1}
        assert main.source_region_alignment(all_sources[3])['status'] == 'CONNECTION_UNAVAILABLE'
        for invalid_bucket in ('   ', '\t', 'invalid_bucket'):
            all_sources[0].aws_connection_region.control_bucket = invalid_bucket
            session.flush()
            assert main.source_region_alignment(all_sources[0])['status'] == 'MISSING_CONTROL_BUCKET'
            assert 1 not in set(session.scalars(select(main.Source.id).where(main.source_region_aligned_condition())))
        assert main.source_region_alignment(all_sources[4])['status'] == 'BUCKET_REGION_UNKNOWN'
    if backend == 'sqlite':
        engine.dispose()


def test_unaligned_restore_admission_is_rejected_without_mutating_queue():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add(main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region='us-east-1', destination_bucket='dest'))
        session.add(main.Wave(id=1, source_id=1, name='wave', max_bytes=1, restore_days=3,
            restore_tier='BULK', status='PLANNED'))
    with Session() as session:
        with pytest.raises(HTTPException) as error:
            main.queue_planned_wave(1, session)
        assert error.value.status_code == 409
        with pytest.raises(HTTPException):
            main.queue_all_planned_waves(1, session)
        assert session.get(main.Wave, 1).status == 'PLANNED'
        assert list(session.scalars(select(main.Task.id))) == []
    engine.dispose()


def test_unaligned_permission_certification_cannot_queue_restore():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add(main.MigrationProject(id=1, name='project'))
        session.add(main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region=None, destination_bucket='dest', migration_project_id=1))
    with Session() as session:
        with pytest.raises(HTTPException) as error:
            main.start_restore_permission_test(1, 1, main.RestorePermissionTestRequest(
                confirmed=True, restore_days=3, restore_tier='BULK'), session)
        assert error.value.status_code == 409
        assert list(session.scalars(select(main.Wave.id))) == []
        assert list(session.scalars(select(main.Task.id))) == []
    engine.dispose()


def test_legacy_connection_migration_does_not_infer_region_or_touch_settings(monkeypatch):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add(main.Source(id=1, name='legacy', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region=None, destination_bucket='dest'))
    def forbidden(*_args, **_kwargs):
        pytest.fail('Recusa não deve consultar credencial ou alterar configurações globais')
    monkeypatch.setattr(main, 'aws_secret_payload', forbidden)
    monkeypatch.setattr(main, 'runtime_settings', forbidden)
    with Session() as session:
        snapshot_before = session.get(main.Source, 1).aws_endpoint_snapshot_json
        with pytest.raises(HTTPException) as error:
            main.migrate_legacy_source_connection(1, main.LegacySourceConnectionMigration(
                aws_connection_id=1), session)
        assert error.value.status_code == 409
        source = session.get(main.Source, 1)
        assert source.aws_connection_id is None and source.aws_bucket_region is None
        assert source.aws_region == 'us-east-1' and source.aws_endpoint_snapshot_json == snapshot_before
    engine.dispose()


def test_precheck_refuses_unaligned_source_without_aws_call(monkeypatch):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add(main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region='us-east-1', destination_bucket='dest'))
    monkeypatch.setattr(main, 'precheck_source_aws_topology', lambda *_: pytest.fail('Chamada AWS não permitida'))
    with Session() as session:
        with pytest.raises(HTTPException) as error:
            main.precheck_source_aws(1, session)
        assert error.value.status_code == 409
        assert session.get(main.Source, 1).aws_connection_region_id is None
        assert not session.scalars(select(main.Event.id)).first()
    engine.dispose()


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_source_edit_failure_is_sanitized_and_rolls_back(monkeypatch, request, backend):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        connection = main.AwsConnection(id=77, label='edit-failure', secret_ocid='secret-edit-failure',
            aws_account_id='123456789012', default_region='', control_bucket='')
        profile = main.AwsConnectionRegion(id=77, aws_connection=connection, aws_region='us-east-1',
            control_bucket='control', active=True, s3_addressing_style='auto')
        source = main.Source(id=77, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection=connection, aws_connection_region=profile,
            destination_bucket='destination', destination_identity_copy=True)
        main.freeze_source_endpoint_configuration(source, connection)
        session.add_all([source, main.OciBucketCache(id=77, bucket_ocid='edit-failure-id', name='destination')])
    def fail(_source):
        raise RuntimeError('sensitive AWS provider detail')
    monkeypatch.setattr(main, 'precheck_source_aws_topology', fail)
    with Session() as session:
        payload = main.SourceUpdate(name='changed', s3_bucket='bucket', aws_region='us-east-1',
            aws_connection_id=77, aws_connection_region_id=77, destination_bucket='destination')
        with pytest.raises(HTTPException) as error:
            main.update_source(77, payload, session)
        assert error.value.status_code == 422 and 'sensitive' not in error.value.detail
        session.rollback()
        assert session.get(main.Source, 77).name == 'source'
    engine.dispose()


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_aligned_source_edit_can_omit_readonly_region(monkeypatch, backend, request):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        connection = main.AwsConnection(id=12, label='connection', secret_ocid='secret',
            aws_account_id='123456789012', default_region='', control_bucket='')
        profile = main.AwsConnectionRegion(id=1, aws_connection=connection, aws_region='us-east-1',
            control_bucket='control', active=True, s3_addressing_style='auto')
        source = main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection=connection, aws_connection_region=profile,
            destination_bucket='destination', destination_identity_copy=False)
        main.freeze_source_endpoint_configuration(source, connection)
        session.add_all([source, main.OciBucketCache(id=1, bucket_ocid='id', name='destination')])
    monkeypatch.setattr(main, 'precheck_source_aws_topology', lambda probe: {
        'bucket_region':probe.aws_region, 'endpoint_mode':'PUBLIC'})
    with Session() as session:
        payload = main.SourceUpdate(name='changed', s3_bucket='bucket', aws_connection_id=12,
            destination_bucket='destination')
        assert main.update_source(1, payload, session)['name'] == 'changed'
        source = session.get(main.Source, 1)
        assert source.aws_region == source.aws_bucket_region == 'us-east-1'
        assert source.aws_connection_region_id == 1 and main.source_region_alignment(source)['ready']
    if backend == 'sqlite': engine.dispose()


@pytest.mark.parametrize('include_region', [False, True])
@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_blocked_source_edit_does_not_silently_associate_a_new_profile(monkeypatch, include_region, backend, request):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add_all([
            main.AwsConnection(id=12, label='connection', secret_ocid='secret',
                aws_account_id='123456789012', default_region='', control_bucket=''),
            main.AwsConnectionRegion(id=1, aws_connection_id=12, aws_region='us-east-1',
                control_bucket='control', active=True),
            main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
                aws_bucket_region='us-east-1', aws_connection_id=12, destination_bucket='destination',
                destination_identity_copy=False, aws_endpoint_snapshot_json='{}'),
            main.OciBucketCache(id=1, bucket_ocid='id', name='destination'),
        ])
    monkeypatch.setattr(main, 'precheck_source_aws_topology', lambda *_: pytest.fail('Edição não deve revalidar'))
    with Session() as session:
        payload = main.SourceUpdate(name='changed', s3_bucket='bucket',
            aws_connection_id=12, destination_bucket='destination',
            **({'aws_region':'us-east-1'} if include_region else {}))
        assert main.update_source(1, payload, session)['name'] == 'changed'
        source = session.get(main.Source, 1)
        assert source.aws_region == 'us-east-1'
        assert source.aws_connection_region_id is None and source.aws_endpoint_snapshot_json == '{}'
        assert not main.source_region_alignment(source)['ready']
        payload.aws_region = 'sa-east-1'
        with pytest.raises(HTTPException) as error:
            main.update_source(1, payload, session)
        assert error.value.status_code == 422
        payload.aws_region = 'us-east-1'
        payload.s3_bucket = 'different-bucket'
        with pytest.raises(HTTPException) as error:
            main.update_source(1, payload, session)
        assert error.value.status_code == 409
        assert session.get(main.Source, 1).s3_bucket == 'bucket'
    if backend == 'sqlite':
        engine.dispose()


@pytest.mark.parametrize('state', [main.TaskState.READY, main.TaskState.RUNNING])
def test_source_edit_refuses_queued_or_running_discovery(monkeypatch, state):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add(main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region=None, destination_bucket='destination'))
        session.add(main.DiscoveryJob(id=1, source_id=1, state=state))
    monkeypatch.setattr(main, 'precheck_source_aws_topology', lambda *_: pytest.fail('Edição não permitida'))
    with Session() as session:
        with pytest.raises(HTTPException) as error:
            main.update_source(1, main.SourceUpdate(name='changed', s3_bucket='bucket',
                aws_region='us-east-1', destination_bucket='destination'), session)
        assert error.value.status_code == 409
        assert session.get(main.Source, 1).name == 'source'
    engine.dispose()


@pytest.mark.parametrize('state', [main.TaskState.READY, main.TaskState.RUNNING])
@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_source_edit_refuses_discovery_started_during_aws_check(monkeypatch, request, backend, state):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        connection = main.AwsConnection(id=12, label='connection', secret_ocid='secret',
            aws_account_id='123456789012', default_region='', control_bucket='')
        profile = main.AwsConnectionRegion(id=1, aws_connection=connection, aws_region='us-east-1',
            control_bucket='control', active=True, s3_addressing_style='auto')
        source = main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection=connection, aws_connection_region=profile,
            destination_bucket='destination')
        main.freeze_source_endpoint_configuration(source, connection)
        session.add_all([source, main.OciBucketCache(id=1, bucket_ocid='id', name='destination')])
    def precheck(_probe):
        with Session.begin() as other:
            other.add(main.DiscoveryJob(id=1, source_id=1, state=state))
        return {'bucket_region':'us-east-1', 'endpoint_mode':'PUBLIC'}
    monkeypatch.setattr(main, 'precheck_source_aws_topology', precheck)
    with Session() as session:
        payload = main.SourceUpdate(name='changed', s3_bucket='bucket', aws_connection_id=12,
            destination_bucket='destination')
        with pytest.raises(HTTPException) as error:
            main.update_source(1, payload, session)
        assert error.value.status_code == 409
        session.rollback()
        assert session.get(main.Source, 1).name == 'source'
        assert session.get(main.DiscoveryJob, 1).state == state
    if backend == 'sqlite': engine.dispose()


def test_restore_certification_reuses_only_aligned_regional_profile(monkeypatch):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        project = main.MigrationProject(id=1, name='project')
        connection = main.AwsConnection(id=1, label='connection', secret_ocid='secret',
            aws_account_id='123456789012', default_region='us-east-1', control_bucket='control')
        session.add_all([project, connection])
        for number, region in ((1, 'us-east-1'), (2, 'sa-east-1')):
            profile = main.AwsConnectionRegion(id=number, aws_connection=connection,
                aws_region=region, control_bucket=f'control-{number}', active=True, s3_addressing_style='auto')
            source = main.Source(id=number, name=f'source-{number}', s3_bucket=f'bucket-{number}',
                aws_region=region, aws_bucket_region=region, aws_connection=connection,
                aws_connection_region=profile, migration_project=project, destination_bucket='dest')
            main.freeze_source_endpoint_configuration(source, connection)
            session.add(source)
        session.add(main.Wave(id=1, source_id=1, name='cert', max_bytes=1, restore_days=3,
            restore_tier='BULK', status='PLANNED', planner_mode='PERMISSION_OPERATIONAL'))
    monkeypatch.setattr(main, 'permission_restore_candidate', lambda *_: None)
    payload = main.RestorePermissionTestRequest(confirmed=True, restore_days=3, restore_tier='BULK')
    with Session() as session:
        assert main.start_restore_permission_test(1, 1, payload, session)['wave_id'] == 1
        retry = main.RestorePermissionTestRequest(confirmed=True, new_attempt=True, restore_days=3, restore_tier='BULK')
        with pytest.raises(HTTPException) as error:
            main.start_restore_permission_test(1, 1, retry, session)
        assert error.value.status_code == 409 and 'anterior ainda não terminou' in error.value.detail
        session.get(main.Wave, 1).status = 'FAILED'
        task = main.Task(id=99, wave_id=1, kind='SUBMIT_BATCH_RESTORE', state=main.TaskState.PAUSED)
        session.add(task); session.flush()
        with pytest.raises(HTTPException) as error:
            main.start_restore_permission_test(1, 1, retry, session)
        assert error.value.status_code == 409 and 'tarefa ativa' in error.value.detail
        session.delete(task)
        session.add(main.RestoreAttempt(id=99, wave_id=1, aws_region='us-east-1', job_id='job-unknown'))
        session.flush()
        with pytest.raises(HTTPException) as error:
            main.start_restore_permission_test(1, 1, retry, session)
        assert error.value.status_code == 409 and 'terminal confirmado' in error.value.detail
        session.delete(session.get(main.RestoreAttempt, 99)); session.flush()
        session.add(main.RestoreAttempt(id=100, wave_id=1, aws_region='us-east-1'))
        session.flush()
        with pytest.raises(HTTPException) as error:
            main.start_restore_permission_test(1, 1, retry, session)
        assert error.value.status_code == 409 and 'não possui confirmação' in error.value.detail
        session.delete(session.get(main.RestoreAttempt, 100)); session.flush()
        with pytest.raises(HTTPException) as error:
            main.start_restore_permission_test(1, 1, retry, session)
        assert error.value.status_code == 409 and 'não possui objeto' in error.value.detail
        session.get(main.Wave, 1).status = 'PLANNED'
        with pytest.raises(HTTPException) as error:
            main.start_restore_permission_test(1, 2, payload, session)
        assert error.value.status_code == 409
        assert session.query(main.Wave).count() == 1
        session.get(main.Source, 1).aws_endpoint_snapshot_json = '{}'
        session.flush()
        with pytest.raises(HTTPException) as error:
            main.start_restore_permission_test(1, 1, payload, session)
        assert error.value.status_code == 409
        source = session.get(main.Source, 1)
        main.freeze_source_endpoint_configuration(source, source.aws_connection)
        session.get(main.Wave, 1).planner_mode = 'OTHER'
        session.add(main.Source(id=3, name='stale', s3_bucket='stale', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection_id=1, aws_connection_region_id=1,
            aws_endpoint_snapshot_json='{}', migration_project_id=1, destination_bucket='dest'))
        session.add(main.Wave(id=3, source_id=3, name='stale-cert', max_bytes=1, restore_days=3,
            restore_tier='BULK', status='PLANNED', planner_mode='PERMISSION_OPERATIONAL'))
        session.flush()
        with pytest.raises(HTTPException) as error:
            main.start_restore_permission_test(1, 1, payload, session)
        assert error.value.status_code == 409
    engine.dispose()


def test_existing_restore_poll_can_resume_while_region_is_unaligned():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add(main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region=None, destination_bucket='dest'))
        session.add(main.Wave(id=1, source_id=1, name='wave', max_bytes=1, restore_days=3,
            restore_tier='BULK', status='PAUSED'))
        session.add(main.Task(wave_id=1, kind='POLL_RESTORE', state=main.TaskState.READY))
    with Session() as session:
        assert main.resume_wave(1, session)['status'] == 'RESTORING'
        assert len(list(session.scalars(select(main.Task.id)))) == 1
    engine.dispose()


@pytest.mark.parametrize('profile', [None,
    SimpleNamespace(aws_connection_id=99, aws_region='us-east-1', control_bucket='wrong'),
    SimpleNamespace(aws_connection_id=1, aws_region='sa-east-1', control_bucket='wrong')])
def test_worker_never_uses_default_control_bucket_for_missing_or_mismatched_profile(monkeypatch, profile):
    from app import real_worker
    connection = SimpleNamespace(id=1, control_bucket='default-must-not-be-used')
    source = SimpleNamespace(aws_connection=connection, aws_connection_region=profile, aws_region='us-east-1')
    monkeypatch.setattr(real_worker, 'connection_values', lambda *_: pytest.fail('Credencial não deve ser lida'))
    with pytest.raises(RuntimeError, match='regional profile'):
        real_worker.aws_operation_config(source, None)


def test_worker_uses_control_bucket_from_matching_regional_profile(monkeypatch):
    from app import real_worker

    connection = SimpleNamespace(id=1, control_bucket='legacy-default',
        batch_operations_role_arn='batch-role')
    profile = SimpleNamespace(aws_connection_id=1, aws_region='us-east-1',
        control_bucket='regional-bucket', active=True, sts_endpoint_url=None,
        s3_endpoint_url=None, s3control_endpoint_url=None, s3_addressing_style='auto',
        tls_ca_bundle_path=None)
    source = SimpleNamespace(id=42, aws_connection=connection,
        aws_connection_region=profile, aws_region='us-east-1', aws_bucket_region='us-east-1',
        aws_endpoint_snapshot_json=json.dumps(main.regional_endpoint_configuration(profile)))
    monkeypatch.setattr(real_worker, 'connection_values', lambda *_: {
        'access_key_id': 'key', 'secret_access_key': 'secret', 'aws_account_id': '123'})
    monkeypatch.setattr(real_worker, 'connection_role_arn', lambda *_: 'migration-role')
    assert real_worker.aws_operation_config(source, None)['control_bucket'] == 'regional-bucket'


def test_worker_can_resolve_proven_job_route_without_bucket_observation(monkeypatch):
    from app import real_worker
    connection = SimpleNamespace(id=1, archived_at=None, batch_operations_role_arn='batch-role')
    profile = SimpleNamespace(aws_connection_id=1, aws_region='us-east-1', active=True,
        control_bucket='regional-bucket', sts_endpoint_url=None, s3_endpoint_url=None,
        s3control_endpoint_url=None, s3_addressing_style='auto', tls_ca_bundle_path=None)
    source = SimpleNamespace(id=42, aws_connection=connection, aws_connection_region=profile,
        aws_region='us-east-1', aws_bucket_region=None,
        aws_endpoint_snapshot_json=json.dumps(main.regional_endpoint_configuration(profile)))
    monkeypatch.setattr(real_worker, 'connection_values', lambda *_: {
        'access_key_id':'key', 'secret_access_key':'secret', 'aws_account_id':'123'})
    monkeypatch.setattr(real_worker, 'connection_role_arn', lambda *_: 'migration-role')
    with pytest.raises(RuntimeError, match='regional profile'):
        real_worker.aws_operation_config(source, None)
    assert real_worker.aws_operation_config(source, None, _allow_unobserved_job=True)['control_bucket'] == 'regional-bucket'


@pytest.mark.parametrize('change', ['inactive', 'snapshot', 'archived', 'bucket_region', 'empty_region', 'empty_control_bucket'])
def test_worker_rejects_inactive_or_changed_route_before_credentials(monkeypatch, change):
    from app import real_worker
    connection = SimpleNamespace(id=1, archived_at=None)
    profile = SimpleNamespace(aws_connection_id=1, aws_region='us-east-1', active=True, control_bucket='control',
        sts_endpoint_url=None, s3_endpoint_url=None, s3control_endpoint_url=None,
        s3_addressing_style='auto', tls_ca_bundle_path=None)
    source = SimpleNamespace(aws_connection=connection, aws_connection_region=profile,
        aws_region='us-east-1', aws_bucket_region='us-east-1',
        aws_endpoint_snapshot_json=json.dumps(main.regional_endpoint_configuration(profile)))
    if change == 'inactive': profile.active = False
    if change == 'snapshot': source.aws_endpoint_snapshot_json = '{}'
    if change == 'archived': connection.archived_at = 'archived'
    if change == 'bucket_region': source.aws_bucket_region = 'sa-east-1'
    if change == 'empty_region': source.aws_region = source.aws_bucket_region = profile.aws_region = ''
    if change == 'empty_control_bucket': profile.control_bucket = ''
    monkeypatch.setattr(real_worker, 'connection_values', lambda *_: pytest.fail('Não deve ler credencial'))
    with pytest.raises(RuntimeError, match='regional profile'):
        real_worker.aws_operation_config(source, None, _allow_unobserved_job=True)


@pytest.mark.parametrize('profile', [None,
    SimpleNamespace(aws_connection_id=99, aws_region='us-east-1', control_bucket='wrong'),
    SimpleNamespace(aws_connection_id=1, aws_region='sa-east-1', control_bucket='wrong')])
def test_source_control_bucket_never_falls_back_to_connection(profile):
    connection = SimpleNamespace(id=1, control_bucket='legacy-default')
    source = SimpleNamespace(aws_connection=connection, aws_connection_region=profile,
        aws_region='us-east-1')
    with pytest.raises(RuntimeError, match='regional profile'):
        main.source_control_bucket(source)


def test_source_control_bucket_uses_matching_profile():
    connection = SimpleNamespace(id=1, control_bucket='legacy-default')
    profile = SimpleNamespace(aws_connection_id=1, aws_region='us-east-1', control_bucket='regional')
    source = SimpleNamespace(aws_connection=connection, aws_connection_region=profile,
        aws_region='us-east-1')
    assert main.source_control_bucket(source) == 'regional'


@pytest.mark.parametrize('requested_region', ['sa-east-1', '', None])
def test_worker_rejects_client_region_different_from_source_before_auth(monkeypatch, requested_region):
    from app import real_worker

    source = SimpleNamespace(aws_region='us-east-1')
    monkeypatch.setattr(real_worker, 'aws_operation_config',
        lambda *_: pytest.fail('Não deve ler configuração ou credencial'))
    with pytest.raises(RuntimeError, match='client region'):
        real_worker.aws_clients(None, requested_region, source, _auth_probe=True)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_transfer_claim_rechecks_persisted_route_when_orm_profile_is_stale(monkeypatch, request, backend):
    from app import real_worker

    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        connection = main.AwsConnection(id=12, label='connection', secret_ocid='secret',
            aws_account_id='123456789012', default_region='us-east-1', control_bucket='legacy')
        profile = main.AwsConnectionRegion(id=1, aws_connection=connection, aws_region='us-east-1',
            control_bucket='regional', active=True, s3_addressing_style='auto')
        source = main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection=connection, aws_connection_region=profile,
            destination_bucket='dest')
        main.freeze_source_endpoint_configuration(source, connection)
        session.add(source)
    with Session() as session:
        source = session.get(main.Source, 1)
        assert main.source_region_alignment(source)['ready']
        with Session.begin() as other:
            other.get(main.AwsConnectionRegion, 1).active = False
        assert main.source_region_alignment(source)['ready']  # cached ORM state
        monkeypatch.setattr(real_worker.maintenance, 'locked_control',
            lambda *_args, **_kw: {'active': False})
        monkeypatch.setattr(real_worker, 'continuous_transfer_drain_requested',
            lambda *_args: pytest.fail('Não deve reservar trabalho'))
        assert real_worker.claim_continuous_transfer_batch(session, source, None, None) == []
    if backend == 'sqlite':
        engine.dispose()


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_reused_route_query_does_not_cache_results_or_source_id(request, backend):
    from app import real_worker
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        account = main.AwsConnection(id=222, label='route-test', secret_ocid='secret',
            aws_account_id='123456789012', default_region='us-east-1', control_bucket='legacy')
        profile = main.AwsConnectionRegion(id=222, aws_connection=account, aws_region='us-east-1',
            control_bucket='control', active=True, s3_addressing_style='auto')
        valid = main.Source(id=222, name='aligned', s3_bucket='aligned', destination_bucket='dest',
            aws_region='us-east-1', aws_bucket_region='us-east-1', aws_connection=account,
            aws_connection_region=profile)
        invalid = main.Source(id=223, name='unaligned', s3_bucket='unaligned', destination_bucket='dest',
            aws_region='us-east-1', aws_bucket_region=None, aws_connection=account,
            aws_connection_region=profile)
        main.freeze_source_endpoint_configuration(valid, account)
        main.freeze_source_endpoint_configuration(invalid, account)
        session.add_all([valid, invalid])
    with Session() as session:
        assert real_worker.persisted_source_region_ready(session, 222)
        assert not real_worker.persisted_source_region_ready(session, 223)
        with Session.begin() as other:
            other.get(main.AwsConnectionRegion, 222).active = False
        assert not real_worker.persisted_source_region_ready(session, 222)
        assert not real_worker.persisted_source_region_ready(session, 223)
    if backend == 'sqlite':
        engine.dispose()


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_transfer_does_not_succeed_when_region_changes_before_first_claim(monkeypatch, request, backend):
    from app import real_worker

    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        connection = main.AwsConnection(id=12, label='connection', secret_ocid='secret',
            aws_account_id='123456789012', default_region='us-east-1', control_bucket='legacy')
        profile = main.AwsConnectionRegion(id=1, aws_connection=connection, aws_region='us-east-1',
            control_bucket='regional', active=True, s3_addressing_style='auto')
        source = main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection=connection, aws_connection_region=profile,
            destination_bucket='dest')
        main.freeze_source_endpoint_configuration(source, connection)
        session.add_all([source, main.Wave(id=1, source=source, name='wave', max_bytes=1,
            restore_days=3, restore_tier='BULK', status='TRANSFER_DRAINING'),
            main.Task(id=1, wave_id=1, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING,
                worker_id='worker', attempts=1)])
    monkeypatch.setattr(real_worker, 'continuous_transfer_drain_requested', lambda *_: False)
    monkeypatch.setattr(real_worker, '_runtime_lane_control_state', lambda *_: SimpleNamespace(sample_at=None))
    monkeypatch.setattr(real_worker, '_continuous_global_leased_count', lambda *_: 1)
    def changed_route(*_args, **_kwargs):
        with Session.begin() as other:
            other.get(main.AwsConnectionRegion, 1).active = False
        return []
    monkeypatch.setattr(real_worker, 'claim_continuous_transfer_batch', changed_route)
    monkeypatch.setattr(real_worker, 'succeed', lambda *_: pytest.fail('Fila bloqueada não está concluída'))
    with Session() as session:
        task = session.get(main.Task, 1)
        real_worker.transfer_continuous(session, task, None)
        assert task.state == main.TaskState.READY
        assert task.worker_id is None and task.attempts == 0
        assert session.get(main.Wave, 1).status == 'TRANSFER_DRAINING'
    if backend == 'sqlite':
        engine.dispose()


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_unaligned_queue_holds_new_aws_work_but_allows_accepted_job_poll(monkeypatch, request, backend):
    from app import real_worker

    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(real_worker.maintenance, 'locked_control', lambda *_args, **_kw: {'active': False})
    monkeypatch.setattr(real_worker.aws_auth_blocker, 'blocked_source_ids', lambda _session: set())
    with Session.begin() as session:
        session.add(main.Source(id=1, name='unaligned', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region=None, destination_bucket='dest'))
        session.add(main.Wave(id=1, source_id=1, name='wave', max_bytes=1, restore_days=3,
            restore_tier='BULK', status='RESTORING'))
        session.add_all([
            main.Task(id=1, wave_id=1, kind='SUBMIT_BATCH_RESTORE', state=main.TaskState.READY),
            main.Task(id=2, wave_id=1, kind='TRANSFER_CONTINUOUS', state=main.TaskState.READY),
            main.Task(id=3, wave_id=1, kind='POLL_RESTORE', state=main.TaskState.READY),
            main.DiscoveryJob(id=1, source_id=1, state=main.TaskState.READY),
        ])
    with Session() as session:
        assert real_worker.claim_discovery_job(session, 120) is None
        assert real_worker.claim_task(session, 120, frozenset({'SUBMIT_BATCH_RESTORE'})) is None
        assert real_worker.claim_task(session, 120, frozenset({'TRANSFER_CONTINUOUS'})) is None
        claimed = real_worker.claim_task(session, 120, frozenset({'POLL_RESTORE'}))
        assert claimed is not None and claimed.id == 3
        assert session.get(main.Task, 1).state == main.TaskState.READY
        assert session.get(main.Task, 2).state == main.TaskState.READY
        assert session.get(main.DiscoveryJob, 1).state == main.TaskState.READY
    if backend == 'sqlite':
        engine.dispose()


@pytest.mark.parametrize('profile_present', [True, False])
def test_creation_uses_detected_bucket_region_even_when_client_sends_default(monkeypatch, profile_present):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(main, 'detect_bucket_aws_region', lambda _connection, _bucket, _profile: 'sa-east-1')
    checked = []
    def precheck(source):
        checked.append((source.aws_region, source.aws_connection_region_id))
        return {'bucket_region': source.aws_region, 'endpoint_mode': 'PUBLIC'}
    monkeypatch.setattr(main, 'precheck_source_aws_topology', precheck)
    with Session.begin() as session:
        session.add_all([
            main.AwsConnection(id=1, label='connection', secret_ocid='secret',
                aws_account_id='123456789012', default_region='us-east-1', control_bucket='control'),
            main.MigrationProject(id=1, name='project'),
            main.OciBucketCache(id=1, bucket_ocid='bucket-id', name='destination'),
            main.AwsConnectionRegion(id=8, aws_connection_id=1,
                aws_region='us-east-1', control_bucket='control-us', active=True),
        ])
        if profile_present:
            session.add(main.AwsConnectionRegion(id=7, aws_connection_id=1,
                aws_region='sa-east-1', control_bucket='control-sa', active=True))
    with Session() as session:
        result = main.create_source(main.SourceCreate(name='new-source', s3_bucket='bucket',
            aws_region='us-east-1', aws_connection_region_id=8, aws_connection_id=1, destination_bucket='destination',
            migration_project_id=1, destination_identity_copy=True), session)
        source = session.scalar(select(main.Source).where(main.Source.id == result['id']))
        assert source.aws_region == source.aws_bucket_region == 'sa-east-1'
        assert source.aws_connection_region_id == (7 if profile_present else None)
        assert result['aws_region_configuration'] == ('READY' if profile_present else 'MISSING_REGION_PROFILE')
        assert bool(checked) == profile_present
    engine.dispose()


def test_region_validation_fast_deadlines_do_not_change_standard_precheck():
    from app import main
    fast = main.region_validation_client_config(fast=True)
    standard = main.region_validation_client_config()
    assert (fast.connect_timeout, fast.read_timeout) == (5, 10)
    assert fast.retries['total_max_attempts'] == 1
    assert (standard.connect_timeout, standard.read_timeout) == (10, 30)
    assert standard.retries['max_attempts'] == 3
