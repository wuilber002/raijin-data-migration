"""Concurrency checks must run against an isolated real PostgreSQL instance."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from sqlalchemy import event, select, text
from sqlalchemy.orm import Session

from app import main
from test_cost_pricing_reads_postgres import pricing_postgres


def test_connection_registration_does_not_infer_regional_profile(pricing_postgres, monkeypatch):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    secret_id = 'ocid.test.reg01.credentials'
    monkeypatch.setattr(main, 'aws_secret_payload', lambda _id: {
        'schema_version': 2, 'aws_account_id': '987654321098',
        'access_key_id': 'test-key', 'secret_access_key': 'test-secret'})
    with Session(engine) as session:
        # The isolated fixture inserts connection #1 explicitly without
        # advancing its identity sequence.
        session.execute(text("SELECT setval(pg_get_serial_sequence('aws_connections', 'id'), "
                             "(SELECT max(id) FROM aws_connections))"))
        session.add(main.AwsSecretCache(secret_ocid=secret_id, name='new-reg01-account',
            compartment_id='test-compartment', valid=True))
        session.commit()
        result = main.create_aws_connection(main.AwsConnectionCreate(secret_ocid=secret_id), session)
        connection = session.get(main.AwsConnection, result['id'])
        assert connection.aws_account_id == '987654321098'
        assert connection.default_region == '' and connection.control_bucket == ''
        assert connection.regions == []


def test_profile_edit_waits_for_source_association_and_then_refuses(pricing_postgres):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        session.add(main.AwsConnectionRegion(id=1, aws_connection_id=1, aws_region='us-east-1',
            control_bucket='old-control', active=True))
        session.commit()
    locked, release, attempting = Event(), Event(), Event()

    def associate():
        with Session(engine) as session:
            session.scalar(select(main.AwsConnectionRegion).where(main.AwsConnectionRegion.id == 1).with_for_update())
            session.add(main.Source(name='source', s3_bucket='bucket', aws_region='us-east-1',
                aws_connection_id=1, aws_connection_region_id=1, destination_bucket='destination'))
            session.flush()
            locked.set()
            assert release.wait(10)
            session.commit()

    def edit():
        assert locked.wait(10)
        with Session(engine) as session:
            attempting.set()
            payload = main.AwsConnectionRegionUpdate(aws_region='us-east-1',
                control_bucket='new-control', access_mode='PUBLIC')
            with pytest.raises(HTTPException) as error:
                main.update_aws_connection_region(1, 1, payload, session)
            assert error.value.status_code == 409
            session.rollback()

    with ThreadPoolExecutor(max_workers=2) as pool:
        associate_future = pool.submit(associate)
        edit_future = pool.submit(edit)
        try:
            assert attempting.wait(10)
        finally:
            release.set()
        associate_future.result(timeout=10)
        edit_future.result(timeout=10)
    with Session(engine) as session:
        assert session.get(main.AwsConnectionRegion, 1).control_bucket == 'old-control'


def test_profile_edit_rechecks_connection_after_concurrent_archive(pricing_postgres):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        session.add(main.AwsConnectionRegion(id=1, aws_connection_id=1, aws_region='us-east-1',
            control_bucket='old-control', active=True))
        session.commit()
    attempting = Event()
    def edit():
        with Session(engine) as session:
            def signal(_conn, _cursor, statement, *_args):
                if 'aws_connections' in statement.lower() and 'for no key update' in statement.lower():
                    attempting.set()
            event.listen(session.connection(), 'before_cursor_execute', signal)
            with pytest.raises(HTTPException) as error:
                main.update_aws_connection_region(1, 1, main.AwsConnectionRegionUpdate(
                    aws_region='us-east-1', control_bucket='new-control', access_mode='PUBLIC'), session)
            assert error.value.status_code == 409
    with Session(engine) as holder:
        account = holder.scalar(select(main.AwsConnection).where(main.AwsConnection.id == 1).with_for_update())
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(edit)
            assert attempting.wait(30)
            account.archived_at = main.utcnow()
            holder.commit()
            future.result(timeout=60)
    with Session(engine) as session:
        assert session.get(main.AwsConnectionRegion, 1).control_bucket == 'old-control'


def test_connection_profile_lock_does_not_block_source_foreign_key(pricing_postgres):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    def create_source():
        with Session(engine) as session:
            session.add(main.Source(name='source', s3_bucket='bucket', aws_region='us-east-1',
                aws_connection_id=1, destination_bucket='destination'))
            session.commit()
    with Session(engine) as holder:
        main.active_connection_for_region_update(holder, 1, lock=True)
        with ThreadPoolExecutor(max_workers=1) as pool:
            pool.submit(create_source).result(timeout=30)
        holder.rollback()


def test_source_creation_probe_does_not_hold_profile_lock_and_rechecks_it(pricing_postgres, monkeypatch):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        session.add_all([main.AwsConnectionRegion(id=1, aws_connection_id=1, aws_region='us-east-1',
            control_bucket='old-control', active=True), main.MigrationProject(id=1, name='project'),
            main.OciBucketCache(id=1, bucket_ocid='bucket-id', name='destination')])
        session.commit()
    started, release = Event(), Event()
    monkeypatch.setattr(main, 'detect_bucket_aws_region', lambda *_: 'us-east-1')
    def probe(_source):
        started.set()
        assert release.wait(30)
        return {'bucket_region': 'us-east-1', 'endpoint_mode': 'PUBLIC'}
    monkeypatch.setattr(main, 'precheck_source_aws_topology', probe)
    def create():
        with Session(engine) as session:
            with pytest.raises(HTTPException) as error:
                main.create_source(main.SourceCreate(name='new-source', s3_bucket='bucket',
                    aws_connection_id=1, destination_bucket='destination', migration_project_id=1,
                    destination_identity_copy=True), session)
            assert error.value.status_code == 409
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(create)
        try:
            assert started.wait(30)
            with Session(engine) as session:
                session.execute(text("SET LOCAL lock_timeout = '3s'"))
                profile = session.scalar(select(main.AwsConnectionRegion).where(
                    main.AwsConnectionRegion.id == 1).with_for_update())
                profile.control_bucket = 'new-control'
                session.commit()
        finally:
            release.set()
        future.result(timeout=60)
    with Session(engine) as session:
        assert not list(session.scalars(select(main.Source.id)))


def test_source_edit_rejects_discovery_queued_during_aws_probe(pricing_postgres, monkeypatch):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        account = session.get(main.AwsConnection, 1)
        profile = main.AwsConnectionRegion(id=1, aws_connection=account, aws_region='us-east-1',
            control_bucket='control', active=True, s3_addressing_style='auto')
        source = main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection=account, aws_connection_region=profile,
            destination_bucket='destination', destination_identity_copy=False)
        main.freeze_source_endpoint_configuration(source, account)
        session.add_all([source, main.OciBucketCache(id=1, bucket_ocid='id', name='destination')])
        session.commit()
    started, release = Event(), Event()
    def probe(_source):
        started.set()
        assert release.wait(30)
        return {'bucket_region': 'us-east-1', 'endpoint_mode': 'PUBLIC'}
    monkeypatch.setattr(main, 'precheck_source_aws_topology', probe)
    def edit():
        with Session(engine) as session:
            with pytest.raises(HTTPException) as error:
                main.update_source(1, main.SourceUpdate(name='changed', s3_bucket='bucket',
                    aws_region='us-east-1', aws_connection_id=1, destination_bucket='destination'), session)
            assert error.value.status_code == 409
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(edit)
        try:
            assert started.wait(30)
            with Session(engine) as session:
                job = main.queue_discovery(session.get(main.Source, 1), session)
                assert job.state == main.TaskState.READY
        finally:
            release.set()
        future.result(timeout=60)
    with Session(engine) as session:
        assert session.get(main.Source, 1).name == 'source'
        assert len(list(session.scalars(select(main.DiscoveryJob.id)))) == 1


def test_source_edit_does_not_overwrite_concurrent_source_change(pricing_postgres, monkeypatch):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        account = session.get(main.AwsConnection, 1)
        profile = main.AwsConnectionRegion(id=77, aws_connection=account, aws_region='us-east-1',
            control_bucket='control', active=True, s3_addressing_style='auto')
        source = main.Source(id=77, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection=account, aws_connection_region=profile,
            destination_bucket='destination', destination_identity_copy=False)
        main.freeze_source_endpoint_configuration(source, account)
        session.add_all([source, main.OciBucketCache(id=77, bucket_ocid='edit-concurrency', name='destination')])
        session.commit()
    started, release = Event(), Event()
    def probe(_source):
        started.set()
        assert release.wait(30)
        return {'bucket_region': 'us-east-1', 'endpoint_mode': 'PUBLIC'}
    monkeypatch.setattr(main, 'precheck_source_aws_topology', probe)
    def edit():
        with Session(engine) as session:
            with pytest.raises(HTTPException) as error:
                main.update_source(77, main.SourceUpdate(name='first-edit', s3_bucket='bucket',
                    aws_region='us-east-1', aws_connection_id=1, destination_bucket='destination'), session)
            assert error.value.status_code == 409
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(edit)
        try:
            assert started.wait(30)
            with Session(engine) as session:
                session.get(main.Source, 77).name = 'concurrent-edit'
                session.commit()
        finally:
            release.set()
        future.result(timeout=60)
    with Session(engine) as session:
        assert session.get(main.Source, 77).name == 'concurrent-edit'


def test_concurrent_tiering_probe_requests_reuse_one_job(pricing_postgres, monkeypatch):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    monkeypatch.setattr(main, 'require_intelligent_tiering_probe_worker', lambda: None)
    with Session(engine) as session:
        account = session.get(main.AwsConnection, 1)
        project = main.MigrationProject(id=77, name='tiering-concurrent')
        profile = main.AwsConnectionRegion(id=77, aws_connection=account, aws_region='us-east-1',
            control_bucket='control', active=True, s3_addressing_style='auto')
        source = main.Source(id=77, name='tiering-concurrent', s3_bucket='bucket',
            aws_region='us-east-1', aws_bucket_region='us-east-1', aws_connection=account,
            aws_connection_region=profile, migration_project=project, destination_bucket='dest')
        main.freeze_source_endpoint_configuration(source, account)
        session.add_all([source, main.ObjectRecord(source=source, object_key='object', size_bytes=1,
            storage_class='INTELLIGENT_TIERING', state=main.ObjectState.DISCOVERED)])
        session.commit()
    barrier = Barrier(2)
    def request_probe():
        with Session(engine) as session:
            barrier.wait(timeout=10)
            return main.start_intelligent_tiering_archive_probe(77, 1,
                main.IntelligentTieringArchiveProbeRequest(confirmed=True), session)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(request_probe) for _ in range(2)]
        results = [future.result(timeout=60) for future in futures]
    assert len({result['job_id'] for result in results}) == 1
    assert sorted(result['reused'] for result in results) == [False, True]
    with Session(engine) as session:
        jobs = list(session.scalars(select(main.DiscoveryJob).where(
            main.DiscoveryJob.mode == 'INTELLIGENT_TIERING_ARCHIVE_PROBE')))
        assert len(jobs) == 1


def test_tiering_probe_refuses_profile_disabled_after_candidate_selection(pricing_postgres, monkeypatch):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    monkeypatch.setattr(main, 'require_intelligent_tiering_probe_worker', lambda: None)
    with Session(engine) as session:
        account = session.get(main.AwsConnection, 1)
        project = main.MigrationProject(id=77, name='tiering-route-change')
        profile = main.AwsConnectionRegion(id=77, aws_connection=account, aws_region='us-east-1',
            control_bucket='control', active=True, s3_addressing_style='auto')
        source = main.Source(id=77, name='tiering-route-change', s3_bucket='bucket',
            aws_region='us-east-1', aws_bucket_region='us-east-1', aws_connection=account,
            aws_connection_region=profile, migration_project=project, destination_bucket='dest')
        main.freeze_source_endpoint_configuration(source, account)
        session.add_all([source, main.ObjectRecord(source=source, object_key='object', size_bytes=1,
            storage_class='INTELLIGENT_TIERING', state=main.ObjectState.DISCOVERED)])
        session.commit()
    original = main.intelligent_tiering_archive_probe_summary
    def select_then_disable(*args, **kwargs):
        result = original(*args, **kwargs)
        assert result['source_id'] == 77
        with Session(engine) as other:
            other.get(main.AwsConnectionRegion, 77).active = False
            other.commit()
        return result
    monkeypatch.setattr(main, 'intelligent_tiering_archive_probe_summary', select_then_disable)
    with Session(engine) as session:
        with pytest.raises(HTTPException) as error:
            main.start_intelligent_tiering_archive_probe(77, 1,
                main.IntelligentTieringArchiveProbeRequest(confirmed=True), session)
        assert error.value.status_code == 409
        session.rollback()
        assert not list(session.scalars(select(main.DiscoveryJob.id).where(
            main.DiscoveryJob.mode == 'INTELLIGENT_TIERING_ARCHIVE_PROBE')))


def test_discovery_refreshes_source_after_concurrent_edit(pricing_postgres, monkeypatch):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        account = session.get(main.AwsConnection, 1)
        profile = main.AwsConnectionRegion(id=1, aws_connection=account, aws_region='us-east-1',
            control_bucket='control', active=True, s3_addressing_style='auto')
        source = main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection=account, aws_connection_region=profile,
            destination_bucket='destination', destination_identity_copy=False)
        main.freeze_source_endpoint_configuration(source, account)
        session.add_all([source, main.OciBucketCache(id=1, bucket_ocid='id', name='destination')])
        session.commit()
    locked, attempting, release = Event(), Event(), Event()
    monkeypatch.setattr(main, 'precheck_source_aws_topology',
                        lambda _source: {'bucket_region': 'us-east-1', 'endpoint_mode': 'PUBLIC'})
    def edit():
        with Session(engine) as session:
            def pause(_conn, _cursor, statement, *_args):
                if 'from sources' in statement.lower() and 'for update' in statement.lower() and not locked.is_set():
                    locked.set()
                    assert release.wait(30)
            event.listen(session.connection(), 'after_cursor_execute', pause)
            return main.update_source(1, main.SourceUpdate(name='changed', s3_bucket='new-bucket',
                aws_region='us-east-1', aws_connection_id=1, destination_bucket='destination'), session)
    def discover():
        assert locked.wait(30)
        with Session(engine) as session:
            def signal(_conn, _cursor, statement, *_args):
                if 'from sources' in statement.lower() and 'for update' in statement.lower():
                    attempting.set()
            event.listen(session.connection(), 'before_cursor_execute', signal)
            source = session.get(main.Source, 1)
            job = main.queue_discovery(source, session)
            return source.s3_bucket, job.state
    with ThreadPoolExecutor(max_workers=2) as pool:
        edit_future, discovery_future = pool.submit(edit), pool.submit(discover)
        try:
            assert attempting.wait(30)
        finally:
            release.set()
        assert edit_future.result(timeout=60)['name'] == 'changed'
        assert discovery_future.result(timeout=60) == ('new-bucket', main.TaskState.READY)


def test_discovery_during_revalidation_is_rejected_until_association_commits(pricing_postgres, monkeypatch):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        session.add_all([
            main.AwsConnectionRegion(id=1, aws_connection_id=1, aws_region='us-east-1',
                control_bucket='control', active=True, s3_addressing_style='auto'),
            main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
                aws_bucket_region='us-east-1', aws_connection_id=1, destination_bucket='destination'),
            main.DiscoveryJob(id=100, source_id=1, state=main.TaskState.FAILED),
        ])
        session.commit()
    monkeypatch.setattr(main, 'precheck_source_aws_topology', lambda _source: {
        'bucket_region': 'us-east-1', 'bucket_access_confirmed': True})
    locked, release = Event(), Event()
    def revalidate():
        with Session(engine) as session:
            def pause(_conn, _cursor, statement, *_args):
                if 'from sources' in statement.lower() and 'for update' in statement.lower() and not locked.is_set():
                    locked.set()
                    assert release.wait(30)
            event.listen(engine, 'after_cursor_execute', pause)
            try:
                return main.revalidate_unstarted_source_region(1, session)
            finally:
                event.remove(engine, 'after_cursor_execute', pause)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(revalidate)
        try:
            assert locked.wait(30)
            with Session(engine) as session:
                with pytest.raises(HTTPException) as error:
                    main.queue_discovery(session.get(main.Source, 1), session)
                assert error.value.status_code == 409
        finally:
            release.set()
        assert future.result(timeout=60)['status'] == 'ALIGNED'
    with Session(engine) as session:
        source = session.get(main.Source, 1)
        assert main.queue_discovery(source, session).state == main.TaskState.READY
        assert session.get(main.DiscoveryJob, 100).state == main.TaskState.FAILED


def test_certification_reuse_stays_in_region_on_postgres(pricing_postgres, monkeypatch):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        account = session.get(main.AwsConnection, 1)
        project = main.MigrationProject(id=1, name='project')
        session.add(project)
        for number, region in ((1, 'us-east-1'), (2, 'sa-east-1')):
            profile = main.AwsConnectionRegion(id=number, aws_connection=account, aws_region=region,
                control_bucket=f'control-{number}', active=True, s3_addressing_style='auto')
            source = main.Source(id=number, name=f'source-{number}', s3_bucket=f'bucket-{number}',
                aws_region=region, aws_bucket_region=region, aws_connection=account,
                aws_connection_region=profile, migration_project=project, destination_bucket='dest')
            main.freeze_source_endpoint_configuration(source, account)
            session.add(source)
        session.add(main.Wave(id=1, source_id=1, name='cert', max_bytes=1, restore_days=3,
            restore_tier='BULK', status='PLANNED', planner_mode='PERMISSION_OPERATIONAL'))
        session.commit()
    monkeypatch.setattr(main, 'permission_restore_candidate', lambda *_: None)
    payload = main.RestorePermissionTestRequest(confirmed=True, restore_days=3, restore_tier='BULK')
    with Session(engine) as session:
        assert main.start_restore_permission_test(1, 1, payload, session)['wave_id'] == 1
        with pytest.raises(HTTPException) as error:
            main.start_restore_permission_test(1, 2, payload, session)
        assert error.value.status_code == 409


def test_concurrent_certification_requests_create_one_wave(pricing_postgres, monkeypatch):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        account = session.get(main.AwsConnection, 1)
        project = main.MigrationProject(id=1, name='project')
        profile = main.AwsConnectionRegion(id=1, aws_connection=account, aws_region='us-east-1',
            control_bucket='control', active=True, s3_addressing_style='auto')
        source = main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection=account, aws_connection_region=profile,
            migration_project=project, destination_bucket='dest')
        main.freeze_source_endpoint_configuration(source, account)
        session.add(source)
        session.commit()
    started, release, second_started = Event(), Event(), Event()
    candidate = SimpleNamespace(id=123, object_key='test', size_bytes=1, storage_class='GLACIER')
    monkeypatch.setattr(main, 'permission_restore_candidate', lambda *_: candidate)
    def assign(session, source_id, name, max_bytes, restore_days, restore_tier, _items, **kwargs):
        wave = main.Wave(source_id=source_id, name=name, max_bytes=max_bytes, restore_days=restore_days,
                         restore_tier=restore_tier, planner_mode=kwargs['planner_mode'])
        session.add(wave)
        session.flush()
        started.set()
        assert release.wait(30)
        return wave
    monkeypatch.setattr(main, 'assign_wave', assign)
    payload = main.RestorePermissionTestRequest(confirmed=True, restore_days=3, restore_tier='BULK')
    def run(second=False):
        if second:
            assert started.wait(30)
        with Session(engine) as session:
            if second:
                def signal_lock_attempt(_conn, _cursor, statement, *_args):
                    if 'aws_connections' in statement.lower() and 'for update' in statement.lower():
                        second_started.set()
                event.listen(session.connection(), 'before_cursor_execute', signal_lock_attempt)
            return main.start_restore_permission_test(1, 1, payload, session)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first, second = pool.submit(run), pool.submit(run, True)
        try:
            assert second_started.wait(30)
        finally:
            release.set()
        results = [first.result(timeout=60), second.result(timeout=60)]
    assert results[0]['wave_id'] == results[1]['wave_id']
    assert sorted(item['reused'] for item in results) == [False, True]
    with Session(engine) as session:
        assert len(list(session.scalars(select(main.Wave.id)))) == 1
        assert len(list(session.scalars(select(main.Task.id)))) == 1


def test_concurrent_new_certifications_do_not_create_duplicate_waves(pricing_postgres, monkeypatch):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        account = session.get(main.AwsConnection, 1)
        project = main.MigrationProject(id=1, name='project')
        profile = main.AwsConnectionRegion(id=1, aws_connection=account, aws_region='us-east-1',
            control_bucket='control', active=True, s3_addressing_style='auto')
        source = main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection=account, aws_connection_region=profile,
            migration_project=project, destination_bucket='dest')
        main.freeze_source_endpoint_configuration(source, account)
        session.add(source); session.flush()
        session.add(main.Wave(source_id=1, name='old-cert', max_bytes=1, restore_days=3,
            restore_tier='BULK', status='FAILED', planner_mode='PERMISSION_OPERATIONAL'))
        session.commit()
    started, release, second_started = Event(), Event(), Event()
    candidate = SimpleNamespace(id=123, object_key='test', size_bytes=1, storage_class='GLACIER')
    monkeypatch.setattr(main, 'permission_restore_candidate', lambda *_: candidate)
    def assign(session, source_id, name, max_bytes, restore_days, restore_tier, _items, **kwargs):
        wave = main.Wave(source_id=source_id, name=name, max_bytes=max_bytes, restore_days=restore_days,
                         restore_tier=restore_tier, planner_mode=kwargs['planner_mode'])
        session.add(wave); session.flush(); started.set()
        assert release.wait(30)
        return wave
    monkeypatch.setattr(main, 'assign_wave', assign)
    payload = main.RestorePermissionTestRequest(confirmed=True, new_attempt=True, restore_days=3, restore_tier='BULK')
    def run(second=False):
        if second:
            assert started.wait(30)
        with Session(engine) as session:
            if second:
                def signal(_conn, _cursor, statement, *_args):
                    if 'aws_connections' in statement.lower() and 'for update' in statement.lower():
                        second_started.set()
                event.listen(session.connection(), 'before_cursor_execute', signal)
            try:
                return main.start_restore_permission_test(1, 1, payload, session)
            except HTTPException as error:
                return error.status_code
    with ThreadPoolExecutor(max_workers=2) as pool:
        first, second = pool.submit(run), pool.submit(run, True)
        try:
            assert second_started.wait(30)
        finally:
            release.set()
        created, blocked = first.result(timeout=60), second.result(timeout=60)
    assert created['reused'] is False and blocked == 409
    with Session(engine) as session:
        assert len(list(session.scalars(select(main.Wave.id)))) == 2
        assert len(list(session.scalars(select(main.Task.id)))) == 1


def test_certification_rechecks_source_after_waiting_for_connection_lock(pricing_postgres, monkeypatch):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        account = session.get(main.AwsConnection, 1)
        project = main.MigrationProject(id=1, name='project')
        profile = main.AwsConnectionRegion(id=1, aws_connection=account, aws_region='us-east-1',
            control_bucket='control', active=True, s3_addressing_style='auto')
        source = main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection=account, aws_connection_region=profile,
            migration_project=project, destination_bucket='dest')
        main.freeze_source_endpoint_configuration(source, account)
        session.add(source)
        session.commit()
    attempting = Event()
    def certify():
        with Session(engine) as session:
            def signal(_conn, _cursor, statement, *_args):
                if 'aws_connections' in statement.lower() and 'for update' in statement.lower():
                    attempting.set()
            event.listen(session.connection(), 'before_cursor_execute', signal)
            with pytest.raises(HTTPException) as error:
                main.start_restore_permission_test(1, 1, main.RestorePermissionTestRequest(
                    confirmed=True, restore_days=3, restore_tier='BULK'), session)
            assert error.value.status_code == 409
    monkeypatch.setattr(main, 'permission_restore_candidate', lambda *_: pytest.fail('Não deve criar wave'))
    with Session(engine) as holder:
        holder.scalar(select(main.AwsConnection).where(main.AwsConnection.id == 1).with_for_update())
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(certify)
            assert attempting.wait(30)
            holder.get(main.Source, 1).aws_bucket_region = 'sa-east-1'
            holder.commit()
            future.result(timeout=60)
    with Session(engine) as session:
        assert not list(session.scalars(select(main.Wave.id)))
        assert not list(session.scalars(select(main.Task.id)))
