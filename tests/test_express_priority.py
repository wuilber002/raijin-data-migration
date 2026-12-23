import json
from datetime import timedelta

import pytest
from sqlalchemy import select

from app import express_priority as priority, main
from test_restored_transfer_priority import queued, session


def snapshot(at):
    return dict(availability='AVAILABLE', generation='test', version=10, computed_at=at,
        payload=dict(schema=3, mode='OBSERVE', reason='OBSERVED', observed_at=at,
            valid_until=at+timedelta(seconds=30), conservative_mbps=800,
            healthy_samples=2, minimum_slack_seconds=600, windows=[dict(slack_seconds=600)],
            occupancy=dict(batches={}, leased_objects=0)))


def test_global_capacity_excludes_known_leases_and_charges_new_work(session):
    source, _, _, first = queued(session, 'first')
    _, _, _, second = queued(session, 'second', source=source)
    at = main.utcnow()
    session.add(main.RuntimeLaneControlState(id=1, approved_workers=3, effective_worker_cap=4))
    first.size_bytes = second.size_bytes = 50_000_000_000
    first.state = 'LEASED'
    first.lease_expires_at = at + timedelta(minutes=3)
    batch = main.TransferDispatchBatch(source_id=source.id, wave_id=first.wave_id)
    session.add(batch)
    session.flush()
    first.dispatch_batch_id = batch.id
    session.commit()
    report = snapshot(at)
    check = priority.shared_capacity
    assert check(session, report, second, at) == 'INSUFFICIENT_SLACK'
    report['payload']['occupancy'] = dict(batches={str(first.id): batch.id}, leased_objects=1)
    assert check(session, report, second, at) == 'WOULD_FIT'
    assert check(session, report, second, at + timedelta(seconds=30)) == 'STALE_BUDGET'
    report['payload']['occupancy']['batches'][str(first.id)] += 1
    assert check(session, report, second, at + timedelta(seconds=2)) == 'OCCUPANCY_UNCERTAIN'
    assert check(session, dict(report, availability='STALE'), second, at) == 'UNAVAILABLE'
    assert check(session, dict(report, computed_at='broken'), second, at) == 'UNKNOWN_BUDGET'
    report['payload']['minimum_slack_seconds'] = None
    assert check(session, report, second, at) == 'UNKNOWN_BUDGET'


def test_concurrent_reservations_cannot_spend_same_slack(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('requires PostgreSQL row locks')
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from sqlalchemy.orm import sessionmaker
    source, _, _, first = queued(session, 'one')
    _, _, _, second = queued(session, 'two', source=source)
    session.add(main.RuntimeLaneControlState(id=1, approved_workers=3, effective_worker_cap=4))
    first.size_bytes = second.size_bytes = 50_000_000_000
    session.commit()
    at = main.utcnow()
    report = snapshot(at)
    gate = Barrier(2, timeout=10)
    factory = sessionmaker(bind=session.bind)
    def reserve(identity):
        with factory.begin() as local:
            item = local.get(main.TransferQueueItem, identity)
            gate.wait()
            reason = priority.shared_capacity(local, report, item, at, claim=True)
            if reason == 'WOULD_FIT':
                item.state = 'LEASED'
                item.lease_expires_at = at+timedelta(minutes=2)
            return reason
    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(reserve, [first.id, second.id]))
    assert results.count('WOULD_FIT') == 1
    assert set(results) <= {'WOULD_FIT', 'CONTROLLER_UNAVAILABLE', 'INSUFFICIENT_SLACK'}


@pytest.mark.parametrize('pipeline, source, expected, origin', [
    (0, 1, 0, 'PIPELINE'), (20, 1, 20, 'PIPELINE'), (1, 20, 1, 'PIPELINE'),
    (None, 20, 20, 'SOURCE'), (None, 999, 999, 'DEFAULT'), (None, None, 999, 'DEFAULT')])
def test_precedence(pipeline, source, expected, origin):
    assert priority.resolve(pipeline, source) == priority.Decision(expected, origin)


@pytest.mark.parametrize('value', [False, True, '0', 0.0, -1, 21])
def test_invalid_pipeline_priority(value):
    with pytest.raises(ValueError):
        priority.resolve(value, 2)


def prepare(session):
    source, wave, obj, item = queued(session, 'express')
    run = main.DynamicPipelineRun(source_id=source.id, selection_prefix='approved/',
                                  selection_storage_class='STANDARD', scheduled_restores=True)
    session.add(run)
    session.flush()
    params = dict(incremental=True, pipeline_priority=0, approved_prefix='approved/',
                  approved_bucket=source.s3_bucket, approved_destination=source.destination_bucket,
                  approved_route=source.destination_prefix)
    config = main.WaveCreationConfiguration(source_id=source.id, mode='dynamic',
        pipeline_run_id=run.id, parameters_json=json.dumps(params))
    session.add(config)
    session.flush()
    wave.pipeline_run_id = run.id
    wave.creation_configuration_id = config.id
    obj.object_key = 'approved/file'
    obj.destination_object_key = obj.object_key
    item.state = 'CANCELLED'
    session.flush()
    return source, wave, obj, item, run, config


def test_frozen_p0_survives_requeue_and_refresh_without_changing_urgency(session):
    source, wave, obj, item, run, config = prepare(session)
    priority.freeze(session, wave, run, config, source)
    config.revision += 1
    config.parameters_json = '{}'
    obj.multipart_upload_id = 'resume'
    obj.size_bytes = 50_000_000_000
    obj.transfer_progress_bytes = 10
    assert main.enqueue_available_transfer_objects(session, wave) == 1
    session.commit()
    assert item.state == 'MULTIPART_RESUME'
    main.refresh_transfer_queue_priorities(session, source.id)
    session.commit()
    assert item.priority_band == 'NORMAL'
    assert json.loads(item.priority_details_json)['effective_priority'] == 0
    assert json.loads(item.priority_details_json)['priority_origin'] == 'PIPELINE'
    assert priority.for_wave(session, wave).revision == 1
    assert not main.enqueue_available_transfer_objects(session, wave)


def test_p0_cannot_leak_into_ordinary_selection_or_claim(session):
    from app import real_worker as worker
    source, wave, obj, item, run, config = prepare(session)
    priority.freeze(session, wave, run, config, source)
    main.enqueue_available_transfer_objects(session, wave)
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state='RUNNING')
    session.add(task)
    settings = main.runtime_settings(session)
    session.commit()
    for state in ['READY', 'RETRY_WAIT', 'MULTIPART_RESUME']:
        item.state = state
        item.priority_details_json = '{}'
        session.commit()
        assert main.select_global_transfer_lane_candidate(session, {source.id}) is None
        assert worker._continuous_ready_item_count(session, source.id, main.utcnow()) == 0
        assert worker._continuous_global_ready_item_count(session, main.utcnow()) == 0
        assert not worker.claim_continuous_transfer_batch(session, source, settings, task, max_items=1)
        assert item.state == state
    _, _, _, normal = queued(session, 'regular', source=source)
    selected = main.select_global_transfer_lane_candidate(session, {source.id})
    assert selected.id == normal.id
    claimed = worker.claim_continuous_transfer_batch(session, source, settings, task, max_items=1)
    assert [row.id for row in claimed] == [normal.id]


def test_explicit_rank_overrides_source_and_survives_retry(session):
    source, wave, obj, item, run, config = prepare(session)
    source.business_priority = 20
    config.parameters_json = json.dumps(dict(pipeline_priority=1))
    priority.freeze(session, wave, run, config, source)
    assert main.enqueue_available_transfer_objects(session, wave) == 1
    assert json.loads(item.priority_details_json)['business_priority'] == 5
    item.state = 'RETRY_WAIT'
    session.commit()
    main.refresh_transfer_queue_priorities(session, source.id)
    session.commit()
    result = json.loads(item.priority_details_json)
    assert result['business_priority'] == 5 and result['effective_priority'] == 1
    assert main.select_global_transfer_lane_candidate(session, {source.id}).id == item.id


def test_reject_unapproved_and_changed_scope(session):
    source, wave, obj, item, run, config = prepare(session)
    run.selection_prefix = ''
    with pytest.raises(ValueError):
        priority.freeze(session, wave, run, config, source)
    assert session.scalar(select(priority.policies.c.wave_id)) is None
    run.selection_prefix = 'approved/'
    priority.freeze(session, wave, run, config, source)
    for target, field, value in [(source, 'destination_bucket', 'other'),
            (source, 'destination_prefix', 'other'), (source, 's3_bucket', 'other'),
            (obj, 'storage_class', 'GLACIER'), (obj, 'is_current_revision', False),
            (obj, 'object_key', 'approved-other/key'), (obj, 'destination_object_key', 'different'),
            (obj, 'restore_requested_at', main.utcnow())]:
        old = getattr(target, field)
        setattr(target, field, value)
        with pytest.raises(ValueError, match='outside'):
            main.enqueue_available_transfer_objects(session, wave)
        assert item.state == 'CANCELLED'
        setattr(target, field, old)
