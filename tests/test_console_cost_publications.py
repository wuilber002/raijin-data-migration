"""Published wave costs: readers, input changes, clocks and bounded work."""

from datetime import timedelta
from concurrent.futures import ThreadPoolExecutor
import json
import os
import re

import pytest
from fastapi import HTTPException
from sqlalchemy import delete, event, select, text, update
from sqlalchemy.orm import Session
from sqlalchemy.engine import make_url

from app import main, console_read_models as rm, console_read_panels as panels, maintenance
from app import console_cost_publications as pub
from test_console_cost_adapter import cost_model, AT
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models import settle


def published(engine, identity=1):
    with engine.connect() as connection:
        return rm.published_payload(connection, 'ui/wave-cost', identity)


def promote(engine, identity=1):
    result = panels.configure_reader(engine, 'wave-cost', identity, promote=True)
    assert result['matches'] and result['promoted']


def step(engine, limit):
    token = maintenance.admit(engine, 'console-consolidator')
    assert token
    try:
        with rm.projection_transaction(engine) as connection:
            assert rm._lock(connection)
            return pub.advance(connection, rm.state(connection), rm.now(), limit)
    finally:
        maintenance.finish(engine, token, 'console-consolidator')


def test_promoted_wave_cost_reader_is_static_and_never_calls_estimator_or_prices(cost_model, monkeypatch):
    promote(cost_model)
    before = published(cost_model)
    def forbid(*_args, **_kwargs):
        raise AssertionError('HTTP tried to calculate cost')
    monkeypatch.setattr(main, 'wave_cost_estimate', forbid)
    statements = []
    def capture(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(cost_model, 'before_cursor_execute', capture)
    try:
        for _ in range(10):
            with Session(cost_model) as session:
                result = main.get_wave_cost_estimate(1, session)
                assert result['totals'] == before['totals']
                assert result['read_model']['version'] == before['read_model']['version']
                assert result['read_model']['cost_inputs']['input_version']
    finally:
        event.remove(cost_model, 'before_cursor_execute', capture)
    assert not any(re.search(r'\b(?:from|join)\s+(?:objects|transfer_queue_items|cost_pricing|global_aws_pricing)\b', sql)
        or re.match(r'\s*(?:insert|update|delete)\b', sql) or 'count(' in sql or 'sum(' in sql for sql in statements)


def test_missing_promoted_cost_is_unavailable_without_legacy_fallback(cost_model, monkeypatch):
    promote(cost_model)
    with cost_model.begin() as connection:
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == 'ui/wave-cost', rm.snapshots.c.scope_id == 1))
    monkeypatch.setattr(main, 'wave_cost_estimate', lambda *_: pytest.fail('Missing cost fell back to inventory'))
    with Session(cost_model) as session, pytest.raises(HTTPException) as failed:
        main.get_wave_cost_estimate(1, session)
    assert failed.value.status_code == 503
    with cost_model.begin() as connection:
        jobs = rm.facts.panel_jobs
        tenant = rm.state(connection)['tenant_id']
        with Session(bind=connection) as session:
            def read():
                return main.get_wave_cost_estimate(1, session, managed_read=True)

            def unavailable():
                with pytest.raises(HTTPException) as error:
                    read()
                assert error.value.status_code == 503
                assert error.value.headers['X-Raijin-Error-Code'] == 'PROJECTION_PREPARATION_UNAVAILABLE'

            unavailable()
            connection.execute(jobs.insert().values(tenant_id=tenant, family='wave-cost', scope_id=2,
                queued_at=AT, due_at=AT, attempts=0, error_code='COST_PENDING', requested_version=1))
            unavailable()
            job = jobs.update().where(jobs.c.tenant_id == tenant, jobs.c.family == 'wave-cost')
            connection.execute(job.values(scope_id=1))
            response = read()
            assert response.status_code == 202 and response.headers['Retry-After'] == '5'
            connection.execute(job.values(attempts=1, error_code='RuntimeError'))
            unavailable()


@pytest.mark.parametrize('damage', ['empty', 'wrong-wave', 'missing-field', 'wrong-number'])
def test_damaged_cost_contract_is_not_served_as_zero_or_rebuilt_in_http(cost_model, monkeypatch, damage):
    promote(cost_model)
    payload = published(cost_model)
    if damage == 'empty':
        payload = {}
    elif damage == 'wrong-wave':
        payload['wave_id'] = 2
    elif damage == 'missing-field':
        del payload['observed_temporary_restore']
    else:
        payload['totals']['one_time'] = False
    with cost_model.begin() as connection:
        connection.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type == 'ui/wave-cost',
            rm.snapshots.c.scope_id == 1).values(payload_json=rm.dumps(payload)))
    monkeypatch.setattr(main, 'wave_cost_estimate', lambda *_: pytest.fail('Invalid DTO caused an HTTP calculation'))
    with Session(cost_model) as session, pytest.raises(HTTPException) as failed:
        main.get_wave_cost_estimate(1, session)
    assert failed.value.status_code == 503


def test_price_change_republishes_without_rebuilding_quantities(cost_model):
    promote(cost_model)
    before = published(cost_model)
    with cost_model.connect() as connection:
        generation = rm.cost_units.head(connection, rm.state(connection)['tenant_id'])['active_generation']
    with Session(cost_model) as session:
        session.add(main.CostPricing(aws_connection_id=1, aws_batch_job_usd=7))
        session.commit()
    with Session(cost_model) as session:
        old = main.get_wave_cost_estimate(1, session)
        assert old['totals'] == before['totals']
        assert old['read_model']['availability'] == 'STALE'
    settle(cost_model)
    after = published(cost_model)
    assert before['totals']['one_time'] != after['totals']['one_time']
    assert before['quantities'] == after['quantities']
    with cost_model.connect() as connection:
        current = rm.state(connection)
        assert rm.cost_units.head(connection, current['tenant_id'])['active_generation'] == generation
        assert connection.scalar(select(pub.publications.c.input_version).where(pub.publications.c.tenant_id == current['tenant_id'],
            pub.publications.c.scope_id == 1))


def test_unassigned_inventory_change_updates_sibling_wave_context_without_changing_its_price(cost_model):
    promote(cost_model, 3)  # Empty wave without its own quantity delta or timer.
    before = published(cost_model, 3)
    with Session(cost_model) as session:
        session.add(main.ObjectRecord(id=9000, source_id=1, wave_id=None, object_key='new-unassigned',
            size_bytes=1, storage_class='STANDARD', state='DISCOVERED'))
        session.commit()
    settle(cost_model)
    after = published(cost_model, 3)
    assert after['quantities']['source_inventory_objects'] == before['quantities']['source_inventory_objects']+1
    assert after['totals'] == before['totals']


def test_parameter_rebuild_keeps_old_cost_stale_until_new_quantity_generation_is_ready(cost_model):
    promote(cost_model)
    before = published(cost_model)
    with cost_model.begin() as connection:
        connection.execute(text('UPDATE runtime_settings SET multipart_part_size_mib=16 WHERE id=1'))
    with Session(cost_model) as session:
        old = main.get_wave_cost_estimate(1, session)
        assert old['quantities'] == before['quantities']
        assert old['read_model']['availability'] == 'STALE'
        assert 'COST_QUANTITY_PENDING' in old['read_model']['reason_codes']
    settle(cost_model)
    with Session(cost_model) as session:
        after = main.get_wave_cost_estimate(1, session)
        assert after['quantities']['multipart_part_mib'] == 16
        assert after['quantities']['oci_write_operations'] != before['quantities']['oci_write_operations']


def test_invalid_financial_configuration_does_not_block_operational_input_ack(cost_model, monkeypatch):
    promote(cost_model)
    with cost_model.begin() as connection:
        connection.execute(text('UPDATE runtime_settings SET multipart_part_size_mib=0 WHERE id=1'))
        connection.execute(text('UPDATE objects SET size_bytes=size_bytes+1 WHERE id=1'))
    for _ in range(20):
        rm.consume(cost_model, batch_size=40)
        with cost_model.connect() as connection:
            assert rm.state(connection)['last_error_code'] is None
            if not rm.capture_namespace.pending(connection, rm.state(connection)['tenant_id']):
                break
    else:
        pytest.fail('Invalid financial configuration held the operational inbox')
    with Session(cost_model) as session:
        assert main.get_wave_cost_estimate(1, session)['read_model']['availability'] == 'STALE'
    with cost_model.begin() as connection:
        connection.execute(text('UPDATE runtime_settings SET multipart_part_size_mib=64 WHERE id=1'))
    monkeypatch.setattr(rm, 'now', lambda: AT+timedelta(seconds=10))  # Honor the quantity producer's real retry backoff.
    settle(cost_model)
    with Session(cost_model) as session:
        assert main.get_wave_cost_estimate(1, session)['read_model']['availability'] == 'AVAILABLE'


def test_open_restore_timer_updates_outside_requests_and_future_timer_is_not_pending(cost_model, monkeypatch):
    promote(cost_model, 2)
    before = published(cost_model, 2)
    with cost_model.connect() as connection:
        assert not pub.pending(connection, rm.state(connection), AT)
    monkeypatch.setattr(rm, 'now', lambda: AT+timedelta(seconds=20))
    with Session(cost_model) as session:
        old = main.get_wave_cost_estimate(2, session)
        assert old['observed_temporary_restore'] == before['observed_temporary_restore']
    settle(cost_model)
    after = published(cost_model, 2)
    assert after['observed_temporary_restore']['gib_months'] > before['observed_temporary_restore']['gib_months']
    with cost_model.connect() as connection:
        assert not pub.pending(connection, rm.state(connection), rm.now())


def test_broadcast_is_bounded_and_new_request_does_not_reset_an_in_progress_cursor(cost_model):
    with Session(cost_model) as session:
        session.add_all([main.Wave(id=identity, source_id=1, name=f'Extra {identity}', max_bytes=1,
            restore_tier='BULK', restore_days=3) for identity in range(4, 12)])
        session.commit()
    with cost_model.begin() as connection:
        current = rm.state(connection)
        pub.request(connection, current)
    assert step(cost_model, 2) == 2
    with cost_model.begin() as connection:
        current = rm.state(connection)
        first = dict(pub.head(connection, current))
        assert first['cursor_id'] == 2
        pub.request(connection, dict(current, version=current['version']+100))
        assert pub.head(connection, current)['cursor_id'] == 2
    for _ in range(20):
        assert 0 < step(cost_model, 2) <= 2
        with cost_model.connect() as connection:
            current = rm.state(connection)
            row = pub.head(connection, current)
            if row['completed_version'] == first['started_version']:
                assert row['cursor_id'] == 0 and row['requested_version'] > row['completed_version']
                break
    else:
        pytest.fail('Broadcast cursor was reset instead of finishing its cycle')
    assert step(cost_model, 2) == 2
    with cost_model.connect() as connection:
        row = pub.head(connection, rm.state(connection))
        assert row['cursor_id'] == 2 and row['started_version'] == row['requested_version']


def test_failed_publication_rolls_back_response_and_provenance_but_not_input_ack(cost_model, monkeypatch):
    promote(cost_model)
    before = published(cost_model)
    with cost_model.connect() as connection:
        current = rm.state(connection)
        old_proof = dict(connection.execute(select(pub.publications).where(pub.publications.c.tenant_id == current['tenant_id'],
            pub.publications.c.family == 'wave-cost', pub.publications.c.scope_id == 1)).mappings().one())
    with Session(cost_model) as session:
        session.add(main.CostPricing(aws_connection_id=1, aws_batch_job_usd=9))
        session.commit()
    original = pub.record
    def fail(connection, current, identity, view, at):
        original(connection, current, identity, view, at)
        if identity == 1:
            raise RuntimeError('sensitive provider SQL must not be retained')
    with monkeypatch.context() as patch:
        patch.setattr(pub, 'record', fail)
        for _ in range(100):
            rm.consume(cost_model, batch_size=20)
            with cost_model.connect() as connection:
                job = connection.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.family == 'wave-cost',
                    rm.facts.panel_jobs.c.scope_id == 1)).mappings().first()
                if job and job['error_code'] == 'RuntimeError':
                    break
        else:
            pytest.fail('Fault-injected publication did not execute')
    after = published(cost_model)
    assert {key: value for key, value in after.items() if key != 'read_model'} == {key: value for key, value in before.items() if key != 'read_model'}
    with cost_model.connect() as connection:
        assert rm.state(connection)['last_error_code'] is None
        assert not connection.execute(select(rm.changes).where(rm.changes.c.entity_type == 'cost_pricing')).first()
        assert dict(connection.execute(select(pub.publications).where(pub.publications.c.tenant_id == current['tenant_id'],
            pub.publications.c.family == 'wave-cost', pub.publications.c.scope_id == 1)).mappings().one()) == old_proof
        assert 'sensitive' not in str(dict(job))
    with Session(cost_model) as session:
        assert main.get_wave_cost_estimate(1, session)['read_model']['availability'] == 'STALE'


def test_cost_family_gets_fair_turns_with_budget_one_and_a_frozen_clock(cost_model):
    promote(cost_model)
    before = published(cost_model)
    with Session(cost_model) as session:
        session.add(main.CostPricing(aws_connection_id=1, aws_batch_job_usd=11))
        session.commit()
    for number in range(120):
        with cost_model.begin() as connection:
            connection.execute(text('UPDATE objects SET transfer_progress_bytes=:number WHERE id=1'), {'number': number})
        result = rm.consume(cost_model, batch_size=1)
        assert result['processed']+result.get('inventory_processed', 0)+result.get('rebuild_failed_attempt_budget', 0) <= 1
        after = published(cost_model)
        if after['totals']['one_time'] != before['totals']['one_time']:
            break
    else:
        pytest.fail('Financial publication starved behind continuous progress/other panels')


def test_cost_wait_yields_shared_turn_without_losing_reserved_turn(cost_model, monkeypatch):
    selected = []
    def build(_session, family, identity):
        selected.append((family, identity))
        if family == 'wave-cost':
            raise rm.ProjectionUnavailable('waiting for quantities')
        return None

    monkeypatch.setattr(panels, 'build_payload', build)
    jobs = rm.facts.panel_jobs
    with cost_model.begin() as connection:
        current = rm.state(connection)
        tenant = current['tenant_id']
        pub.enqueue(connection, current, [1])
        cost = (jobs.c.tenant_id == tenant) & (jobs.c.family == 'wave-cost')
        connection.execute(update(jobs).where(cost).values(queued_at=AT-timedelta(minutes=1)))
        connection.execute(jobs.insert().values(tenant_id=tenant, family='source-summary-light',
            scope_id=1, queued_at=AT-timedelta(seconds=1), due_at=AT, attempts=0,
            requested_version=current['version']+1))
        assert panels.tick(connection, current, 1) == 1
        assert panels.tick(connection, current, 1) == 1
        assert selected == [('wave-cost', 1), ('source-summary-light', 1)]
        pending = connection.execute(select(jobs).where(cost)).mappings().one()
        assert pending['error_code'] == 'COST_PENDING' and pending['attempts'] == 0
        assert pending['requested_version'] == current['version']+1
        pub.enqueue(connection, current, [1])
        assert panels.tick(connection, current, 1, preferred_family='wave-cost') == 1
        assert selected[-1] == ('wave-cost', 1)
        assert connection.execute(select(jobs).where(cost)).mappings().one()['queued_at'] > pending['queued_at']


def test_logical_fifo_rotates_expected_dependency_and_respects_retry_backoff(cost_model):
    with cost_model.begin() as connection:
        current = rm.state(connection)
        pub.enqueue(connection, current, [1, 2, 3])
        base = (rm.facts.panel_jobs.c.tenant_id == current['tenant_id']) & (rm.facts.panel_jobs.c.family == 'wave-cost')
        connection.execute(update(rm.facts.panel_jobs).where(base, rm.facts.panel_jobs.c.scope_id == 3)
            .values(attempts=1, due_at=AT+timedelta(seconds=20)))
        assert pub.select_job(connection, current, AT)['scope_id'] == 1
        connection.execute(update(rm.facts.panel_jobs).where(base, rm.facts.panel_jobs.c.scope_id == 1)
            .values(first_requested_version=current['version']+10))
        assert pub.select_job(connection, current, AT)['scope_id'] == 2
        assert pub.select_job(connection, dict(current, version=15), AT)['scope_id'] == 2
        assert pub.select_job(connection, dict(current, version=15), AT+timedelta(seconds=21))['scope_id'] == 3


def test_clock_rollback_republishes_open_cost_with_budget_one_without_a_timer_loop(cost_model, monkeypatch):
    promote(cost_model, 2)
    before = published(cost_model, 2)
    monkeypatch.setattr(rm, 'now', lambda: AT-timedelta(seconds=30))
    with Session(cost_model) as session:
        old = main.get_wave_cost_estimate(2, session)
        assert old['read_model']['availability'] == 'STALE'
        assert 'COST_CLOCK_AHEAD' in old['read_model']['reason_codes']
    for _ in range(30):
        result = rm.consume(cost_model, batch_size=1)
        assert result['processed']+result.get('inventory_processed', 0)+result.get('rebuild_failed_attempt_budget', 0) <= 1
        after = published(cost_model, 2)
        if after['observed_temporary_restore']['gib_months'] < before['observed_temporary_restore']['gib_months']:
            break
    else:
        pytest.fail('Rollback timer repeatedly enqueued the same pending wave')
    with cost_model.connect() as connection:
        row = connection.execute(select(pub.publications).where(pub.publications.c.scope_id == 2)).mappings().one()
        assert not row['refresh_pending']


def test_broadcast_failure_has_durable_backoff_and_does_not_reset_applied_inputs(cost_model, monkeypatch):
    with cost_model.begin() as connection:
        current = rm.state(connection)
        pub.request(connection, current)
        version = current['version']
    original = pub._advance
    def fail(*_args):
        raise ValueError('Sensitive endpoint and provider details must not be retained')
    monkeypatch.setattr(pub, '_advance', fail)
    assert step(cost_model, 2) == 2
    with cost_model.connect() as connection:
        row = pub.head(connection, rm.state(connection))
        assert row['failures'] == 1 and row['error_code'] == 'ValueError'
        assert 'Sensitive' not in str(dict(row))
        assert rm.facts.timestamp(row['retry_at']) == AT+timedelta(seconds=5)
        assert rm.state(connection)['version'] == version
    assert step(cost_model, 2) == 0
    monkeypatch.setattr(pub, '_advance', original)
    monkeypatch.setattr(rm, 'now', lambda: AT+timedelta(seconds=6))
    assert 0 < step(cost_model, 2) <= 2
    with cost_model.connect() as connection:
        row = pub.head(connection, rm.state(connection))
        assert row['failures'] == 0 and row['error_code'] is None and row['retry_at'] is None


def test_cost_delta_invalidations_chunk_the_two_wave_fanout_of_the_maximum_input_budget(cost_model, monkeypatch):
    pages, original = [], pub.enqueue
    def enqueue(connection, current, identities, **kwargs):
        pages.append(len(identities))
        return original(connection, current, identities, **kwargs)
    monkeypatch.setattr(pub, 'enqueue', enqueue)
    with cost_model.begin() as connection:
        current = rm.state(connection)
        generation = rm.cost_units.head(connection, current['tenant_id'])['active_generation']
        rm.cost_units._flush(connection, current['tenant_id'], {
            (generation, 'wave', identity): {'objects': 1} for identity in range(10000, 12000)})
        assert pages == [1000, 1000]
        jobs = list(connection.scalars(select(rm.facts.panel_jobs.c.scope_id).where(
            rm.facts.panel_jobs.c.tenant_id == current['tenant_id'], rm.facts.panel_jobs.c.family == pub.FAMILY)))
        assert set(jobs) >= set(range(10000, 12000))


def test_scoped_cleanup_invalidation_can_reach_a_previously_published_wave_outside_its_current_cohort(cost_model):
    with cost_model.begin() as connection:
        current = rm.state(connection)
        # A source leaves a frozen cohort. Its published financial entry still
        # needs a cleanup job, while unrelated foreign waves must be ignored.
        connection.execute(update(rm.scopes.activation).where(rm.scopes.activation.c.tenant_id == current['tenant_id'])
            .values(kind='SOURCE', identity=999))
        connection.execute(delete(rm.scopes.members).where(rm.scopes.members.c.tenant_id == current['tenant_id']))
        connection.info.pop('console_activation_scope', None)
        pub.enqueue(connection, current, [2, 500000])
        rows = list(connection.scalars(select(rm.facts.panel_jobs.c.scope_id).where(
            rm.facts.panel_jobs.c.tenant_id == current['tenant_id'], rm.facts.panel_jobs.c.family == pub.FAMILY)))
        assert rows == [2]
        with Session(bind=connection, join_transaction_mode='rollback_only') as session:
            assert panels.build_payload(session, pub.FAMILY, 2) is None
        assert panels.tick(connection, current, current['version']+1, preferred_family=pub.FAMILY) == 1
        assert connection.execute(select(pub.publications).where(pub.publications.c.tenant_id == current['tenant_id'],
            pub.publications.c.scope_id == 2)).first() is None


@pytest.mark.parametrize('cost_model', ['postgres'], indirect=True)
def test_postgres_cost_queue_and_sparse_clock_seeks_use_bounded_indexes(cost_model):
    with cost_model.begin() as connection:
        current = dict(tenant_id='cost-scale-fixture', version=0)
        connection.execute(rm.facts.panel_jobs.insert(), [dict(tenant_id=current['tenant_id'], family=pub.FAMILY,
            scope_id=identity, queued_at=AT, due_at=AT+timedelta(seconds=identity),
            attempts=identity % 2, requested_version=identity, first_requested_version=identity)
            for identity in range(1, 10001)])
        connection.execute(pub.publications.insert(), [dict(tenant_id=current['tenant_id'], family=pub.FAMILY,
            scope_id=identity, input_version='a'*64, quantity_generation='b'*32, quantity_version=1, quantity_policy_version=1,
            part_mib=64, verified_at=AT-timedelta(seconds=10),
            next_refresh_at=AT+timedelta(seconds=identity-100), refresh_pending=False)
            for identity in range(1, 10001)])
        connection.exec_driver_sql('ANALYZE console_read_panel_jobs')
        connection.exec_driver_sql('ANALYZE console_cost_publications')
        statements = []
        def capture(_c, _cu, sql, parameters, *_):
            statements.append((sql, parameters))
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            assert pub.select_job(connection, current, AT)['scope_id'] == 2
            assert pub.select_job(connection, dict(current, version=15), AT+timedelta(seconds=2))['scope_id'] == 1
            assert len(pub._due(connection, current, AT, 2)) == 2
        finally:
            event.remove(connection, 'before_cursor_execute', capture)
        used_indexes = set()
        def check(plan):
            assert plan['Node Type'] not in {'Sort', 'Seq Scan'}
            assert plan.get('Rows Removed by Filter', 0) <= 2
            if 'Index Name' in plan:
                used_indexes.add(plan['Index Name'])
            for child in plan.get('Plans', []):
                check(child)
        for sql, parameters in statements:
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql, parameters).scalar_one()
            check(plan[0]['Plan'])
        assert used_indexes >= {'ix_console_cost_ready_jobs', 'ix_console_cost_retry_jobs',
            'ix_console_cost_publication_due', 'ix_console_cost_publication_rewind'}


@pytest.mark.parametrize('clock_step', [0, 1])
def test_rebuild_cutover_and_retired_cleanup_preserve_promoted_financial_reader(cost_model, monkeypatch, clock_step):
    from app import console_generation_rebuild as rebuild, console_generation_cutover as cutover
    from app import console_generation_cleanup as cleanup, console_generation_validation as validation
    promote(cost_model, 2)
    job = rebuild.request(cost_model)
    stamp = [AT]
    monkeypatch.setattr(rm, 'now', lambda: stamp[0])
    for _ in range(250):
        result = rm.consume(cost_model, batch_size=100)
        assert result['processed']+result.get('inventory_processed', 0)+result.get('rebuild_failed_attempt_budget', 0) <= 100
        with cost_model.connect() as connection:
            if rebuild.current(connection)['state'] == 'READY':
                break
        stamp[0] += timedelta(seconds=clock_step)
    else:
        with cost_model.connect() as connection:
            reason = connection.execute(select(validation.control)).mappings().all()
            errors = connection.execute(select(validation.checks).where(validation.checks.c.status != 'MATCH')).mappings().all()
        pytest.fail(f'Financial rebuild did not validate: {reason}; unfinished={errors}')
    with cost_model.connect() as connection:
        proof = connection.execute(select(pub.publications).where(pub.publications.c.tenant_id == job['candidate_tenant'],
            pub.publications.c.scope_id == 2)).mappings().one()
        assert proof['input_version'] and not proof['refresh_pending']
    cutover.promote(cost_model, job['execution_id'], grace_seconds=60)
    with Session(cost_model) as session:
        result = main.get_wave_cost_estimate(2, session)
        assert result['wave_id'] == 2 and result['read_model']['cost_inputs']['input_version'] == proof['input_version']
    with cost_model.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(not_before=stamp[0]))
    for _ in range(150):
        rm.consume(cost_model, batch_size=100)
        with cost_model.connect() as connection:
            if rebuild.current(connection)['state'] == 'SUCCEEDED':
                break
    else:
        pytest.fail('Retired cost publication metadata was not collected')
    with cost_model.connect() as connection:
        for table in (pub.publications, pub.broadcasts):
            assert connection.execute(select(table).where(table.c.tenant_id == job['active_tenant'])).first() is None
        assert connection.execute(select(pub.publications).where(pub.publications.c.tenant_id == job['candidate_tenant'],
            pub.publications.c.scope_id == 2)).first()


@pytest.mark.parametrize('cost_model', ['postgres'], indirect=True)
def test_financial_publication_sse_identifies_exact_wave_after_commit_only(cost_model):
    import psycopg
    from app import console_generation_context as context
    promote(cost_model)
    url = make_url(os.environ['RAIJIN_TEST_POSTGRES_URL']).set(drivername='postgresql')
    with psycopg.connect(url.render_as_string(hide_password=False), autocommit=True) as listener:
        listener.execute('LISTEN raijin_console_change')
        def receive():
            return [json.loads(item.payload) for item in listener.notifies(timeout=.1, stop_after=1)]
        with cost_model.connect() as connection:
            transaction = connection.begin()
            rm._notify_publication(connection, 'ui/wave-cost', 1, 900)
            assert receive() == []
            transaction.rollback()
        assert receive() == []
        with cost_model.begin() as connection, context.candidate():
            rm._notify_publication(connection, 'ui/wave-cost', 1, 901)
        assert receive() == []
        with cost_model.begin() as connection:
            rm._notify_publication(connection, 'ui/wave-cost', 2, 902)
        assert receive() == []  # Another, unpromoted wave stays silent.
        with cost_model.begin() as connection:
            rm._notify_publication(connection, 'ui/wave-cost', 1, 903)
            assert receive() == []
        assert receive() == [dict(kind='CONSOLE_PROJECTION_PUBLISHED', family='wave-cost', version=903,
            source_id=1, wave_id=1, migration_project_id=1, topics=['cost'])]


@pytest.mark.parametrize('cost_model', ['postgres'], indirect=True)
def test_ten_concurrent_promoted_financial_reads_work_in_read_only_transactions(cost_model, monkeypatch):
    promote(cost_model)
    monkeypatch.setattr(main, 'wave_cost_estimate', lambda *_: pytest.fail('Read-only consumer called financial builder'))
    statements = []
    def capture(_c, _cu, sql, *_):
        statements.append(sql.lower())
    def read(_number):
        with cost_model.connect() as connection:
            transaction = connection.begin()
            connection.exec_driver_sql('SET TRANSACTION READ ONLY')
            with Session(bind=connection, join_transaction_mode='rollback_only') as session:
                result = main.get_wave_cost_estimate(1, session)
                assert not session.new and not session.dirty and not session.deleted
            assert transaction.is_active
            transaction.rollback()
            return result
    event.listen(cost_model, 'before_cursor_execute', capture)
    try:
        with ThreadPoolExecutor(max_workers=4) as executor:
            results = list(executor.map(read, range(10)))
    finally:
        event.remove(cost_model, 'before_cursor_execute', capture)
    assert all(result == results[0] for result in results)
    assert not any(re.search(r'\b(?:from|join)\s+(?:objects|transfer_queue_items|cost_pricing|global_aws_pricing)\b', sql)
        or re.match(r'\s*(?:insert|update|delete)\b', sql) or 'count(' in sql or 'sum(' in sql for sql in statements)
