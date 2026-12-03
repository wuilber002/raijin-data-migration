"""Applied owner/policy snapshots survive late commits, deletion and reparenting."""

import json

import pytest
from sqlalchemy import event, select, text, update
from sqlalchemy.orm import Session

from app import console_read_models as rm, console_cost_frames as frames
from app import console_cost_wave_frames as waves, cost_wave_metadata as policy
from app import main, cost_estimator
from test_console_cost_adapter import cost_model, AT
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_cost_parent_builds import unit
from test_console_cost_units import ready, quantity

BASIS = 'a'*64


def begin(engine):
    with unit(engine) as (connection, current):
        return frames.begin(connection, current, basis=BASIS, reference_at=AT)['generation']


def collect(engine, generation, source=1, limit=1):
    cursor, result, pages = 0, {}, []
    for _ in range(30):
        with unit(engine) as (connection, current):
            page = waves.advance_source_page(connection, current, generation, source_id=source, after=cursor, limit=limit)
        assert 1 <= page['used'] <= limit
        assert page['cursor_id'] > cursor or page['done']
        result.update(page['packets'])
        pages.append(page)
        cursor = page['cursor_id']
        if page['done']:
            return result, pages
    pytest.fail('Financial wave owner cursor did not finish')


def test_owner_pages_and_frozen_policy_are_bounded_and_do_not_query_inventory(cost_model):
    generation = begin(cost_model)
    statements = []
    def observe(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(cost_model, 'before_cursor_execute', observe)
    try:
        result, pages = collect(cost_model, generation)
    finally:
        event.remove(cost_model, 'before_cursor_execute', observe)
    assert list(result) == [1, 2, 3] and len(pages) == 4
    assert result[1]['restore_tier'] == 'BULK' and result[1]['restore_days'] == 4
    assert not any('from objects' in sql or 'from transfer_queue_items' in sql or 'count(' in sql or
        ' from cost_pricing' in sql or ' from global_aws_pricing' in sql for sql in statements)


def test_late_low_id_and_new_high_id_are_absent_while_deletion_and_reparent_keep_old_membership(cost_model):
    with Session(cost_model) as session:
        session.add(main.Source(id=2, name='Other source', s3_bucket='other', destination_bucket='other',
            aws_region='sa-east-1', aws_connection_id=1, migration_project_id=1))
        session.add(main.Wave(id=10, source_id=1, name='Frontier', max_bytes=100, restore_days=3, restore_tier='BULK'))
        session.commit()
    ready(cost_model, 40)
    generation = begin(cost_model)
    with Session(cost_model) as session:
        item = session.get(main.Wave, 1)
        item.source_id, item.restore_tier, item.restore_days = 2, 'STANDARD', 29
        session.delete(session.get(main.Wave, 3))
        session.delete(session.get(main.Wave, 10))
        session.add_all([main.Wave(id=identity, source_id=1, name=f'Late {identity}',
            max_bytes=100, restore_days=3, restore_tier='BULK') for identity in (5, 20)])
        session.commit()
    ready(cost_model, 40)
    result, _ = collect(cost_model, generation)
    assert list(result) == [1, 2, 3, 10]
    assert result[1]['source_id'] == 1 and result[1]['restore_tier'] == 'BULK' and result[1]['restore_days'] == 4
    other, pages = collect(cost_model, generation, source=2)
    assert other == {} and pages[0]['identities'] == [1] and pages[0]['used'] == 1
    with unit(cost_model) as (connection, current):
        assert waves.read_frozen(connection, current, generation, 5) is None
        assert waves.freeze(connection, current, generation, [20]) == 1
        assert waves.read_frozen(connection, current, generation, 20) is None


def test_later_policy_changes_cannot_overwrite_first_before_image(cost_model):
    generation = begin(cost_model)
    for tier, days in [('STANDARD', 9), ('BULK', 15)]:
        with cost_model.begin() as connection:
            connection.execute(text('UPDATE waves SET restore_tier=:tier,restore_days=:days WHERE id=1'),
                {'tier': tier, 'days': days})
        ready(cost_model, 40)
    with cost_model.connect() as connection:
        saved = waves.read_frozen(connection, rm.state(connection), generation, 1)
        assert saved['restore_tier'] == 'BULK' and saved['restore_days'] == 4


def test_failed_metadata_capture_rolls_back_copies_but_preserves_quantity_generation_and_root_ack(cost_model, monkeypatch):
    generation = begin(cost_model)
    original = quantity(cost_model)['generation']
    store = waves._store
    def fail(*args):
        store(*args)
        raise RuntimeError('private provider/SQL detail must not be retained')
    monkeypatch.setattr(waves, '_store', fail)
    with cost_model.begin() as connection:
        connection.execute(text("UPDATE waves SET restore_tier='STANDARD' WHERE id=1"))
    ready(cost_model, 40)
    with cost_model.connect() as connection:
        current = rm.state(connection)
        assert not rm.capture_namespace.pending(connection, current['tenant_id'])
        row = frames.get(connection, current, generation)
        assert row['state'] == 'ABORTED' and row['error_code'] == 'RuntimeError'
        assert 'private' not in str(dict(row))
        assert connection.execute(select(waves.copies)).first() is None
        raw = connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.entity_type == 'waves', rm.ledger.c.entity_id == 1))
        assert policy.packet(json.loads(raw))['restore_tier'] == 'STANDARD'
    assert quantity(cost_model)['generation'] == original


def test_sealed_metadata_read_is_read_only_and_does_not_fall_back_to_live_inputs(cost_model):
    generation = begin(cost_model)
    collect(cost_model, generation)
    with unit(cost_model) as (connection, current):
        frames.seal(connection, current, generation)
    with cost_model.begin() as connection:
        connection.execute(text("UPDATE waves SET restore_tier='STANDARD' WHERE id=1"))
    ready(cost_model, 40)
    statements = []
    def observe(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(cost_model, 'before_cursor_execute', observe)
    try:
        with cost_model.begin() as connection:
            connection.execute(text('SET TRANSACTION READ ONLY' if cost_model.dialect.name == 'postgresql' else 'PRAGMA query_only=ON'))
            saved = waves.read_frozen(connection, rm.state(connection), generation, 1)
            assert saved['restore_tier'] == 'BULK'
    finally:
        event.remove(cost_model, 'before_cursor_execute', observe)
        if cost_model.dialect.name == 'sqlite':
            with cost_model.connect() as connection:
                connection.execute(text('PRAGMA query_only=OFF'))
    assert not any('from console_read_contributions' in sql or 'from console_read_facts' in sql or
        'from objects' in sql or 'from waves' in sql or sql.lstrip().startswith(('insert ', 'update ', 'delete ')) for sql in statements)


def test_metadata_and_quantity_before_images_reproduce_the_same_prechange_financial_dto(cost_model):
    with Session(cost_model) as session:
        wave = session.get(main.Wave, 1)
        expected = main.wave_cost_estimate(session, wave)
        pricing = main.pricing_for_read(session, 1)
        context = dict(wave_id=1, connection_id=1, connection_label=wave.source.aws_connection.label,
            pricing={field:getattr(pricing, field) for field in cost_estimator.PRICING_FIELDS},
            public=main.global_pricing_summary(session, wave.source.aws_region), preserve_s3_tags=True,
            cost_include_aws_transfer_out=True)
    generation = begin(cost_model)
    with cost_model.begin() as connection:
        connection.execute(text("UPDATE waves SET restore_tier='STANDARD',restore_days=29 WHERE id=1"))
        connection.execute(text('UPDATE objects SET size_bytes=size_bytes+17 WHERE id=1'))
    ready(cost_model, 40)
    with unit(cost_model) as (connection, current):
        waves.freeze(connection, current, generation, [1])
        frames.freeze(connection, current, generation, [('wave', 1), ('source', 1)])
        wave = waves.read_frozen(connection, current, generation, 1)
        units = frames.read_frozen(connection, current, generation, 'wave', 1)
        source = frames.read_frozen(connection, current, generation, 'source', 1)
    actual = cost_estimator.estimate_wave(**context, restore_tier=wave['restore_tier'], restore_days=wave['restore_days'],
        multipart_part_mib=units['part_mib'], quantities=units['metrics'], source_objects=source['metrics']['objects'],
        observed_temp_gib_months=units['observed_gib_months'])
    assert actual == expected


def test_metadata_upgrade_replays_only_wave_ids_and_preserves_healthy_quantities(cost_model):
    original = quantity(cost_model)['generation']
    with cost_model.begin() as connection:
        current = rm.state(connection)
        rows = list(connection.execute(select(rm.ledger.c.entity_id, rm.ledger.c.payload_json).where(
            rm.ledger.c.tenant_id == current['tenant_id'], rm.ledger.c.entity_type == 'waves')))
        for identity, raw in rows:
            payload = json.loads(raw)
            for field in ('cost_wave_version', 'cost_wave_tier', 'cost_wave_days'):
                payload.pop(field, None)
            connection.execute(update(rm.ledger).where(rm.ledger.c.tenant_id == current['tenant_id'],
                rm.ledger.c.entity_type == 'waves', rm.ledger.c.entity_id == identity).values(payload_json=rm.dumps(payload)))
        waves.prepare_upgrade(connection)
    statements = []
    def observe(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(cost_model, 'before_cursor_execute', observe)
    try:
        for _ in range(100):
            rm.consume(cost_model, batch_size=2)
            with cost_model.connect() as connection:
                current = rm.state(connection)
                if rm.facts.ready(connection, current['tenant_id']) and not rm.capture_namespace.pending(connection, current['tenant_id']):
                    break
        else:
            pytest.fail('Wave metadata replay did not finish')
    finally:
        event.remove(cost_model, 'before_cursor_execute', observe)
    assert quantity(cost_model)['generation'] == original
    assert not any('from objects' in sql or 'from transfer_queue_items' in sql for sql in statements)
    with cost_model.connect() as connection:
        for raw in connection.scalars(select(rm.ledger.c.payload_json).where(rm.ledger.c.entity_type == 'waves')):
            assert policy.packet(json.loads(raw))['source_id'] == 1


def test_irrelevant_wave_status_updates_do_not_duplicate_metadata_or_restart_the_frame(cost_model):
    generation = begin(cost_model)
    with cost_model.begin() as connection:
        connection.execute(text("UPDATE waves SET status='RESTORING',poll_count=9 WHERE id=1"))
    ready(cost_model, 40)
    with cost_model.connect() as connection:
        current = rm.state(connection)
        assert frames.capturing(connection, current)['generation'] == generation
        assert connection.execute(select(waves.copies)).first() is None


def test_producer_rollback_does_not_change_the_frame_or_its_applied_policy(cost_model):
    generation = begin(cost_model)
    with pytest.raises(RuntimeError, match='producer rollback'):
        with cost_model.begin() as connection:
            connection.execute(text("UPDATE waves SET restore_tier='STANDARD' WHERE id=1"))
            raise RuntimeError('producer rollback')
    with cost_model.connect() as connection:
        current = rm.state(connection)
        assert not rm.capture_namespace.pending(connection, current['tenant_id'])
        assert connection.execute(select(waves.copies)).first() is None
    result, _ = collect(cost_model, generation)
    assert result[1]['restore_tier'] == 'BULK'


def test_private_wave_copies_are_isolated_and_collected_without_touching_active_frame(cost_model):
    from app import console_generation_context as context, console_generation_cleanup as cleanup
    from app import console_generation_rebuild as rebuild
    from test_console_generation_cutover import validated
    generation = begin(cost_model)
    collect(cost_model, generation)
    job = validated(cost_model)
    with unit(cost_model) as (connection, active), context.candidate():
        current = rm.state(connection)
        with pytest.raises(ValueError, match='namespace'):
            waves.read_frozen(connection, active, generation, 1)
        candidate = frames.begin(connection, current, basis=BASIS, reference_at=AT)['generation']
        page = waves.advance_source_page(connection, current, candidate, source_id=1, limit=100)
        assert set(page['packets']) == {1, 2, 3}
        frames.seal(connection, current, candidate)
    cleanup.cancel(cost_model, job['execution_id'])
    for _ in range(200):
        rm.consume(cost_model, batch_size=20)
        with cost_model.connect() as connection:
            if rebuild.current(connection)['state'] == 'CANCELLED':
                break
    else:
        pytest.fail('Private wave-frame namespace was not collected')
    with cost_model.connect() as connection:
        assert connection.execute(select(waves.copies).where(waves.copies.c.tenant_id == job['candidate_tenant'])).first() is None
        assert waves.read_frozen(connection, rm.state(connection), generation, 1)['restore_tier'] == 'BULK'


def test_corrupt_frozen_owner_or_packet_refuses_instead_of_reading_current_domain(cost_model):
    generation = begin(cost_model)
    with unit(cost_model) as (connection, current):
        waves.freeze(connection, current, generation, [1])
        connection.execute(update(waves.copies).values(source_id=2))
        with pytest.raises(ValueError, match='ownership'):
            waves.read_frozen(connection, current, generation, 1)
        connection.execute(update(waves.copies).values(source_id=1, packet_json='null'))
        with pytest.raises(ValueError, match='packet'):
            waves.read_frozen(connection, current, generation, 1)


def test_postgres_live_and_old_owner_pages_use_natural_indexes_without_a_sort(pricing_postgres, monkeypatch):
    # Reuse a complete real-model fixture, rather than an incomplete DDL adapter.
    monkeypatch.setattr(rm, 'now', lambda: AT)
    main.Base.metadata.create_all(pricing_postgres)
    with pricing_postgres.begin() as connection:
        from app import maintenance
        maintenance.locked_control(connection)
        rm.install(connection)
    with Session(pricing_postgres) as session:
        session.add(main.RuntimeSettings(id=1, cost_estimation_enabled=True, multipart_part_size_mib=64))
        session.commit()
    rm.start_bootstrap(pricing_postgres)
    from test_console_read_models import settle
    settle(pricing_postgres)
    ready(pricing_postgres, 40)
    payloads, packets = {}, {}
    for owner in range(1, 101):
        payload = rm._encode_payload('waves', dict(source_id=owner, restore_tier='BULK', restore_days=7))
        payloads[owner] = rm.dumps(payload)
        packets[owner] = rm.dumps(policy.packet(payload))
    with pricing_postgres.begin() as connection:
        current = rm.state(connection)
        connection.execute(rm.ledger.insert(), [dict(tenant_id=current['tenant_id'], entity_type='waves',
            entity_id=identity, payload_json=payloads[1+(identity-1000)%100]) for identity in range(1000, 21000)])
        connection.execute(rm.facts.facts.insert(), [dict(tenant_id=current['tenant_id'], entity_type='waves',
            entity_id=identity, source_id=1+(identity-1000)%100, attempted=False, pending=False,
            scheduled=False, expiry_accounted=True) for identity in range(1000, 11000)])
    generation = begin(pricing_postgres)
    with pricing_postgres.begin() as connection:
        current = rm.state(connection)
        connection.execute(waves.copies.insert(), [dict(tenant_id=current['tenant_id'], generation=generation,
            wave_id=identity, source_id=1+(identity-1000)%100,
            packet_json=packets[1+(identity-1000)%100]) for identity in range(11000, 21000)])
        connection.execute(text("DELETE FROM console_read_contributions WHERE entity_type='waves' AND entity_id>=11000"))
        connection.execute(text('ANALYZE console_read_facts'))
        connection.execute(text('ANALYZE console_cost_frame_waves'))
    captured = []
    def record(_c, _cu, sql, parameters, *_):
        if sql.lstrip().lower().startswith('select') and ('from console_read_facts ' in sql.lower() or
                'from console_cost_frame_waves ' in sql.lower()) and 'source_id =' in sql:
            captured.append((sql, parameters))
    event.listen(pricing_postgres, 'before_cursor_execute', record)
    try:
        with unit(pricing_postgres) as (connection, current):
            for after in (0, 10999):
                page = waves.source_page(connection, current, generation, source_id=1, after=after, limit=20)
                assert len(page['identities']) == 20 and page['used'] == 20
    finally:
        event.remove(pricing_postgres, 'before_cursor_execute', record)
    assert len(captured) == 4
    with pricing_postgres.connect() as connection:
        for sql, parameters in captured:
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql, parameters).scalar_one()[0]['Plan']
            def nodes(node):
                return [node]+[child for item in node.get('Plans', []) for child in nodes(item)]
            found = nodes(plan)
            assert not any(node['Node Type'] in {'Seq Scan', 'Sort', 'Aggregate'} for node in found), plan
            expected = 'ix_console_facts_source_recent' if 'from console_read_facts ' in sql.lower() else 'ix_console_cost_frame_wave_owner'
            exact_owner_seek = any(node.get('Index Name') == expected for node in found)
            # Beyond the maximum live ID, PostgreSQL can prove EOF through
            # the shorter PK range instead. Require zero rows/discards and a
            # tiny fixed buffer footprint, never force an alternate planner.
            empty_pk_seek = (expected == 'ix_console_facts_source_recent' and plan['Actual Rows'] == 0
                and any(node.get('Index Name') == 'console_read_facts_pkey' and node['Actual Rows'] == 0
                    and all(key in node.get('Index Cond', '') for key in ('tenant_id', 'entity_type', 'entity_id'))
                    for node in found)
                and plan.get('Shared Hit Blocks', 0)+plan.get('Shared Read Blocks', 0) <= 16)
            assert exact_owner_seek or empty_pk_seek, plan
            assert plan['Actual Rows'] <= 20 and all(node.get('Rows Removed by Filter', 0) == 0 for node in found)
