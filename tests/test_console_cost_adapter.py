"""Existing monetary contracts consume the bounded producer in builder context."""

from datetime import datetime, timedelta, timezone
import uuid

import pytest
from fastapi.encoders import jsonable_encoder
from sqlalchemy import create_engine, event, text
from sqlalchemy.orm import Session

from app import main, maintenance, console_read_models as rm, console_read_panels as panels
from test_console_cost_units import ready
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models import settle

AT = datetime(2026, 12, 3, 0, 0, 0, 123456, tzinfo=timezone.utc)


@pytest.fixture(params=['sqlite', 'postgres'])
def cost_model(request, monkeypatch):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if request.param == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    monkeypatch.setattr(rm, 'LOCK_ID', uuid.uuid4().int % (2**63))
    monkeypatch.setattr(rm, 'now', lambda: AT)
    monkeypatch.setattr(main, 'utcnow', lambda: AT)
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        maintenance.locked_control(connection)
        rm.install(connection)
    with Session(engine) as session:
        if session.get(main.AwsConnection, 1) is None:
            session.add(main.AwsConnection(id=1, label='Cost test', secret_ocid='local-test-only',
                aws_account_id='123456789012', default_region='sa-east-1', control_bucket='control'))
        session.add(main.RuntimeSettings(id=1, cost_estimation_enabled=True, multipart_part_size_mib=64,
            preserve_s3_tags=True, cost_include_aws_transfer_out=True))
        session.add(main.MigrationProject(id=1, name='Cost project'))
        session.add(main.Source(id=1, name='Cost source', s3_bucket='bucket', destination_bucket='dest',
            aws_region='sa-east-1', aws_connection_id=1, migration_project_id=1))
        session.flush()
        session.add_all([main.Wave(id=identity, source_id=1, name=f'Cost wave {identity}',
            max_bytes=10**13, restore_days=3+identity, restore_tier='BULK' if identity == 1 else 'STANDARD')
            for identity in (1, 2, 3)])
        session.flush()
        for identity, (tier, marker, wave) in enumerate([
            ('STANDARD', None, 1), ('GLACIER', None, 1), ('DEEP_ARCHIVE', None, 1),
            ('INTELLIGENT_TIERING', 'archive-access', 2), ('GLACIER', None, 2),
            ('STANDARD', None, None), ('GLACIER', None, None), ('GLACIER', None, 2)], 1):
            session.add(main.ObjectRecord(id=identity, source_id=1, wave_id=wave, object_key=f'object-{identity}',
                size_bytes=0 if identity == 8 else 64*1024**2+identity, storage_class=tier, archive_status=marker,
                state='RESTORED' if tier != 'STANDARD' else 'DISCOVERED', is_current_revision=identity != 5,
                restored_at=AT-timedelta(hours=identity, microseconds=identity) if tier != 'STANDARD' else None,
                restore_requested_at=AT-timedelta(hours=identity+1) if identity == 3 else None,
                transferred_at=AT-timedelta(minutes=3) if identity == 2 else None,
                restore_expires_at=AT+timedelta(days=2) if identity == 3 else None))
        session.add(main.GlobalAwsPricing(aws_region='sa-east-1', currency='USD',
            rates_json='{"aws_batch_job_usd":0.25,"aws_s3_get_usd_per_1000":0.0004}', fetched_at=AT))
        session.commit()
    rm.start_bootstrap(engine)
    settle(engine)
    ready(engine, 40)
    yield engine
    if request.param == 'sqlite':
        engine.dispose()


def test_hints_never_scan_and_legacy_costs_stream_columns(cost_model):
    statements = []
    def capture(_conn, _cur, sql, _params, ctx, _many):
        if 'from objects' in sql.lower():
            statements.append((sql.lower(), ctx.execution_options.get('yield_per')))

    with Session(cost_model) as session:
        event.listen(session.connection(), 'before_cursor_execute', capture)
        for hint in (main.get_wave_cost_estimate(1, session, persisted_only=True, managed_read=True),
                     main.get_source_cost_estimate(1, session, summary_only=True, persisted_only=True, managed_read=True)):
            assert hint == {'summary_available': False}
        assert not statements
        assert 'totals' in main.get_source_cost_estimate(1, session)
        assert all('objects.object_key' not in sql for sql, _ in statements)
        assert [size for sql, size in statements if 'objects.archive_status' in sql] == [512]*3


@pytest.mark.parametrize('configured', [False, True])
def test_wave_source_and_project_monetary_output_matches_reference_without_inventory_queries(cost_model, configured):
    if configured:
        with Session(cost_model) as session:
            session.add(main.CostPricing(aws_connection_id=1, currency='BRL', reference='Test contract',
                include_oci_costs=True, expected_restore_poll_cycles=6,
                **{field: .002 for field in main.PRICING_RATE_FIELDS}))
            session.commit()
    with Session(cost_model) as session, panels.at_time(AT):
        expected = [main.wave_cost_estimate(session, session.get(main.Wave, identity)) for identity in (1, 2, 3)]
        expected_source = main.get_source_cost_estimate(1, session)
        expected_project = main.migration_project_metrics(session, session.get(main.MigrationProject, 1), include_costs=True)
    statements = []
    def capture(_c, _cu, sql, *_args):
        statements.append(sql.lower())
    event.listen(cost_model, 'before_cursor_execute', capture)
    try:
        with cost_model.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view, panels.at_time(AT):
            actual = [main.wave_cost_estimate(view.session, view.session.get(main.Wave, identity)) for identity in (1, 2, 3)]
            actual_source = main.get_source_cost_estimate(1, view.session)
            actual_project = main.migration_project_metrics(view.session, view.session.get(main.MigrationProject, 1), include_costs=True)
            assert not view.session.new and not view.session.dirty and not view.session.deleted
    finally:
        event.remove(cost_model, 'before_cursor_execute', capture)
    assert jsonable_encoder(actual) == jsonable_encoder(expected)
    assert jsonable_encoder(actual_source) == jsonable_encoder(expected_source)
    assert jsonable_encoder(actual_project) == jsonable_encoder(expected_project)
    assert actual_source['unassigned_objects'] == 2
    assert actual[1]['quantities']['objects'] == 3  # Includes an older revision and a zero-byte restore.
    assert actual[2]['quantities']['objects'] == 0  # Known empty wave, not incomplete baseline.
    assert not any('from objects' in sql or 'join objects' in sql or 'from transfer_queue_items' in sql or
        sql.lstrip().startswith(('insert ', 'update ', 'delete ')) for sql in statements)


def test_missing_or_incompatible_quantities_never_fall_back_in_builder(cost_model):
    with cost_model.begin() as connection:
        connection.execute(text('UPDATE runtime_settings SET multipart_part_size_mib=16 WHERE id=1'))
    statements = []
    def capture(_c, _cu, sql, *_args):
        statements.append(sql.lower())
    event.listen(cost_model, 'before_cursor_execute', capture)
    try:
        with cost_model.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view, panels.at_time(AT):
            with pytest.raises(rm.ProjectionUnavailable):
                main.wave_cost_estimate(view.session, view.session.get(main.Wave, 1))
    finally:
        event.remove(cost_model, 'before_cursor_execute', capture)
    assert not any('from objects' in sql or sql.lstrip().startswith(('insert ', 'update ', 'delete ')) for sql in statements)


def test_price_change_reuses_exact_quantities_without_rebuilding_cost_generation(cost_model):
    with cost_model.connect() as connection:
        head = dict(rm.cost_units.head(connection, rm.state(connection)['tenant_id']))
    with cost_model.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view, panels.at_time(AT):
        before = main.wave_cost_estimate(view.session, view.session.get(main.Wave, 1))
    with Session(cost_model) as session:
        session.add(main.CostPricing(aws_connection_id=1, aws_batch_job_usd=10))
        session.commit()
    with cost_model.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view, panels.at_time(AT):
        after = main.wave_cost_estimate(view.session, view.session.get(main.Wave, 1))
        assert dict(rm.cost_units.head(connection, rm.state(connection)['tenant_id'])) == head
    assert before['quantities'] == after['quantities']
    assert before['totals']['one_time'] != after['totals']['one_time']


def test_builder_cost_scope_cannot_read_another_physical_namespace(cost_model):
    with cost_model.begin() as connection, panels.building(connection, 'not-the-active-namespace') as view:
        with pytest.raises(rm.ProjectionUnavailable, match='Namespace'):
            view.cost_quantities('wave', 1)


def test_one_publication_freezes_shared_prices_but_next_publication_sees_new_inputs(cost_model, monkeypatch):
    original = main.pricing_for_read
    calls = []
    def changing_price(session, identity):
        pricing = original(session, identity)
        assert pricing.id is None  # Transient defaults only; never mutate a saved contract.
        calls.append(identity)
        pricing.aws_batch_job_usd = len(calls)
        return pricing
    monkeypatch.setattr(main, 'pricing_for_read', changing_price)
    def batch_price(result):
        return next(row['rate'] for row in result['components'] if row['key'] == 'batch_job')
    with cost_model.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view, panels.at_time(AT):
        first = main.wave_cost_estimate(view.session, view.session.get(main.Wave, 1))
        second = main.wave_cost_estimate(view.session, view.session.get(main.Wave, 2))
        assert batch_price(first) == batch_price(second) == 1
        assert calls == [1]
    with cost_model.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view, panels.at_time(AT):
        later = main.wave_cost_estimate(view.session, view.session.get(main.Wave, 1))
        assert batch_price(later) == 2 and calls == [1, 1]


@pytest.mark.parametrize('cost_model', ['postgres'], indirect=True)
def test_read_committed_parameter_change_after_quantity_configuration_cannot_mislabel_multipart_units(cost_model):
    with cost_model.begin() as connection:
        # The consolidator may have selected its configuration before an
        # operator commits new settings. The serializer must refuse the mix.
        assert rm.cost_units.configuration(connection) == 64
        with Session(cost_model) as producer:
            settings = producer.get(main.RuntimeSettings, 1)
            settings.multipart_part_size_mib = 16
            producer.commit()
        with panels.building(connection, rm.state(connection)['tenant_id']) as view, panels.at_time(AT):
            with pytest.raises(rm.ProjectionUnavailable, match='Parâmetros'):
                main.wave_cost_estimate(view.session, view.session.get(main.Wave, 1))
