"""Private price signatures, transactional capture and metadata-only upgrade."""

from datetime import datetime, timezone
import json
import re

import pytest
from sqlalchemy import delete, event, select, text, update
from sqlalchemy.orm import Session

from app import console_cost_inputs as inputs, console_read_models as rm, console_read_panels as panels, main
from test_console_cost_adapter import cost_model, AT
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models import settle


def test_rate_whitelist_matches_authoritative_public_contract():
    assert inputs.RATES == main.PRICING_RATE_FIELDS
    assert not {'diagnostic_export_par_url', 'secret_ocid', 'password', 'secret_access_key'} & set().union(*map(set, inputs.FIELDS.values()))


def test_financial_signature_ignores_operational_progress_and_never_serializes_extra_settings():
    row = dict(cost_estimation_enabled=True, multipart_part_size_mib=64, preserve_s3_tags=True,
        cost_include_aws_transfer_out=True, diagnostic_export_par_url='sensitive-test-par',
        continuous_transfer_drain_requested=True, pages_completed=1)
    before = inputs.signature('runtime_settings', row)
    assert before and before == inputs.signature('runtime_settings', dict(row,
        continuous_transfer_drain_requested=False, pages_completed=999, diagnostic_export_par_url='different-secret'))
    assert before != inputs.signature('runtime_settings', dict(row, multipart_part_size_mib=16))
    assert inputs.signature('runtime_settings', dict(row, preserve_s3_tags=1)) == before
    assert 'sensitive' not in json.dumps(inputs.encode('runtime_settings', row))
    assert inputs.signature('runtime_settings', {'cost_estimation_enabled': True}) is None
    assert inputs.signature('waves', dict(source_id=1, restore_tier='BULK', restore_days=3, status='RESTORING')) == inputs.signature(
        'waves', dict(source_id=1, restore_tier='BULK', restore_days=3, status='TRANSFERRING'))


@pytest.mark.parametrize('rates', ['malformed', '[]', '{"unknown":1}', '{"aws_batch_job_usd":-1}',
    '{"aws_batch_job_usd":true}', '{"aws_batch_job_usd":NaN}', ' '*65537, '['*1200+'0'+']'*1200])
def test_invalid_or_oversized_price_cache_is_unknown_not_a_retained_payload(rates):
    row = dict(aws_region='sa-east-1', currency='USD', rates_json=rates, source_url=None, fetched_at=None, error=None)
    encoded = inputs.encode('global_aws_pricing', row)
    assert encoded['cost_input_signature'] is None
    assert encoded['cost_region'] == 'sa-east-1' and 'rates_json' not in encoded


def test_public_cache_signature_normalizes_json_order_and_timestamp_timezone():
    row = dict(aws_region='sa-east-1', currency='USD', rates_json='{"aws_batch_job_usd":1,"aws_s3_get_usd_per_1000":2}',
        source_url=None, fetched_at=datetime(2026, 12, 3, tzinfo=timezone.utc), error=None)
    changed = dict(row, rates_json=' {"aws_s3_get_usd_per_1000":2,"aws_batch_job_usd":1} ',
        fetched_at='2026-12-02T21:00:00-03:00')
    assert inputs.signature('global_aws_pricing', row) == inputs.signature('global_aws_pricing', changed)


def test_price_change_is_captured_atomically_and_rollback_does_not_leak_a_version(cost_model):
    with cost_model.connect() as connection:
        current = rm.state(connection)
        raw = connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == 'global_aws_pricing'))
        old = json.loads(raw)['cost_input_signature']
    with cost_model.connect() as producer:
        transaction = producer.begin()
        producer.execute(text("UPDATE global_aws_pricing SET error='private rollback test'"))
        assert producer.execute(select(rm.changes).where(rm.changes.c.entity_type == 'global_aws_pricing')).first()
        transaction.rollback()
    with cost_model.connect() as connection:
        assert connection.execute(select(rm.changes).where(rm.changes.c.entity_type == 'global_aws_pricing')).first() is None
    with cost_model.begin() as connection:
        connection.execute(text("UPDATE global_aws_pricing SET rates_json='{}',error='private committed test'"))
    settle(cost_model)
    with cost_model.connect() as connection:
        raw = connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == 'global_aws_pricing'))
        payload = json.loads(raw)
        assert payload['cost_input_signature'] != old and payload['cost_input_version'] == inputs.VERSION
        assert 'private' not in raw and 'rates_json' not in raw
        assert payload['cost_region'] == 'sa-east-1'


def test_root_price_and_publication_signatures_agree_without_inventory_reads(cost_model):
    with Session(cost_model) as session:
        session.add(main.CostPricing(aws_connection_id=1, reference='sensitive contractual reference', aws_batch_job_usd=1))
        session.commit()
    settle(cost_model)
    statements = []
    def capture(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(cost_model, 'before_cursor_execute', capture)
    try:
        with cost_model.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view:
            wave = view.session.get(main.Wave, 1)
            versions = view.cost_input_versions(wave.source, wave)
            assert len(versions['input_version']) == 64
            for kind, field in (('cost_pricing', 'connection_pricing'), ('global_aws_pricing', 'public_pricing'),
                    ('runtime_settings', 'settings'), ('waves', 'wave'), ('sources', 'source'), ('aws_connections', 'connection')):
                raw = connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id == view.tenant,
                    rm.ledger.c.entity_type == kind, rm.ledger.c.entity_id == 1))
                assert json.loads(raw)['cost_input_signature'] == versions[field]
                assert 'sensitive contractual' not in raw
    finally:
        event.remove(cost_model, 'before_cursor_execute', capture)
    assert not any(' from objects' in sql or ' from transfer_queue_items' in sql or
        sql.lstrip().startswith(('insert ', 'update ', 'delete ')) for sql in statements)


def test_price_only_input_cannot_enqueue_nonfinancial_panels_or_change_quantities(cost_model):
    with cost_model.connect() as connection:
        current = rm.state(connection)
        head = dict(rm.cost_units.head(connection, current['tenant_id']))
        snapshots = list(connection.execute(select(rm.snapshots.c.scope_type, rm.snapshots.c.scope_id, rm.snapshots.c.payload_json)
            .where(rm.snapshots.c.tenant_id == current['tenant_id']).order_by(rm.snapshots.c.scope_type, rm.snapshots.c.scope_id)))
    with Session(cost_model) as session:
        session.add(main.CostPricing(aws_connection_id=1, aws_batch_job_usd=1))
        session.commit()
    statements = []
    def capture(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(cost_model, 'before_cursor_execute', capture)
    try:
        result = rm.consume(cost_model, batch_size=1)
    finally:
        event.remove(cost_model, 'before_cursor_execute', capture)
    assert result['processed'] == 1
    assert not any(re.search(r'\b(?:from|join)\s+(?:sources|objects|transfer_queue_items)\b', sql) for sql in statements)
    with cost_model.connect() as connection:
        assert dict(rm.cost_units.head(connection, current['tenant_id'])) == head
        assert connection.execute(select(rm.facts.panel_jobs)).first() is None
        assert list(connection.execute(select(rm.snapshots.c.scope_type, rm.snapshots.c.scope_id, rm.snapshots.c.payload_json)
            .where(rm.snapshots.c.tenant_id == current['tenant_id']).order_by(rm.snapshots.c.scope_type, rm.snapshots.c.scope_id))) == snapshots


def test_metadata_only_capture_upgrade_keeps_complete_inventory_denominator(cost_model):
    # Reproduce active pre-v40 metadata checkpoints, not a fresh empty database.
    with cost_model.begin() as connection:
        before = dict(rm.state(connection))
        inventory = rm.read_snapshot(connection, 'source', 1)['payload']['totals']
        connection.execute(delete(rm.bootstrap).where(rm.bootstrap.c.entity_type.in_(inputs.KINDS)))
        connection.execute(delete(rm.ledger).where(rm.ledger.c.entity_type.in_(inputs.KINDS)))
    statements = []
    def capture(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(cost_model, 'before_cursor_execute', capture)
    try:
        with cost_model.begin() as connection:
            rm.install(connection, entities=inputs.KINDS)
            assert dict(rm.state(connection)) == before
            pending = set(connection.scalars(select(rm.bootstrap.c.entity_type).where(rm.bootstrap.c.enumerated.is_(False))))
            assert pending == set(inputs.KINDS)
    finally:
        event.remove(cost_model, 'before_cursor_execute', capture)
    assert not any(' from objects' in sql or ' from transfer_queue_items' in sql for sql in statements)
    rm.consume(cost_model, batch_size=1)
    with cost_model.connect() as connection:
        assert rm.state(connection)['baseline_complete']
        assert rm.read_snapshot(connection, 'source', 1)['payload']['totals'] == inventory
    settle(cost_model)


def test_quantity_provider_refuses_noncovered_scope_instead_of_inventing_a_known_zero(cost_model):
    with cost_model.begin() as connection:
        current = rm.state(connection)
        connection.execute(update(rm.scopes.activation).where(rm.scopes.activation.c.tenant_id == current['tenant_id'])
            .values(kind='SOURCE', identity=1))
        connection.execute(rm.scopes.members.insert().values(tenant_id=current['tenant_id'], source_id=1))
    with cost_model.connect() as connection:
        with pytest.raises(rm.ProjectionUnavailable, match='cobertura'):
            rm.cost_units.quantities(connection, rm.state(connection), 'source', 999, AT)


@pytest.mark.parametrize('column', ['rates_json', 'error'])
def test_oversized_public_cache_is_not_fetched_or_retained_as_known_null(cost_model, column):
    with cost_model.begin() as connection:
        connection.execute(text(f'UPDATE global_aws_pricing SET {column}=:bad'), {'bad': 'x'*65537})
    statements = []
    def capture(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(cost_model, 'before_cursor_execute', capture)
    try:
        settle(cost_model)
    finally:
        event.remove(cost_model, 'before_cursor_execute', capture)
    with cost_model.connect() as connection:
        current = rm.state(connection)
        raw = connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == 'global_aws_pricing'))
        assert json.loads(raw)['cost_input_signature'] is None and len(raw) < 1000
        assert current['last_error_code'] is None
    assert any('case when length('+column+')<=65536' in sql and ' as cost_input_truncated' in sql for sql in statements)


def test_upgrade_replays_missing_metadata_versions_but_never_reenumerates_objects(cost_model):
    with cost_model.begin() as connection:
        current = rm.state(connection)
        before = connection.execute(select(rm.facts.checkpoint).where(rm.facts.checkpoint.c.tenant_id == current['tenant_id'],
            rm.facts.checkpoint.c.entity_type == 'objects')).mappings().one()
        for identity, raw in connection.execute(select(rm.ledger.c.entity_id, rm.ledger.c.payload_json).where(
                rm.ledger.c.tenant_id == current['tenant_id'], rm.ledger.c.entity_type == 'sources')):
            payload = json.loads(raw)
            payload.pop('cost_input_version', None); payload.pop('cost_input_signature', None)
            connection.execute(update(rm.ledger).where(rm.ledger.c.tenant_id == current['tenant_id'],
                rm.ledger.c.entity_type == 'sources', rm.ledger.c.entity_id == identity).values(payload_json=rm.dumps(payload)))
        inputs.prepare_upgrade(connection)
        assert dict(connection.execute(select(rm.facts.checkpoint).where(rm.facts.checkpoint.c.tenant_id == current['tenant_id'],
            rm.facts.checkpoint.c.entity_type == 'objects')).mappings().one()) == dict(before)
    touched_kinds = []
    original = rm._payloads
    def capture(connection, work):
        touched_kinds.extend(item['entity_type'] for item in work)
        return original(connection, work)
    from unittest.mock import patch
    with patch.object(rm, '_payloads', capture):
        settle(cost_model)
    assert touched_kinds and set(touched_kinds) <= set(inputs.FIELDS)
    with cost_model.connect() as connection:
        raw = connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == 'sources', rm.ledger.c.entity_id == 1))
        assert json.loads(raw)['cost_input_version'] == inputs.VERSION
        assert json.loads(raw)['cost_input_signature']
