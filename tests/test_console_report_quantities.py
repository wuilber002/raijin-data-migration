"""The future report writer must retain the exact legacy SQL predicates."""

import json

import pytest
from sqlalchemy import case, func, select, update

from app import main, console_read_models as rm, console_report_quantities as quantities
from app import console_object_statistics as objects
from test_console_cost_adapter import cost_model, AT
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models import settle


def packet(**values):
    return dict(report_v=quantities.VERSION, s=1, w=2, b=2**60+3, k='STANDARD', a=None, **values)


def value(data):
    return quantities.quantities(data, archive_classes=main.ARCHIVE_STORAGE_CLASSES,
        archive_statuses=main.INTELLIGENT_TIERING_ARCHIVE_STATUSES)


@pytest.mark.parametrize('error,expected', [(None, False), ('', True), ('sensitive error text', True)])
def test_hint_preserves_sql_null_distinction_without_retaining_the_error(error, expected):
    hint = quantities.encode_hint(dict(integrity_error=error, integrity_verified_at=None,
        secret_ocid='sensitive field', object_key='sensitive key'))
    assert hint == dict(report_v=1, **({'report_error': True} if expected else {}))
    assert 'sensitive' not in json.dumps(hint)
    assert quantities.encode_hint({'integrity_error': error}) == {}


@pytest.mark.parametrize('tier,archive_status,expected', [
    ('GLACIER', None, True), ('DEEP_ARCHIVE', None, True),
    ('INTELLIGENT_TIERING_ARCHIVE_ACCESS', None, True),
    ('INTELLIGENT_TIERING_DEEP_ARCHIVE_ACCESS', None, True),
    ('INTELLIGENT_TIERING', 'ARCHIVE_ACCESS', True),
    ('INTELLIGENT_TIERING', 'DEEP_ARCHIVE_ACCESS', True),
    ('INTELLIGENT_TIERING', 'archive-access', False),
    ('INTELLIGENT_TIERING', 'archive access', False),
    ('INTELLIGENT_TIERING', None, False), ('glacier', None, False),
    ('GLACIER_IR', None, False), (None, None, False),
])
def test_archive_vector_matches_existing_report_sql_without_normalizing(tier, archive_status, expected):
    data = packet(); data.update(k=tier, a=archive_status)
    result = value(data)
    assert result['archive_objects'] == int(expected)
    assert result['archive_bytes'] == (2**60+3 if expected else 0)


def test_verified_and_failed_are_independent_of_state_revision_and_each_other():
    result = value(packet(fact_verified_at=AT.isoformat(), report_error=True, t='DISCOVERED', c=False))
    assert result['objects'] == 1 and result['bytes'] == 2**60+3
    assert result['integrity_verified_objects'] == result['integrity_failed_objects'] == 1
    data = packet(); data.update(b=None, w=None)
    assert value(data) == dict(quantities.empty(), objects=1)


@pytest.mark.parametrize('version', [None, True, 0, 2, '1'])
def test_unknown_or_malformed_versions_request_replay_not_zero(version):
    data = packet(); data['report_v'] = version
    with pytest.raises(quantities.ReportInputPending):
        value(data)
    data = packet(); del data['a']
    with pytest.raises(quantities.ReportInputPending):
        value(data)


@pytest.mark.parametrize('field,invalid', [('b', -1), ('b', 1.5), ('b', True), ('s', 0), ('s', True),
    ('w', -1), ('w', False), ('report_error', 1)])
def test_invalid_numeric_ownership_or_error_flag_is_not_coerced(field, invalid):
    data = packet(); data[field] = invalid
    with pytest.raises(ValueError):
        value(data)


def test_existing_audit_contract_still_uses_truthy_error_not_report_null_semantics():
    encoded = objects.encode(dict(integrity_error='', integrity_verified_at=None))
    assert encoded['report_error'] is True and 'audit_error' not in encoded
    assert objects.metrics(dict(encoded, b=1)).get('audit_failed_objects', 0) == 0


def test_applied_packets_match_original_sql_for_archive_integrity_and_old_revisions(cost_model):
    with cost_model.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(
            state='DISCOVERED', integrity_verified_at=AT, integrity_error=''))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 2).values(integrity_error='checksum mismatch'))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 3).values(
            state='FAILED', integrity_verified_at=AT, integrity_error='retained failure'))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 5).values(
            integrity_verified_at=AT, is_current_revision=False))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 6).values(storage_class='glacier'))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 8).values(
            storage_class='INTELLIGENT_TIERING', archive_status='ARCHIVE_ACCESS'))
    settle(cost_model)
    with cost_model.connect() as connection:
        expected = tuple(connection.execute(select(
            func.count(main.ObjectRecord.id), func.coalesce(func.sum(main.ObjectRecord.size_bytes), 0),
            func.coalesce(func.sum(case((main.archive_object_filter(), 1), else_=0)), 0),
            func.coalesce(func.sum(case((main.archive_object_filter(), main.ObjectRecord.size_bytes), else_=0)), 0),
            func.coalesce(func.sum(case((main.ObjectRecord.integrity_verified_at.is_not(None), 1), else_=0)), 0),
            func.coalesce(func.sum(case((main.ObjectRecord.integrity_error.is_not(None), 1), else_=0)), 0),
        ).where(main.ObjectRecord.source_id == 1)).one())
        current = rm.state(connection)
        rows = connection.scalars(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == 'objects')).all()
    actual = quantities.empty()
    for raw in rows:
        contribution = value(json.loads(raw))
        for field in actual:
            actual[field] += contribution[field]
    assert tuple(actual[field] for field in quantities.METRICS) == expected
    assert actual['integrity_verified_objects'] == 3
    assert actual['integrity_failed_objects'] == 3  # Includes error == ''.


def test_hint_only_identity_replay_does_not_rebuild_navigation_or_financial_quantities(cost_model):
    def versions(connection):
        return {(scope, identity): version for scope, identity, version in connection.execute(select(
            rm.snapshots.c.scope_type, rm.snapshots.c.scope_id, rm.snapshots.c.version))
            if scope.startswith('ui/') or scope == 'executive'}
    with cost_model.begin() as connection:
        current = rm.state(connection)
        raw = connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == 'objects', rm.ledger.c.entity_id == 1))
        before = json.loads(raw)
        before.pop('report_v'); before.pop('report_error', None)
        connection.execute(update(rm.ledger).where(rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == 'objects', rm.ledger.c.entity_id == 1).values(payload_json=rm.dumps(before)))
        prior_versions = versions(connection)
        prior_cost = dict(rm.cost_units.head(connection, current['tenant_id']))
        rm.enqueue(connection, current, 'objects', 1)
    settle(cost_model)
    with cost_model.connect() as connection:
        assert versions(connection) == prior_versions
        assert rm.cost_units.head(connection, current['tenant_id'])['version'] == prior_cost['version']
        fresh = json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(
            rm.ledger.c.tenant_id == current['tenant_id'], rm.ledger.c.entity_type == 'objects', rm.ledger.c.entity_id == 1)))
        assert fresh['report_v'] == quantities.VERSION
