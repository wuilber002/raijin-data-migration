"""Cost quantities preserve existing formulas without prices or I/O."""

from collections import defaultdict
from datetime import datetime, timedelta, timezone
import json
import math
import random
from types import SimpleNamespace

import pytest
from sqlalchemy import select, text

from app import cost_quantities as quantities, main, console_read_models as rm
from test_console_read_models_integration import fixture
from test_console_read_models_postgres import postgres
from test_console_read_models import settle

AT = datetime(2026, 12, 3, 0, 0, 0, 123456, tzinfo=timezone.utc)


def record(**values):
    return SimpleNamespace(**(dict(size_bytes=1000, storage_class='STANDARD', archive_status=None,
        restored_at=None, transferred_at=None, restore_expires_at=None) | values))


def legacy_reference(objects, part_mib, at, requires_restore):
    # Independent copy of the pre-refactor quantity formulas, not a call back
    # into the new kernel. Prices/component assembly deliberately remain shared.
    archives = [obj for obj in objects if requires_restore(obj)]
    stats = dict(objects=len(objects), bytes=sum(int(obj.size_bytes or 0) for obj in objects),
        archive_objects=len(archives), glacier_bytes=sum(obj.size_bytes for obj in archives if (obj.storage_class or '').upper() == 'GLACIER'),
        deep_archive_bytes=sum(obj.size_bytes for obj in archives if (obj.storage_class or '').upper() == 'DEEP_ARCHIVE'),
        unpriced_archive_bytes=sum(obj.size_bytes for obj in archives if (obj.storage_class or '').upper() not in {'GLACIER', 'DEEP_ARCHIVE'}),
        observed_objects=0, in_progress_objects=0, oci_write_operations=0)
    part = max(16*1024**2, int(part_mib)*1024**2)
    for obj in objects:
        effective = max(part, math.ceil(int(obj.size_bytes or 0)/10000))
        stats['oci_write_operations'] += 1 if obj.size_bytes <= 16*1024**2 else math.ceil(obj.size_bytes/effective)+2
    months = 0.0
    for obj in archives:
        if obj.restored_at is None:
            continue
        start = obj.restored_at.replace(tzinfo=obj.restored_at.tzinfo or timezone.utc)
        end = obj.transferred_at or obj.restore_expires_at or at
        end = end.replace(tzinfo=end.tzinfo or timezone.utc)
        stats['observed_objects'] += 1
        stats['in_progress_objects'] += obj.transferred_at is None and obj.restore_expires_at is None
        months += int(obj.size_bytes or 0)/1024**3*max(0.0, (end-start).total_seconds())/(30*24*3600)
    return stats, months


@pytest.mark.parametrize('part_mib', [1, 16, 17, 64, 512, 1024])
def test_randomized_quantities_match_independent_legacy_reference(part_mib):
    rng = random.Random(437)
    objects = []
    classes = [('STANDARD', None), ('GLACIER', None), ('DEEP_ARCHIVE', None),
        ('INTELLIGENT_TIERING', 'archive-access'), ('INTELLIGENT_TIERING', None),
        ('INTELLIGENT_TIERING_DEEP_ARCHIVE_ACCESS', None)]
    for _ in range(200):
        tier, archive = rng.choice(classes)
        restored = AT-timedelta(seconds=rng.randint(-300, 200000), microseconds=rng.randint(0, 999999))
        objects.append(record(size_bytes=rng.choice([0, 1, 16*1024**2, 16*1024**2+1, rng.randint(1, 2**43)]),
            storage_class=tier, archive_status=archive, restored_at=rng.choice([None, restored]),
            transferred_at=rng.choice([None, AT-timedelta(seconds=50)]),
            restore_expires_at=rng.choice([None, AT+timedelta(days=2)])))
    actual, observed = quantities.from_objects(objects, part_mib, AT, main.object_requires_restore)
    expected, legacy_observed = legacy_reference(objects, part_mib, AT, main.object_requires_restore)
    assert {name: actual.get(name, 0) for name in expected} == expected
    assert observed == pytest.approx(legacy_observed, rel=1e-12, abs=1e-15)


def test_exact_bytes_and_multipart_boundaries_do_not_use_float_counters():
    assert quantities.write_operations(0, 64) == 1
    assert quantities.write_operations(16*quantities.MIB, 64) == 1
    assert quantities.write_operations(16*quantities.MIB+1, 64) == 3
    assert quantities.write_operations(64*quantities.MIB+1, 64) == 4
    value = quantities.contribution(size_bytes=2**60+123, storage_class='STANDARD', requires_restore=False,
        multipart_part_mib=16, at=AT)
    assert value.metrics['bytes'] == 2**60+123
    assert type(value.metrics['oci_write_operations']) is int and value.metrics['oci_write_operations'] <= 10002
    with pytest.raises(ValueError):
        quantities.write_operations(-1, 64)


def test_timestamp_conversion_preserves_microseconds_utc_and_epoch_zero():
    assert quantities.micros(quantities.EPOCH) == 0
    assert quantities.micros(datetime(1970, 1, 1, 0, 0, 0, 123456)) == 123456
    assert quantities.micros('1970-01-01T03:00:00.123456+03:00') == 123456
    assert quantities.micros(quantities.EPOCH-timedelta(microseconds=1)) == -1
    assert quantities.micros(None) is None


def test_legacy_timing_hint_preserves_exact_dates_without_changing_operational_restore_facts():
    row = dict(source_id=1, wave_id=1, size_bytes=1, state='RESTORED', storage_class='GLACIER',
        restored_at=AT, restore_requested_at=None, transferred_at=AT+timedelta(microseconds=123),
        restore_expires_at=AT+timedelta(days=2), object_key='must-not-enter-hint', credentials='must-not-enter-hint')
    for field in rm.OBJECT_FIELDS:
        row.setdefault(field, None)
    encoded = rm._encode_payload('objects', row)
    assert 'fact_restored_at' not in encoded and 'fact_expires_at' not in encoded
    assert encoded['cost_timing_version'] == 1
    timing = quantities.timing_from_payload(encoded)
    assert timing == dict(restored_at=AT, transferred_at=AT+timedelta(microseconds=123), expires_at=AT+timedelta(days=2))
    hint = quantities.encode_legacy_timing(row)
    assert set(hint) == {'cost_timing_version', 'cost_restored_at', 'cost_expires_at'}
    assert 'must-not-enter' not in repr(hint)


def test_ordinary_requested_restore_reuses_existing_iso_facts_without_duplicate_timing_fields():
    row = dict(restored_at=AT, transferred_at=None, restore_requested_at=AT-timedelta(hours=1), restore_expires_at=None)
    assert quantities.encode_legacy_timing(row) == {}
    timing = quantities.timing_from_payload(dict(r=1, x=None, fact_restored_at=AT.isoformat()))
    assert timing == dict(restored_at=AT, transferred_at=None, expires_at=None)
    assert quantities.encode_legacy_timing({'restored_at': AT}) == {}  # Missing column is not known-null evidence.
    assert quantities.encode_legacy_timing(dict(row, restore_requested_at=None,
        restore_expires_at='malformed legacy timestamp')) == {}


def test_missing_exact_legacy_dates_require_upgrade_and_epoch_zero_is_not_missing():
    with pytest.raises(quantities.CostTimingUpgradePending):
        quantities.timing_from_payload(dict(r=0, x=None))
    with pytest.raises(quantities.CostTimingUpgradePending):
        quantities.timing_from_payload(dict(r=0, x=0, fact_restored_at=quantities.EPOCH.isoformat()))
    valid = quantities.timing_from_payload(dict(r=0, x=0, fact_restored_at=quantities.EPOCH.isoformat(),
        fact_completed_at=quantities.EPOCH.isoformat()))
    assert valid['restored_at'] == valid['transferred_at'] == quantities.EPOCH


def test_postgres_capture_keeps_exact_unrequested_restore_dates_only_for_cost(postgres):
    with postgres.begin() as connection:
        connection.execute(text('ALTER TABLE objects ADD COLUMN restore_expires_at TIMESTAMPTZ'))
        connection.execute(text("INSERT INTO objects(id,source_id,wave_id,size_bytes,state,is_current_revision,"
            "storage_class,restored_at,transferred_at,restore_expires_at) "
            "VALUES(1,1,10,1000,'RESTORED',true,'GLACIER',:restored,:copied,:expiry)"),
            {'restored': AT, 'copied': AT+timedelta(microseconds=123), 'expiry': AT+timedelta(days=2)})
    rm.start_bootstrap(postgres)
    settle(postgres)
    with postgres.connect() as connection:
        payload = json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(
            rm.ledger.c.tenant_id == rm.state(connection)['tenant_id'], rm.ledger.c.entity_type == 'objects',
            rm.ledger.c.entity_id == 1)))
    assert 'fact_restored_at' not in payload and 'fact_expires_at' not in payload
    assert quantities.timing_from_payload(payload) == dict(restored_at=AT,
        transferred_at=AT+timedelta(microseconds=123), expires_at=AT+timedelta(days=2))


def test_future_expiry_preserves_legacy_precedence_and_negative_intervals_are_clamped_per_object():
    objects = [record(storage_class='GLACIER', restored_at=AT, restore_expires_at=AT+timedelta(days=2)),
        record(storage_class='GLACIER', restored_at=AT, transferred_at=AT-timedelta(days=2))]
    stats, observed = quantities.from_objects(objects, 64, AT, main.object_requires_restore)
    assert stats['observed_objects'] == 2
    assert stats.get('in_progress_objects', 0) == 0
    assert observed == pytest.approx(1000/quantities.GIB*2/30)


def test_future_open_start_and_clock_rollback_require_explicit_reconciliation():
    start = AT+timedelta(seconds=10)
    values = dict(size_bytes=1000, storage_class='GLACIER', requires_restore=True,
        multipart_part_mib=64, restored_at=start)
    future = quantities.contribution(**values, at=AT)
    assert future.open_start_us == quantities.micros(start) and not future.active_open
    assert quantities.observed_byte_us(future.metrics, AT) == 0
    active = quantities.contribution(**values, at=AT+timedelta(seconds=20))
    assert active.active_open
    assert quantities.observed_byte_us(active.metrics, AT+timedelta(seconds=20),
        newest_active_start_us=active.open_start_us) == 1000*10*1000000
    with pytest.raises(quantities.CostClockPending):
        quantities.observed_byte_us(active.metrics, AT, newest_active_start_us=active.open_start_us)
    with pytest.raises(quantities.CostClockPending):
        quantities.observed_byte_us(active.metrics, AT+timedelta(seconds=20))
    previous = quantities.contribution(**values, at=AT+timedelta(seconds=20), active_open=False)
    assert not previous.active_open  # Subtract by persisted state, not today's clock.


@pytest.mark.parametrize('metrics,error', [
    ({'observed_closed_byte_us': -1}, quantities.CostClockPending),
    ({'observed_open_bytes': -1}, quantities.CostClockPending),
    ({'observed_open_byte_start_us': 1}, quantities.CostClockPending),
    ({'observed_closed_byte_us': 1000.0}, ValueError),
])
def test_invalid_derived_coefficients_are_not_coerced_or_hidden(metrics, error):
    with pytest.raises(error):
        quantities.observed_byte_us(metrics, AT)


def test_open_to_closed_replacement_is_additive_and_does_not_retain_live_coefficients():
    values = dict(size_bytes=1000, storage_class='DEEP_ARCHIVE', requires_restore=True,
        multipart_part_mib=64, restored_at=AT-timedelta(seconds=20), at=AT)
    before = quantities.contribution(**values)
    after = quantities.contribution(**values, transferred_at=AT-timedelta(seconds=10))
    cells = defaultdict(int, before.metrics)
    for name in before.metrics.keys() | after.metrics.keys():
        cells[name] += after.metrics.get(name, 0)-before.metrics.get(name, 0)
    assert cells['observed_open_bytes'] == 0
    assert quantities.observed_byte_us(cells, AT) == 1000*10*1000000


def test_existing_wave_estimator_output_matches_old_formulas_with_configured_prices(fixture, monkeypatch):
    db, factory, _project, source_id = fixture
    with factory() as session:
        source = session.get(main.Source, source_id)
        connection = main.AwsConnection(label='Cost fixture', secret_ocid='not-used', aws_account_id='123456789012',
            default_region=source.aws_region, control_bucket='test')
        session.add(connection); session.flush()
        source.aws_connection_id = connection.id
        session.add(main.CostPricing(aws_connection_id=connection.id, include_oci_costs=True,
            aws_batch_job_usd=.25, aws_batch_object_usd_per_1000=.001, aws_s3_put_list_usd_per_1000=.005,
            aws_s3_get_usd_per_1000=.0004, aws_glacier_bulk_retrieval_usd_per_gib=.003,
            aws_restore_temp_standard_usd_per_gib_month=.023, aws_transfer_out_usd_per_gib=.09,
            oci_put_usd_per_10000=.01, oci_get_usd_per_10000=.004, oci_storage_usd_per_gib_month=.02))
        wave = main.Wave(source_id=source_id, name='cost-wave', max_bytes=10**12, restore_days=3, restore_tier='BULK')
        session.add(wave); session.flush()
        for obj in session.scalars(select(main.ObjectRecord).where(main.ObjectRecord.source_id == source_id)):
            obj.wave_id = wave.id
        session.add(main.ObjectRecord(source_id=source_id, wave_id=wave.id, object_key='restored',
            size_bytes=64*1024**2+1, storage_class='GLACIER', restored_at=AT-timedelta(hours=2, microseconds=54321),
            transferred_at=AT-timedelta(hours=1), restore_expires_at=AT+timedelta(days=3)))
        session.commit()
        monkeypatch.setattr(main, 'utcnow', lambda: AT)
        actual = main.wave_cost_estimate(session, wave)
        # Only the legacy oracle requires a sized, replayable collection.
        monkeypatch.setattr(quantities, 'from_objects',
                            lambda rows, *args: legacy_reference(list(rows), *args))
        expected = main.wave_cost_estimate(session, wave)
        assert actual == expected
        assert actual['quantities']['objects'] == 4
        assert actual['observed_temporary_restore']['objects'] == 1
        assert not session.new and not session.dirty
