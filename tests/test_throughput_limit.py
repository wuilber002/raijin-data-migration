"""Unlimited network policy, independent from the persisted-read-model work."""

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re

import pytest
from pydantic import ValidationError
from app import main, real_worker as worker
from app.throughput import capped_mbps, planning_mbps, minimum_transfer_seconds
from test_restored_transfer_priority import session


def settings_payload(limit):
    return dict(max_throughput_mbps=limit, multipart_part_size_mib=64,
                default_wave_size_bytes=1024, default_restore_days=7,
                default_restore_tier='BULK', task_lease_seconds=300)


@pytest.mark.parametrize('limit', [0, 100, 101, 1200, 1500, 10000, 1000000])
def test_settings_accept_unlimited_and_no_arbitrary_upper_ceiling(session, limit):
    payload = main.RuntimeSettingsUpdate(**settings_payload(limit))
    assert main.update_settings(payload, session)['max_throughput_mbps'] == limit
    session.expire_all()
    assert session.get(main.RuntimeSettings, 1).max_throughput_mbps == limit
    schema = main.RuntimeSettingsUpdate.model_json_schema()['properties']['max_throughput_mbps']
    assert 'maximum' not in schema


@pytest.mark.parametrize('limit', [-1, 1, 50, 99, 100.5, float('inf'), float('nan')])
def test_settings_reject_gap_negatives_fractional_and_nonfinite_values(limit):
    with pytest.raises(ValidationError):
        main.RuntimeSettingsUpdate(**settings_payload(limit))


def test_unlimited_allocation_reaches_reader_as_zero_not_one_byte_per_second():
    plan = worker.ContinuousBandwidthPlan(0, 90)
    for identity, priority in [(1, 99), (2, 10), (3, 95)]:
        plan.register(identity, priority)
    assert [plan.rate_for(identity) for identity in (1, 2, 3)] == [0, 0, 0]
    assert worker._continuous_new_stream_rate(0, 5, [0, 0], 3) == 0
    limited = worker.ContinuousBandwidthPlan(1500 * 125000, 90)
    for identity in (1, 2, 3):
        limited.register(identity, 10)
    assert sum(limited.rate_for(identity) for identity in (1, 2, 3)) == 1500 * 125000
    assert capped_mbps(5000, 0) == 5000
    assert capped_mbps(5000, 1500) == 1500
    assert planning_mbps(0, 5000) == 5000
    assert planning_mbps(0) == 1100  # Forecast only, never the reader's pace.


def test_unlimited_controller_still_requires_measured_serial_growth_and_host_ceiling():
    now = datetime.now(timezone.utc)
    controller = worker.LaneConcurrencyController(5, 5, 0)
    for _ in range(worker.LANE_CONCURRENCY_STABLE_SAMPLES):
        target, _ = controller.desired_workers(50, active_workers=5, observed_mbps=3000,
                                                effective_cap=8, now=now)
    assert target == 6  # Not 1 Mbps saturation, not all 50 workers at once.
    for _ in range(worker.LANE_EXPERIMENT_VALIDATION_SAMPLES):
        target, reason = controller.desired_workers(50, active_workers=6, observed_mbps=3100,
            effective_cap=8, now=now + timedelta(seconds=worker.LANE_EXPERIMENT_SETTLE_SECONDS + 1))
    assert target == 6 and 'accepted' in reason
    assert controller.approved_target == 6
    assert controller.decision_ceiling_mbps == 0
    assert controller.desired_workers(50, active_workers=6, observed_mbps=3100,
                                      effective_cap=5, now=now)[0] == 5


def test_unlimited_controller_rejects_growth_without_gain_and_preserves_backoff():
    now = datetime.now(timezone.utc)
    controller = worker.LaneConcurrencyController(5, 5, 0)
    for _ in range(worker.LANE_CONCURRENCY_STABLE_SAMPLES):
        controller.desired_workers(50, active_workers=5, observed_mbps=3000, now=now)
    for _ in range(worker.LANE_EXPERIMENT_VALIDATION_SAMPLES):
        target, reason = controller.desired_workers(50, active_workers=6, observed_mbps=3000,
            now=now + timedelta(seconds=worker.LANE_EXPERIMENT_SETTLE_SECONDS + 1))
    assert target == 5 and 'rejected' in reason
    assert controller._growth_blocked
    assert worker._continuous_operational_ceiling_mbps(None, 0, now=now) == (0, 0)


def test_unlimited_forecasts_use_measurements_without_clipping_or_dividing_by_zero(session):
    now = datetime.now(timezone.utc)
    source = main.Source(name='unlimited', s3_bucket='source', aws_region='us-east-1',
                         destination_bucket='destination')
    session.add_all([source, main.RuntimeSettings(id=1, max_throughput_mbps=0)])
    session.flush()
    wave = main.Wave(source_id=source.id, name='test', max_bytes=1024,
                     restore_days=7, restore_tier='BULK', status='TRANSFERRING')
    session.add(wave)
    session.flush()
    obj = main.ObjectRecord(source_id=source.id, wave_id=wave.id, object_key='test',
        size_bytes=1_000_000_000, state=main.ObjectState.TRANSFERRING,
        transfer_rate_mbps=3000, transfer_progress_at=now,
        restore_expires_at=now + timedelta(days=1))
    session.add(obj)
    session.flush()
    session.add(main.TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id,
                                       size_bytes=obj.size_bytes, state=main.TransferQueueState.LEASED))
    session.commit()
    profile = main.continuous_lane_capacity_profile(session, source.id, 0)
    assert profile['effective_mbps'] == 3000
    forecast = main.global_continuous_lane_forecast(session, now=now)
    assert forecast['rate_mbps'] == 3000
    assert forecast['waves'][0]['predicted_remaining_seconds'] == 2
    operations = main.operations_overview(session=session)
    assert operations['activity']['transfer_live_mbps'] >= 3000
    assert operations['activity']['transfer_limit_mbps'] == 0
    session.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=5000,
                                           active_workers=5))
    session.commit()
    assert main.hierarchical_lane_capacity_profile(session, source.id, 0)['effective_mbps'] == 5000
    wave.status = 'COMPLETED'
    session.commit()
    assert main.deep_audit_preview(wave.id, session)['minimum_seconds'] is None
    assert main.source_deep_audit_preview(source.id, session)['minimum_seconds'] is None
    main.capture_source_completion_estimate(session, source)
    frozen = json.loads(source.completion_estimate_json)
    assert frozen['link_mbps'] == 0
    assert frozen['planning_basis'] == 'UNCAPPED_COLD_START_ESTIMATE'
    # Changing today's setting cannot rewrite the original unlimited contract.
    session.get(main.RuntimeSettings, 1).max_throughput_mbps = 1500
    session.commit()
    assert main.source_throughput_samples(source.id, buckets=24, session=session)['limit_mbps'] == 0


def test_no_theoretical_audit_minimum_without_limit():
    assert minimum_transfer_seconds(1_000_000_000, 0) is None
    assert minimum_transfer_seconds(1_000_000_000, 1000) == 8
    assert minimum_transfer_seconds(0, 0) == 0
    settings = main.RuntimeSettings(max_throughput_mbps=0)
    assert main.predicted_continuous_lane_seconds(1100 * 125000, 0, settings, {}) == 31


def test_unlimited_controller_restart_keeps_no_ceiling_and_durable_guards(session):
    controller = worker.LaneConcurrencyController(5, 5, 0)
    state = main.RuntimeLaneControlState(id=1)
    session.add(state)
    session.flush()
    controller.persist(state, active_workers=5, effective_cap=8, observed_mbps=3000,
                       sample_is_new=True, capacity_reason='host guard', reason='no configured cap')
    session.commit()
    session.expire_all()
    restarted = worker.LaneConcurrencyController(5, 5, 0)
    restarted.restore(session.get(main.RuntimeLaneControlState, 1))
    assert restarted.decision_ceiling_mbps == 0
    assert restarted.target == 5


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in isolated Chromium test')
def test_real_settings_field_has_no_max_and_rejects_only_invalid_values():
    from playwright.sync_api import sync_playwright
    html = Path('app/static/index.html').read_text()
    label = re.search(r'<label[^>]*>[^\n]*id="set-throughput"[^\n]*</label>', html).group()
    validator = next(line for line in html.splitlines() if line.startswith('function validateThroughputLimit('))
    audit = html[html.index('function auditMinimumTime('):html.index('function deepAuditError(')]
    guard = html[html.index('  // Validate every save entry point,'):].split('</script>', 1)[0]
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<form>' + label + '</form>')
        page.evaluate(r"""catalog=>{
          window.t=(key,values={})=>(catalog[key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
        }""",json.loads(Path('app/static/locales/pt-BR.json').read_text()))
        page.add_script_tag(content="window.$=s=>document.querySelector(s);window.fmt=String;window.duration=String;" + validator + audit)
        page.evaluate("window.saved=[];window.saveSettings=async()=>saved.push($('#set-throughput').value);window.loadSettings=async()=>{}")
        page.add_script_tag(content=guard)
        field = page.locator('#set-throughput')
        assert field.get_attribute('max') is None
        for value in ['0', '100', '1500', '1000000']:
            field.fill(value)
            assert field.evaluate('(element)=>element.checkValidity()')
            page.evaluate('saveSettings()')
        for value in ['', '-1', '1', '99', '100.5']:
            field.fill(value)
            assert not field.evaluate('(element)=>element.checkValidity()')
            page.evaluate('saveSettings()')
        assert page.evaluate('saved') == ['0', '100', '1500', '1000000']
        assert 'Sem limite' in page.evaluate('auditMinimumTime({throughput_mbps:0,minimum_seconds:null})')
        assert '8' in page.evaluate('auditMinimumTime({throughput_mbps:1000,minimum_seconds:8})')
        browser.close()
