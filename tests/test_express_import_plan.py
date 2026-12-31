from datetime import timedelta
from types import SimpleNamespace as Row

import pytest

from app.express_import_plan import plan, TB, MAX_FILES
from test_express_admission import observation, AT


def size(*sizes, classes=(), budget=None, accepted=None, scope='original', now=AT, trace=None,
         persistent=False):
    objects=[Row(id=i, size_bytes=n, storage_class=classes[i] if classes else 'DEEP_ARCHIVE')
             for i,n in enumerate(sizes)]
    run=Row(id=1, target_transfer_seconds=64800, target_max_bytes=4*TB, max_objects=500000, restore_days=3)
    settings=Row(multipart_part_size_mib=1024, max_throughput_mbps=20000)
    return plan(objects, settings, run, budget if budget is not None else observation(), now,
                scope=scope, accepted=accepted, trace=trace, persistent=persistent)


def test_trace_distinguishes_copy_time_from_admission():
    trace = {}
    size(1, TB-1, classes=['STANDARD','STANDARD'], trace=trace)
    assert trace['stop']=='COPY_TARGET_EXCEEDED' and trace['selected_files']==1
    assert trace['attempted_seconds']>trace['deadline_seconds']==3600
    trace = {}
    size(1, TB-1, classes=['STANDARD','STANDARD'], trace=trace, persistent=True)
    assert trace['deadline_seconds'] == 64800 and trace['before_admission_files'] == 2
    from express_test_window import set_slack
    trace = {}
    size(1,1,1,1,budget=set_slack(observation(),4),trace=trace)
    assert trace['rejection']=='INSUFFICIENT_SLACK'
    assert trace['selected_files']==2 and trace['rejected_files']==3


def test_scope_is_not_wave_and_mixed_tiers_share_one_ceiling():
    assert size(TB-1, 1, 1).size==TB
    assert size(TB-1, 2).size==TB-1
    from app import restore_slack
    samples = [Row(observed_at=AT-timedelta(seconds=i*10), aggregate_mbps=10000) for i in range(3)]
    fast = dict(restore_slack.observe(dict(waves=[], total_remaining_bytes=0, basis='test'), samples, AT,
                                     pending=(), occupied_bytes=0), healthy_samples=2, occupancy=dict(additional_bytes=0))
    assert size(TB, 1, classes=['STANDARD', 'DEEP_ARCHIVE'], budget=fast).size==TB
    assert size(TB, 1, classes=['STANDARD', 'STANDARD'], budget=fast).size==TB
    assert len(size(*([10]*10001)).seconds)==MAX_FILES==10000
    assert size(TB, classes=['STANDARD']).reason=='COPY_TARGET_EXCEEDED'


def test_risk_acceptance_is_bound_to_single_file_and_cannot_buy_capacity():
    risk=size(TB+1).risk_scope
    assert risk and size(TB+1, 10, accepted=risk).size==TB+1
    assert size(TB+1, scope='changed', accepted=risk).reason=='RISK_APPROVAL_REQUIRED'
    assert size(TB+2, accepted=risk).reason=='RISK_APPROVAL_REQUIRED'
    assert size(TB+1, accepted=risk, now=AT+timedelta(minutes=1)).reason=='STALE_BUDGET'
    assert size(10*TB).reason=='COPY_TARGET_EXCEEDED'


def test_tiny_files_consume_deadline_slack_even_when_bytes_are_negligible():
    from express_test_window import set_slack
    budget = set_slack(observation(), 4)
    assert len(size(1, 1, 1, 1, budget=budget).seconds) == 2
    assert size(1, budget=budget, now=AT+timedelta(seconds=2)).reason == 'INSUFFICIENT_SLACK'


def test_largest_safe_prefix_preserves_order():
    budget = observation([(AT + timedelta(hours=2), 100_000_000_000)])
    unit = 100_000_000_000
    assert size(unit, unit, unit, unit, budget=budget).size == 2 * unit


def test_planning_waits_for_observation_of_changed_bandwidth_cap():
    budget = dict(observation(), bandwidth_limit_mbps=0)
    assert size(1, budget=budget).reason == 'BANDWIDTH_LIMIT_CHANGED'


@pytest.mark.parametrize('budget', [{}, observation([(AT+timedelta(hours=1), TB)]),
                                    dict(observation(), healthy_samples=1)])
def test_no_release_without_capacity(budget):
    assert not size(10, budget=budget).seconds
