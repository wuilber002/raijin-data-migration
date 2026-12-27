from datetime import timedelta
from types import SimpleNamespace as Row

import pytest

from app.express_import_plan import plan, TB, PAGE
from test_express_admission import observation, AT


def size(*sizes, classes=(), budget=None, accepted=None, scope='original', now=AT):
    objects=[Row(id=i, size_bytes=n, storage_class=classes[i] if classes else 'DEEP_ARCHIVE')
             for i,n in enumerate(sizes)]
    run=Row(id=1, target_transfer_seconds=64800, target_max_bytes=4*TB, max_objects=500, restore_days=3)
    settings=Row(multipart_part_size_mib=1024, max_throughput_mbps=10000)
    return plan(objects, settings, run, budget if budget is not None else observation(), now,
                scope=scope, accepted=accepted)


def test_scope_is_not_wave_and_mixed_tiers_share_one_ceiling():
    assert size(TB-1, 1, 1).size==TB
    assert size(TB-1, 2).size==TB-1
    assert size(TB, 1, classes=['STANDARD', 'DEEP_ARCHIVE']).size==TB
    assert size(TB, 1, classes=['STANDARD', 'STANDARD']).size==TB+1
    assert len(size(*([10]*50)).seconds)==PAGE


def test_risk_acceptance_is_bound_to_single_file_and_cannot_buy_capacity():
    risk=size(TB+1).risk_scope
    assert risk and size(TB+1, 10, accepted=risk).size==TB+1
    assert size(TB+1, scope='changed', accepted=risk).reason=='RISK_APPROVAL_REQUIRED'
    assert size(TB+2, accepted=risk).reason=='RISK_APPROVAL_REQUIRED'
    assert size(TB+1, accepted=risk, now=AT+timedelta(minutes=1)).reason=='STALE_BUDGET'
    assert size(10*TB).reason=='COPY_TARGET_EXCEEDED'


@pytest.mark.parametrize('budget', [{}, observation([(AT+timedelta(hours=1), TB)]),
                                    dict(observation(), healthy_samples=1)])
def test_no_release_without_capacity(budget):
    assert not size(10, budget=budget).seconds
