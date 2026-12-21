import pytest
from app.object_rate import ObjectRate


def window(rate, now, count, size=0, peak=8, ceiling=16):
    for _ in range(count):
        rate.submitted(size, peak)
        rate.completed(size)
    return rate.decide(now, 8, ceiling, True)


def trial():
    rate = ObjectRate()
    assert rate.decide(0, 8, 16, True) == (None, None)
    for now in (20, 40):
        assert window(rate, now, 40) == (8, None)
        assert rate.decide(now, 8, 16, True) == (8, None)
    target, reason = window(rate, 60, 40)
    assert target == 9 and '120.0 objects/min' in reason
    assert rate.approved == 8
    return rate


@pytest.mark.parametrize('count,expected', [(50, 9), (40, 8), (41, 8), (30, 8)])
def test_only_sustained_gain_keeps_one_extra_slot(count, expected):
    rate = trial()
    for now in (80, 100, 120):
        target, reason = window(rate, now, count, size=1024, peak=9)
    assert target == rate.approved == expected
    assert ('approved' if expected == 9 else 'reverted') in reason
    assert window(rate, 140, 60, peak=expected)[0] == expected


def test_pressure_gap_errors_or_mixed_sizes_discard_trial():
    assert trial().decide(61, 8, 16, False)[0] is None
    assert trial().decide(61, 8, 8, True)[0] is None
    assert window(trial(), 120, 60, peak=9)[0] is None
    assert window(trial(), 80, 60, peak=8)[0] is None
    assert window(trial(), 80, 2, peak=9)[0] is None
    for size in (None, 1024**2+1, 2**34):
        rate = trial()
        rate.submitted(size, 9)
        assert rate.decide(61, 8, 16, True)[0] is None
        rate = trial()
        rate.completed(size)
        assert rate.decide(61, 8, 16, True)[0] is None


def test_no_probe_over_cap_or_with_noisy_samples():
    for cap, counts in [(8, [30, 30, 30]), (16, [20, 40, 60])]:
        rate = ObjectRate()
        rate.decide(0, 8, cap, True)
        for now, count in enumerate(counts, 1):
            assert window(rate, now*20, count, ceiling=cap) == (8, None)
