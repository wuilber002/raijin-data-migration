from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from app import express_admission as admission, restore_slack


AT = datetime(2026, 12, 23, tzinfo=timezone.utc)
TB = 10**12


def observation(waves=(), pending=(), occupied=0):
    forecast = dict(waves=[dict(expires_at=end, remaining_bytes=size) for end, size in waves],
                    basis='test', total_remaining_bytes=sum(size for _, size in waves))
    samples = [SimpleNamespace(observed_at=AT-timedelta(seconds=i*10), aggregate_mbps=800)
               for i in range(3)]
    budget = restore_slack.observe(forecast, samples, AT, pending=pending, occupied_bytes=occupied)
    return dict(budget, healthy_samples=2, occupancy=dict(additional_bytes=occupied))


def check(budget, *, express=400*TB, due=False, reserved=0, now=AT):
    return admission.evaluate(budget, now, size_bytes=5*TB, retention_days=1,
        queued_express_bytes=express, unobserved_bytes=reserved, continuity_due=due)


def test_long_burst_cannot_starve_continuity_or_displace_running_work():
    budget = observation()
    assert check(budget).reason == 'EXPRESS_PRESSURE'
    assert check(budget, due=True).allow
    assert check(budget, due=True).reason == 'PROTECT_CONTINUITY'
    assert not check(budget, due=True, reserved=3*TB).allow
    assert not check(observation(occupied=3*TB), due=True).allow
    assert check(budget, express=0).reason == 'WITHIN_CAPACITY'
    assert not check(budget, now=AT+timedelta(seconds=30), due=True).allow


def test_later_deadline_and_pending_release_cannot_spend_same_capacity():
    end = AT + timedelta(days=2)
    assert check(observation([(end, 9*TB)]), express=0).allow
    budget = observation([(end, 9*TB)], pending=[(end, 2*TB)])
    result = check(budget, express=0, due=True)
    assert result.reason == 'RESTORE_RISK' and not result.allow
    assert check(observation([(end, 11*TB)]), express=0, due=True) == result


def test_missing_evidence_is_never_permission():
    for budget in (None, {}, observation(pending=None), dict(observation(), healthy_samples=1)):
        assert not check(budget, due=True).allow
    assert not check(observation(), express=-1).allow


def test_inflated_rate_cannot_fund_new_restore_even_at_continuity_deadline():
    budget = observation()
    assert check(budget, express=0, due=True).allow
    budget['conservative_mbps'] = 800
    decision = check(budget, express=0, due=True)
    assert not decision.allow and decision.reason == 'UNKNOWN_BUDGET'


def test_unreconciled_window_blocks_even_a_due_restore():
    budget = observation([(AT + timedelta(days=2), TB)])
    assert check(budget, due=True).allow
    budget['windows'][0]['cumulative_bytes'] -= 1
    decision = check(budget, due=True)
    assert not decision.allow and decision.reason == 'UNKNOWN_BUDGET'


def test_deferred_pressure_is_cumulative_from_each_release():
    early, late = AT + timedelta(days=1), AT + timedelta(days=2)
    budget = observation([(late, 6*TB)])
    # At 720 Mbps the first deadline has 7.452 TB capacity and the
    # second has 15.228 TB. Do not charge late work to the first one.
    def decide(deferred, due=False):
        return admission.evaluate(budget, AT, size_bytes=5*TB, retention_days=1,
            queued_express_bytes=TB, unobserved_bytes=0, continuity_due=due, deferred=deferred)

    releases = [(late, 2*TB), (early, TB)]
    assert decide(releases).reason == 'WITHIN_CAPACITY'
    assert decide(releases + [(late + timedelta(seconds=1), TB)]).allow
    assert decide(releases + [(late, TB)]).reason == 'EXPRESS_PRESSURE'
    assert decide(releases + [(late, TB)], due=True).reason == 'PROTECT_CONTINUITY'
    assert decide([(None, TB)], due=True).reason == 'UNKNOWN_DEMAND'
    assert not decide([(early, -1)], due=True).allow
