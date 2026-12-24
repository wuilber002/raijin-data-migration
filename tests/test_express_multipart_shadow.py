from datetime import datetime, timedelta, timezone

import pytest

from app.express_multipart_shadow import Comparison, compare


NOW = datetime(2026, 12, 24, tzinfo=timezone.utc)
PART = 64 * 1024 * 1024
FILE = 50_000_000_000


def point(*, slack=90, lifetime=30, healthy=2):
    return {
        'schema': 3, 'mode': 'OBSERVE', 'reason': 'OBSERVED',
        'observed_at': NOW, 'valid_until': NOW + timedelta(seconds=lifetime),
        'healthy_samples': healthy, 'conservative_mbps': 367.335,
        'minimum_slack_seconds': slack,
        'windows': [] if slack is None else [{'slack_seconds': slack}],
    }


def compare_file(budget, now=NOW, **changes):
    args = dict(observation_state='STABLE', storage_class='STANDARD',
                remaining_bytes=FILE, part_size=PART, max_parts=4,
                checkpoint_guard_seconds=5, other_reserved_bytes=0)
    return compare(budget, now, **(args | changes))


def test_advances_a_subset_when_the_whole_standard_file_does_not_fit():
    assert compare_file(point()) == Comparison('INSUFFICIENT_SLACK', 'PARTS_WOULD_FIT', 4, 4 * PART)


def test_multiple_windows_only_count_confirmed_progress():
    first = compare_file(point(), remaining_bytes=2 * PART + 15, max_parts=1)
    assert first.planned_bytes == PART
    waiting = compare_file(point(), observation_state='AT_RISK', remaining_bytes=PART + 15)
    assert waiting.planned_bytes == 0
    # The next window submits only the remaining bytes after one confirmed part.
    final = compare_file(point(), remaining_bytes=PART + 15)
    assert final == Comparison('WOULD_FIT', 'PARTS_WOULD_FIT', 2, PART + 15)


@pytest.mark.parametrize('state', ['AT_RISK', 'EXPIRED', 'NO_ESTIMATE', 'RECOVERING', 'NEW_INPUT'])
def test_no_progress_when_observer_cannot_confirm_fresh_healthy_slack(state):
    assert compare_file(point(), observation_state=state) == Comparison(state, state)


def test_reservations_and_checkpoint_guard_reduce_window_without_double_spending():
    assert compare_file(point(slack=10)).planned_bytes == 2 * PART
    assert compare_file(point(slack=10), other_reserved_bytes=PART).planned_bytes == PART
    assert compare_file(point(slack=10), other_reserved_bytes=2 * PART).part_window_result == 'NO_PART_FITS'
    assert compare_file(point(slack=10), checkpoint_guard_seconds=10).planned_bytes == 0


def test_lease_never_extends_to_publication_expiry_even_without_restore_deadlines():
    budget = point(slack=None, lifetime=9)
    assert compare_file(budget).planned_bytes == 2 * PART  # two parts: 3 s + guard
    assert compare_file(budget, NOW + timedelta(seconds=2)).planned_bytes == 0
    assert compare_file(budget, NOW + timedelta(seconds=9)).part_window_result == 'STALE_BUDGET'


def test_rejects_unknown_reservations_nonstandard_and_unconfirmed_budget():
    assert compare_file(point(), other_reserved_bytes=None).planned_bytes == 0
    assert compare_file(point(), storage_class='DEEP_ARCHIVE').part_window_result == 'UNSUPPORTED_STORAGE_CLASS'
    assert compare_file(point(healthy=1)).part_window_result == 'RECOVERING'
    assert compare_file(point() | {'windows': None}).part_window_result == 'UNKNOWN_BUDGET'
    assert compare_file(point(lifetime=31)).part_window_result == 'UNKNOWN_BUDGET'
