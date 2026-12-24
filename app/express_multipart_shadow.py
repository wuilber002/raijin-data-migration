"""Offline comparison of Express whole-file and checkpointed part admission."""
from dataclasses import dataclass
from math import ceil, isfinite

from app import restore_slack


@dataclass(frozen=True)
class Comparison:
    whole_file_result: str
    part_window_result: str
    part_count: int = 0
    planned_bytes: int = 0


def compare(budget, now, *, observation_state, storage_class, remaining_bytes, part_size,
            max_parts, checkpoint_guard_seconds, other_reserved_bytes):
    """Model one window only; callers must supply confirmed remaining data and reservations.

    Assumes consecutive missing parts, with at most one short final part. No
    storage, queue or worker operations. Each new window needs a new decision.
    """
    if any(type(value) is not int for value in
           (remaining_bytes, part_size, max_parts, other_reserved_bytes, checkpoint_guard_seconds)):
        return Comparison('UNKNOWN_INPUT', 'UNKNOWN_INPUT')
    if min(remaining_bytes, part_size, max_parts, checkpoint_guard_seconds) <= 0 or other_reserved_bytes < 0:
        return Comparison('UNKNOWN_INPUT', 'UNKNOWN_INPUT')
    if storage_class != 'STANDARD':
        return Comparison('UNSUPPORTED_STORAGE_CLASS', 'UNSUPPORTED_STORAGE_CLASS')
    if observation_state != 'STABLE':
        return Comparison(observation_state, observation_state)

    try:
        now = restore_slack.timestamp(now)
        whole = restore_slack.simulate(budget, remaining_bytes + other_reserved_bytes, now)
        if whole not in ('WOULD_FIT', 'INSUFFICIENT_SLACK'):
            return Comparison(whole, whole)
        if budget.get('healthy_samples') != 2:
            return Comparison(whole, 'RECOVERING')
        rate = budget['conservative_mbps']
        expiry = restore_slack.timestamp(budget['valid_until'])
        if expiry > restore_slack.timestamp(budget['observed_at']) + restore_slack.TTL:
            return Comparison('UNKNOWN_BUDGET', 'UNKNOWN_BUDGET')
        lifetime = (expiry - now).total_seconds()
        upper = min(max_parts, (remaining_bytes + part_size - 1) // part_size)

        def fits(parts):
            size = min(parts * part_size, remaining_bytes)
            # Count only additional reservations not represented in the point.
            charged = size + other_reserved_bytes
            time_needed = ceil(charged * 8 / 1_000_000 / rate) + checkpoint_guard_seconds
            margin = restore_slack.remaining_file_slack(budget, charged, now)
            return time_needed < lifetime and (
                margin is None or (isfinite(margin) and margin > checkpoint_guard_seconds))

        lower = 0
        while lower < upper:
            midpoint = (lower + upper + 1) // 2
            if fits(midpoint):
                lower = midpoint
            else:
                upper = midpoint - 1
        if lower:
            return Comparison(whole, 'PARTS_WOULD_FIT', lower, min(lower * part_size, remaining_bytes))
        return Comparison(whole, 'NO_PART_FITS')
    except (ArithmeticError, AttributeError, KeyError, TypeError, ValueError):
        return Comparison('UNKNOWN_BUDGET', 'UNKNOWN_BUDGET')
