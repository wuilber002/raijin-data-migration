"""Additional veto for new temporary restores, never an AWS authorization."""
from dataclasses import dataclass
from datetime import timedelta
from math import ceil, isfinite

from app import restore_slack
from app.console_read_facts import timestamp


@dataclass(frozen=True)
class Decision:
    reason: str
    allow: bool = False
    remaining_seconds: float | None = None


def evaluate(budget, now, *, size_bytes, retention_days, queued_express_bytes,
             unobserved_bytes, continuity_due):
    """Test the new restore at immediate availability and every later deadline.

    Work already leased is included in occupancy or unobserved_bytes, never
    queued_express_bytes. At continuity deadline only future, unclaimed P0
    work can give way. The ordinary restore safety checks still apply.
    """
    try:
        if (any(type(n) is not int or n < 0 for n in
                (size_bytes, queued_express_bytes, unobserved_bytes, retention_days))
                or not retention_days or type(continuity_due) is not bool):
            return Decision('UNKNOWN_DEMAND')
        now = timestamp(now)
        rate = budget['conservative_mbps']
        if type(rate) not in (int, float) or not isfinite(rate) or rate <= 0:
            return Decision('UNKNOWN_RATE')
        status = restore_slack.simulate(budget, unobserved_bytes, now)
        if status != 'WOULD_FIT':
            return Decision(status)
        expiry = now + timedelta(days=retention_days)
        due = {}
        for window in budget['windows']:
            deadline = timestamp(window['expires_at'])
            volume = window['remaining_bytes']
            if deadline is None or type(volume) is not int or volume < 0:
                return Decision('UNKNOWN_WINDOW')
            due[deadline] = due.get(deadline, 0) + volume
        due[expiry] = due.get(expiry, 0) + size_bytes
        occupied = budget['occupancy']['additional_bytes']
        if type(occupied) is not int or occupied < 0:
            return Decision('UNKNOWN_OCCUPANCY')
        total = occupied + unobserved_bytes
        minimum = float('inf')
        for deadline, volume in sorted(due.items()):
            total += volume
            slack = ((deadline - now).total_seconds() - restore_slack.MARGIN
                     - ceil(total * 8 / 1_000_000 / rate))
            minimum = min(minimum, slack)
        if minimum <= 0:
            return Decision('RESTORE_RISK', False, minimum)
        residual = minimum - ceil(queued_express_bytes * 8 / 1_000_000 / rate)
        if residual <= 0:
            if continuity_due:
                return Decision('PROTECT_CONTINUITY', True, minimum)
            return Decision('EXPRESS_PRESSURE', False, residual)
        return Decision('WITHIN_CAPACITY', True, residual)
    except (KeyError, ArithmeticError, ValueError, TypeError, AttributeError):
        return Decision('UNKNOWN_BUDGET')
