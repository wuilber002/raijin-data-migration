"""Build internally consistent deadline evidence for synthetic dispatch tests."""
from datetime import timedelta
from math import ceil

from app.restore_slack import MARGIN


def window(at, seconds, *, size, rate, occupied):
    cost = ceil((size + occupied) * 8 / 1_000_000 / rate)
    deadline = at + timedelta(seconds=MARGIN + cost + seconds)
    return dict(expires_at=deadline, remaining_bytes=size, pending_restore_bytes=0,
                cumulative_bytes=size, slack_seconds=seconds)


def set_slack(budget, seconds, *, size=1):
    busy = budget.setdefault('occupancy', {})
    occupied = busy.setdefault('additional_bytes', 0)
    rows = [] if seconds is None else [window(budget['observed_at'], seconds, size=size,
        rate=budget['conservative_mbps'], occupied=occupied)]
    budget.update(windows=rows, minimum_slack_seconds=seconds, margin_seconds=MARGIN,
                  pending_restore_bytes=0, restored_bytes=size if rows else 0)
    return budget
