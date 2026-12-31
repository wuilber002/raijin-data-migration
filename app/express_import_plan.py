"""Bounded, ordered P0 wave sizing. An approval is never a capacity override."""
from dataclasses import dataclass
import hashlib
import json
from math import ceil

from app import express_admission, restore_slack
from app.express_import import TB, MAX_FILES

PLAN_PAGE = 500
S3_PAGE = 100
RECEIPT_PAGE = 250


@dataclass(frozen=True)
class Candidate:
    id: int
    size_bytes: int
    storage_class: str


@dataclass(frozen=True)
class Slice:
    reason: str
    seconds: tuple = ()
    size: int = 0
    risk_scope: str | None = None


def risk_token(scope, run_id, object_id, size):
    binding = json.dumps([scope, run_id, object_id, size], separators=(',', ':'))
    return hashlib.sha256(binding.encode()).hexdigest()


def plan(objects, settings, run, budget, now, *, scope, accepted=None):
    from app import main as m
    selected = []
    total = 0
    elapsed = 0
    volumes = []
    deadline = min(run.target_transfer_seconds, run.restore_days * 21600)
    if not scope or not objects or not 1 <= run.restore_days <= 30 or run.target_max_bytes <= 0:
        return Slice('INVALID_SELECTION')
    try:
        reason = restore_slack.simulate(budget, 0, now)
        if reason != 'WOULD_FIT':
            return Slice(reason)
        rate = budget['conservative_mbps']
    except (KeyError, TypeError, ValueError, ArithmeticError):
        return Slice('UNKNOWN_BUDGET')
    for obj in objects[:min(run.max_objects, MAX_FILES)]:
        if type(obj.size_bytes) is not int or obj.size_bytes < 0:
            return Slice('UNKNOWN_SIZE')
        size = total + obj.size_bytes
        if selected and size > min(run.target_max_bytes, TB):
            break
        if size > run.target_max_bytes and run.target_max_bytes < TB:
            return Slice('P0_FILE_OVER_TARGET')
        if obj.storage_class not in ('GLACIER', 'DEEP_ARCHIVE'):
            # Non-temporary copies have a separate one-hour authority.
            deadline = min(deadline, 3600)
        seconds, _ = m.predict_size_transfer_seconds(obj.size_bytes, settings, {})
        cost = max(seconds, ceil(obj.size_bytes * 8 / 1_000_000 / rate))
        if elapsed + cost > deadline:
            if selected:
                break
            return Slice('COPY_TARGET_EXCEEDED')
        elapsed += cost
        selected.append(cost)
        volumes.append(size)
        total = size
        if total >= min(run.target_max_bytes, TB):
            break
    if not selected:
        return Slice('INVALID_SELECTION')

    def admission(size):
        reason = restore_slack.simulate(budget, size, now)
        if reason != 'WOULD_FIT':
            return reason
        decision = express_admission.evaluate(budget, now, size_bytes=size, retention_days=run.restore_days,
            queued_express_bytes=0, unobserved_bytes=0, continuity_due=False)
        return 'WOULD_FIT' if decision.allow else decision.reason

    # On a fixed observation each extra byte can only reduce available slack.
    # Check the full prefix first; avoid scanning every deadline per object.
    count = len(selected)
    reason = admission(total)
    if reason != 'WOULD_FIT':
        low, high = 0, count
        while high - low > 1:
            mid = (low + high) // 2
            reason = admission(volumes[mid - 1])
            if reason == 'WOULD_FIT':
                low = mid
            else:
                high = mid
        if not low:
            return Slice(reason)
        count, total = low, volumes[low - 1]
    if total > TB:
        risk = risk_token(scope, run.id, objects[0].id, total)
        if accepted != risk:
            return Slice('RISK_APPROVAL_REQUIRED', size=total, risk_scope=risk)
    return Slice('PLANNED', tuple(selected[:count]), total)
