"""Bounded, ordered P0 wave sizing. An approval is never a capacity override."""
from dataclasses import dataclass
import hashlib
import json
from math import ceil

from app import express_admission, restore_slack
from app.express_import import TB

# Limit live version checks per preparation. The configuration itself can
# contain many more files and spans as many waves as necessary.
PAGE = 20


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
    temporary = False
    if not scope or not objects or not 1 <= run.restore_days <= 30 or run.target_max_bytes <= 0:
        return Slice('INVALID_SELECTION')
    try:
        reason = restore_slack.simulate(budget, 0, now)
        if reason != 'WOULD_FIT':
            return Slice(reason)
        rate = budget['conservative_mbps']
    except (KeyError, TypeError, ValueError, ArithmeticError):
        return Slice('UNKNOWN_BUDGET')
    for obj in objects[:min(run.max_objects, PAGE)]:
        if type(obj.size_bytes) is not int or obj.size_bytes < 0:
            return Slice('UNKNOWN_SIZE')
        size = total + obj.size_bytes
        # Intelligent-Tiering can move to archive access after discovery.
        restore = temporary or m.object_requires_restore(obj) or obj.storage_class == 'INTELLIGENT_TIERING'
        if selected and (size > run.target_max_bytes or restore and size > TB):
            break
        seconds, _ = m.predict_size_transfer_seconds(obj.size_bytes, settings, {})
        cost = max(seconds, ceil(obj.size_bytes * 8 / 1_000_000 / rate))
        reason = restore_slack.simulate(budget, size, now)
        if reason == 'WOULD_FIT':
            decision = express_admission.evaluate(budget, now, size_bytes=size, retention_days=run.restore_days,
                queued_express_bytes=0, unobserved_bytes=0, continuity_due=False)
            if not decision.allow:
                reason = decision.reason
            elif sum(selected) + cost > min(run.target_transfer_seconds, run.restore_days * 21600):
                reason = 'COPY_TARGET_EXCEEDED'
        if reason != 'WOULD_FIT':
            if selected:
                break
            return Slice(reason)
        if restore and size > TB:
            # Only an indivisible object can cross the recommended ceiling.
            risk = risk_token(scope, run.id, obj.id, size)
            if accepted != risk:
                return Slice('RISK_APPROVAL_REQUIRED', size=size, risk_scope=risk)
        temporary = restore
        selected.append(cost)
        total = size
        if total >= run.target_max_bytes or temporary and total >= TB:
            break
    return Slice('PLANNED', tuple(selected), total) if selected else Slice('INVALID_SELECTION')
