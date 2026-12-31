"""Bounded, ordered P0 wave sizing. An approval is never a capacity override."""
from dataclasses import dataclass
import hashlib
import json
from math import isfinite
from sqlalchemy import select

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


def recent_profiles(session, source_id, settings):
    """Bound both the queue lookback and inventory PK probes, even on a cold source."""
    from app import main as m
    q, obj = m.TransferQueueItem, m.ObjectRecord
    recent = (select(q.object_id, q.wave_id, q.state, q.transferred_at)
              .where(q.source_id == source_id).order_by(q.id.desc()).limit(2048).subquery())
    rows = session.execute(select(obj.size_bytes, obj.transfer_elapsed_seconds)
        .select_from(recent).join(obj, obj.id == recent.c.object_id)
        .where(recent.c.state == 'TRANSFERRED', recent.c.transferred_at.is_not(None),
               obj.wave_id == recent.c.wave_id, *m._transfer_history_filters(source_id)))
    groups = {}
    for size, seconds in rows:
        if isfinite(seconds):
            groups.setdefault(m.prediction_bucket(size, settings.multipart_part_size_mib), []).append(seconds)
    return {key: dict(samples=len(samples), p75_seconds=m.percentile_75(samples))
            for key, samples in groups.items()}


def plan(objects, settings, run, budget, now, *, scope, accepted=None, profiles=None, trace=None,
         persistent=False):
    from app import main as m
    selected = []
    total = 0
    elapsed = 0
    volumes = []
    durations = []
    deadline = min(run.target_transfer_seconds, run.restore_days * 21600)
    if trace is None:
        trace = {}
    trace.update(candidates=len(objects), file_limit=min(run.max_objects, MAX_FILES),
                 byte_limit=min(run.target_max_bytes, TB), initial_seconds=deadline,
                 stop='CANDIDATES_EXHAUSTED', historical_files=0)
    if not scope or not objects or not 1 <= run.restore_days <= 30 or run.target_max_bytes <= 0:
        return Slice('INVALID_SELECTION')
    try:
        if isinstance(budget, dict):
            for key in ('healthy_samples', 'minimum_slack_seconds', 'margin_seconds',
                        'pending_restore_bytes', 'conservative_mbps'):
                value = budget.get(key)
                if type(value) in (int, float) and -1e30 < value < 1e30:
                    trace[key] = value
        reason = restore_slack.simulate(budget, 0, now)
        if reason != 'WOULD_FIT':
            return Slice(reason)
        if restore_slack.bandwidth_limit_changed(budget, settings.max_throughput_mbps):
            return Slice('BANDWIDTH_LIMIT_CHANGED')
        rate = budget['conservative_mbps']
    except (KeyError, TypeError, ValueError, ArithmeticError):
        return Slice('UNKNOWN_BUDGET')
    trace['window_count'] = len(budget.get('windows') or ())
    for obj in objects[:min(run.max_objects, MAX_FILES)]:
        if type(obj.size_bytes) is not int or obj.size_bytes < 0:
            return Slice('UNKNOWN_SIZE')
        size = total + obj.size_bytes
        if selected and size > min(run.target_max_bytes, TB):
            trace.update(stop='BYTE_LIMIT', excluded_bytes=obj.size_bytes)
            break
        if size > run.target_max_bytes and run.target_max_bytes < TB:
            return Slice('P0_FILE_OVER_TARGET')
        if obj.storage_class not in ('GLACIER', 'DEEP_ARCHIVE') and not (
                persistent and obj.storage_class == 'STANDARD'):
            deadline = min(deadline, 3600)
        seconds, samples = m.predict_size_transfer_seconds(obj.size_bytes, settings, profiles or {})
        # Admission rounds the aggregate up. Rounding each tiny file here
        # would discard measured sub-second profiles and cap STANDARD at 3600.
        cost = max(seconds, obj.size_bytes * 8 / 1_000_000 / rate)
        trace.update(deadline_seconds=deadline, last_prediction_seconds=seconds,
                     last_profile_samples=samples, last_cost_seconds=cost,
                     last_bytes=obj.size_bytes, last_tier=obj.storage_class)
        if elapsed + cost > deadline:
            trace.update(stop='COPY_TARGET_EXCEEDED', excluded_bytes=obj.size_bytes,
                         attempted_seconds=elapsed+cost)
            if selected:
                break
            return Slice('COPY_TARGET_EXCEEDED')
        elapsed += cost
        if samples:
            trace['historical_files'] += 1
        selected.append(cost)
        volumes.append(size)
        durations.append(elapsed)
        total = size
        if total >= min(run.target_max_bytes, TB):
            trace['stop'] = 'BYTE_LIMIT'
            break
    else:
        if len(selected) == trace['file_limit']:
            trace['stop'] = 'FILE_LIMIT'
    trace.update(before_admission_files=len(selected), before_admission_bytes=total,
                 before_admission_seconds=elapsed)
    if not selected:
        return Slice('INVALID_SELECTION')

    def admission(count):
        size = volumes[count - 1]
        decision = express_admission.evaluate(budget, now, size_bytes=size, retention_days=run.restore_days,
            express_seconds=durations[count - 1],
            queued_express_bytes=0, unobserved_bytes=0, continuity_due=False)
        if decision.allow:
            trace.update(accepted_margin_seconds=decision.remaining_seconds)
        else:
            trace.update(rejected_files=count, rejected_bytes=size,
                         rejected_margin_seconds=decision.remaining_seconds,
                         rejection=decision.reason)
        return 'WOULD_FIT' if decision.allow else decision.reason

    # On a fixed observation each extra byte can only reduce available slack.
    # Check the full prefix first; avoid scanning every deadline per object.
    count = len(selected)
    reason = admission(count)
    if reason != 'WOULD_FIT':
        low, high = 0, count
        while high - low > 1:
            mid = (low + high) // 2
            reason = admission(mid)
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
    trace.update(selected_files=count, selected_bytes=total, selected_seconds=durations[count-1])
    return Slice('PLANNED', tuple(selected[:count]), total)
