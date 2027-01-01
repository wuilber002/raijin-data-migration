"""Per-offer diagnostics only. No authorization or cached capacity."""
from contextlib import contextmanager
from contextvars import ContextVar
from math import isfinite
import re

_current = ContextVar('express_offer', default=None)


@contextmanager
def trace(details):
    token = _current.set(details)
    try:
        yield
    finally:
        _current.reset(token)


def note(**values):
    details = _current.get()
    if details is not None:
        details.update(clean(values))


def clean(values):
    result = {}
    for key, value in values.items():
        if key in ('cause', 'measurement', 'capture_reason', 'uncertainty'):
            if isinstance(value, str) and re.fullmatch('[A-Z][A-Z0-9_]{0,47}', value):
                result[key] = value
        elif key in ('version', 'current_version', 'claim_retry', 'task_id', 'blocking_wave', 'healthy_samples', 'opportunity_ms'):
            if type(value) is int and 0 <= value < 2**63:
                result[key] = value
        elif key in ('free_mbps', 'minimum_slack_seconds', 'conservative_mbps'):
            if type(value) in (int, float) and abs(value) < 1e18 and isfinite(value):
                result[key] = round(value, 3)
        elif key in ('sample_at', 'computed_at', 'valid_until'):
            if isinstance(value, str) and re.fullmatch(r'\d{4}-\d\d-\d\d[T ][0-9:.+Z-]{8,30}', value):
                result[key] = value
    return result
