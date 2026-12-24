"""Shared physical measurement requirements for Express and offline review."""
from datetime import timedelta

TTL = timedelta(seconds=30)
SAMPLES = 3
MAX_SAMPLE_GAP = 60
REFERENCE_FILE_BYTES = 50_000_000_000
PENDING_UNCERTAINTY_REASONS = frozenset({
    'GROUP_LIMIT', 'UNKNOWN_CLASS', 'INVALID_VOLUME', 'MISSING_REQUEST_TIME',
    'OVERLAPPING_EXPIRY', 'FUTURE_REQUEST_TIME', 'INVALID_RETENTION', 'MISSING_WAVE',
})
