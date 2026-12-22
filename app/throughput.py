"""Network policy: zero disables pacing; estimates are not rate limits."""
import math

# Used only before there is measured capacity, never by the byte limiter.
UNLIMITED_COLD_START_ESTIMATE_MBPS = 1100.0


def percentile_25(values):
    """Shared conservative lower quartile; preserve the native rank exactly."""
    ordered = sorted(value for value in values if value > 0)
    return ordered[max(0, math.ceil(len(ordered) * .25) - 1)] if ordered else 0.0


def capped_mbps(observed: float, configured: float) -> float:
    """Keep real observations when the operator has not configured a cap."""
    observed, configured = max(0.0, float(observed)), float(configured)
    return min(observed, configured) if configured > 0 else observed


def planning_mbps(configured: float, observed: float = 0) -> float:
    """Choose measured capacity or an explicit cold-start planning estimate.

    Unlimited bandwidth does not mean infinite physical capacity. Keep the
    old conservative cold-start estimate until observations replace it.
    """
    if observed > 0:
        return capped_mbps(observed, configured)
    return float(configured) if configured > 0 else UNLIMITED_COLD_START_ESTIMATE_MBPS


def minimum_transfer_seconds(size_bytes: int, configured: int) -> int | None:
    """No theoretical minimum can be inferred from an unspecified link cap."""
    if not size_bytes:
        return 0
    if configured <= 0:
        return None
    denominator = configured * 1_000_000
    return max(1, (int(size_bytes) * 8 + denominator - 1) // denominator)
