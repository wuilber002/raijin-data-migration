"""Pure expiry forecast codec; consumer integration is separately validated."""

from datetime import datetime, timedelta, timezone

import pytest

from app import console_restore_risk as risk

AT = datetime(2026, 12, 2, 20, 30, tzinfo=timezone.utc)


@pytest.mark.parametrize("state,eligible", [("RESTORED", True), ("TRANSFERRING", True),
    ("WAVE_ASSIGNED", True), ("PRESENT_IN_DESTINATION", True), ("FAILED", True), ("TRANSFERRED", False), ("VERIFIED", False), (None, False)])
def test_raw_expiry_matches_the_existing_forecast_without_requiring_a_restore_request(state, eligible):
    row = {"wave_id": 64, "state": state, "restore_expires_at": AT, "size_bytes": 100, "transfer_progress_bytes": 150}
    payload = {"s": 34, "w": 64, "t": state, **risk.encode(row)}
    assert bool(risk.contributions(payload)) is eligible
    if eligible:
        assert risk.contributions(payload)[("wave", 64, "restore-risk")] == {"objects": 1, "bytes": 100, "checkpoint_bytes": 150}
        assert risk.fact(payload)["fact_expires_at"] == AT.isoformat()
        assert risk.fact(payload)["expiry_accounted"] is True


def test_no_wave_or_expiry_and_old_codec_do_not_contribute_risk():
    for row in ({"wave_id": None, "restore_expires_at": AT}, {"wave_id": 64}):
        assert risk.encode(row) == {"forecast_version": risk.VERSION}
    assert risk.contributions({"w": 64, "forecast_expires_at": AT.isoformat()}) == {}
    assert risk.fact({"forecast_version": 0}) is None


def test_lane_makespan_is_expiry_first_aggregate_not_sum_of_per_object_predictions():
    rows = [(2, "later", "source", AT+timedelta(hours=3), 200_000_000, 0),
            (1, "first", "source", AT+timedelta(hours=2), 100_000_000, 25_000_000),
            (3, "no-work", "source", AT+timedelta(hours=1), 20, 25)]
    data = risk.calculate(rows, now=AT, limit_mbps=100, live_mbps=50)
    assert data["rate_mbps"] == 50 and data["basis"] == "ACTIVE_AGGREGATE_SNAPSHOT"
    assert data["total_remaining_bytes"] == 275_000_000
    assert [wave["wave_id"] for wave in data["waves"]] == [1, 2]
    assert [wave["predicted_remaining_seconds"] for wave in data["waves"]] == [12, 44]
    assert data["waves"][1]["projected_complete_at"] == AT+timedelta(seconds=44)


def test_cold_link_fallback_and_live_rate_cap_keep_the_original_contract():
    rows = [(64, "wave", "source", AT+timedelta(hours=2), 100_000_000, 0)]
    cold = risk.calculate(rows, now=AT, limit_mbps=100, live_mbps=0)
    capped = risk.calculate(rows, now=AT, limit_mbps=100, live_mbps=300)
    assert cold["basis"] == "CONFIGURED_LINK_LIMIT"
    assert capped["basis"] == "ACTIVE_AGGREGATE_SNAPSHOT"
    assert cold["rate_mbps"] == capped["rate_mbps"] == 100
    assert cold["waves"] == capped["waves"]


@pytest.mark.parametrize('observed, expected_rate, basis', [
    (2500, 2500, 'ACTIVE_AGGREGATE_SNAPSHOT'),
    (0, 1100, 'UNCAPPED_COLD_START_ESTIMATE'),
])
def test_no_network_limit_preserves_real_rates_and_explicit_cold_start_basis(observed, expected_rate, basis):
    rows = [(64, 'wave', 'source', AT+timedelta(hours=2), 1_000_000_000, 0)]
    result = risk.calculate(rows, now=AT, limit_mbps=0, live_mbps=observed)
    assert result['rate_mbps'] == expected_rate
    assert result['basis'] == basis
    assert result['waves'][0]['predicted_remaining_seconds'] == int(8000 / expected_rate)


def test_risk_handoff_and_expiry_boundaries_advance_without_repeating_an_equal_clock():
    wave = {"expires_at": AT+timedelta(hours=2), "predicted_remaining_seconds": 900}
    handoff = AT+timedelta(minutes=45)
    assert risk.next_boundary(wave, AT) == handoff
    assert risk.next_boundary(wave, handoff) == wave["expires_at"]
    assert risk.next_boundary(wave, wave["expires_at"]) is None
    assert risk.next_boundary({**wave, "expires_at": None}, AT) is None
