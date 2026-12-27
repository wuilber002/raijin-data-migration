"""Availability schedules are not estimates of S3 completion."""
from datetime import datetime, timedelta, timezone

import pytest

from app.main import restore_availability_poll_delay_seconds


def delay(hours, *, count=2, express=False, deep=True, tier='BULK', partial=False, prediction=0):
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return restore_availability_poll_delay_seconds(
        start, start + timedelta(hours=hours), tier, partial, 'AS_OBJECTS_AVAILABLE',
        count, prediction * 3600, express=express, deep_only=deep)


@pytest.mark.parametrize('hours,minutes', [(0,720), (12,720), (24,360), (29.5,30)])
def test_deep_bulk_early_checkpoints(hours, minutes):
    for express in (False, True):
        assert delay(hours, express=express) == minutes * 60


def test_forecast_can_advance_but_not_postpone_guard():
    assert delay(12, prediction=22) == 4 * 3600
    assert delay(16, prediction=22, express=True) == 120
    assert delay(30, prediction=48, express=True) == 120
    assert delay(30, count=101) == 1800
    assert delay(34, count=101) == 900
    assert delay(36, count=101) == 600


def test_early_discovery_for_small_and_mixed_waves():
    assert delay(30, count=10) == 900
    assert delay(30, count=11) == 1800
    assert delay(30, count=10, express=True) == 120
    assert delay(0, count=100, express=True, deep=False) == 300
    assert delay(0, count=10, deep=False) == 900
    assert delay(6, count=101, deep=False) == 3600
    assert delay(0, tier='STANDARD', express=True) == 120
    assert delay(0, count=101, tier='STANDARD', deep=False) == 7200


@pytest.mark.parametrize('count,normal,express', [
    (1,5,2), (100,5,2), (101,5,3), (999,5,3), (1000,10,3), (1001,10,5),
    (10000,10,5), (10001,10,10), (50000,10,10), (50001,15,15)])
def test_partial_restore_keeps_acceleration(count, normal, express):
    assert delay(1, count=count, partial=True) == normal * 60
    assert delay(1, count=count, partial=True, express=True) == express * 60
