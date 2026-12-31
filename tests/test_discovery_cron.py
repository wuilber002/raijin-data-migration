from datetime import datetime, timezone, timedelta
import pytest
from app.schedule_engine import DiscoverySchedule, Invalid, Schedule


@pytest.mark.parametrize("cron", ["0 * * * *", "0 */5 * * *", "0 0,19 * * *", "0,30 3 * * *"])
def test_only_discovery_requires_six_hours(cron):
    Schedule(cron)
    with pytest.raises(Invalid, match="CRON_MINIMUM_360_MINUTES"):
        DiscoverySchedule(cron)


def test_six_hour_preview():
    now = datetime(2026, 12, 31, 3, tzinfo=timezone.utc)
    assert DiscoverySchedule("0 */6 * * *").upcoming(now, 3) == [
        now + timedelta(hours=i) for i in (6, 12, 18)]
