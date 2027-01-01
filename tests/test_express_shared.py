from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
import pytest

from app.express_shared import permits_peer, Turns
from app.express_window_reservation import WindowUnavailable


def test_adaptive_ledger():
    row = SimpleNamespace(id=3, wave_id=153, dispatch_batch_id=4, restore_expires_at=None, is_express=True)
    budget = dict(free_mbps=500, reason='OBSERVED', healthy_samples=2, minimum_slack_seconds=3600)
    def allowed(rows=(row,), slots=5, **changes):
        return permits_peer(rows, 153, slots, dict(budget, **changes), {'3': 4})
    assert allowed()
    assert not allowed(slots=3)
    assert not allowed((row, row))
    assert not allowed(free_mbps=0)
    assert not allowed(minimum_slack_seconds=3599)
    assert not allowed(reason='AT_RISK')
    assert not allowed(healthy_samples=1)
    row.dispatch_batch_id = 5
    assert not allowed()


def test_timeout_releases_ticket():
    turns = Turns()
    with turns.take(), pytest.raises(WindowUnavailable), turns.take(timeout=0):
        pytest.fail('duplicate grant')
    assert not turns.queue


@pytest.mark.parametrize('workers', [5, 6, 8, 16])
def test_simulated_window_load(workers):
    turns, seen = Turns(), set()
    def run(lane):
        for item in range(lane, 10000, workers):
            with turns.take():
                assert item not in seen
                seen.add(item)
    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(run, range(workers)))
    assert len(seen) == 10000 and not turns.queue
