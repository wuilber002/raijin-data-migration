"""Raiju multipart admission under changing host limits, without cloud I/O."""
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from types import SimpleNamespace

import pytest

from app import raiju_multipart as mp


SIZE = 64 * mp.MIB


def capacity(slots=16, available=8192):
    return SimpleNamespace(memory_available_bytes=available * mp.MIB,
                           memory_total_bytes=6326 * mp.MIB, effective_cap=slots, factor=1)


@pytest.mark.parametrize("low", [capacity(available=1937), capacity(slots=4)])
def test_shrinking_budget_retains_fifo_until_capacity_returns(low):
    with mp.window(7, SIZE, capacity()) as active:
        assert active == 7
        reserved = mp._reserved
        with mp.turn() as first, mp.turn() as next_ticket:
            with mp.window(4, SIZE, low, first) as count:
                assert count == 0
                assert mp._reserved == reserved and mp._slots == 7
                assert list(mp._waiting) == [first, next_ticket]
            with mp.window(4, SIZE, capacity(), next_ticket) as count:
                assert count == 0
            with mp.window(4, SIZE, capacity(), first) as count:
                assert count == 1
            with mp.window(4, SIZE, capacity(), next_ticket) as count:
                assert count == 1
    assert not mp._waiting and not mp._slots and not mp._reserved


def test_dispatch_recovers_without_repeating_parts():
    samples = iter([capacity(available=1937), capacity(), capacity()])
    saved = []
    with mp.window(7, SIZE, capacity()):
        mp.run([2, 5], SIZE, lambda _: next(samples), lambda: None,
               lambda n: (b"x", {}, {"checksum": 0}),
               lambda n, _: saved.append(n), None, lambda *_: None)
    assert saved == [2, 5]
    assert not mp._waiting and not mp._slots and not mp._reserved


def test_waiting_transfer_can_stop_and_release_turn_to_peer():
    waiting, cancel, peer_ready = Event(), Event(), Event()
    released = Event()

    def check():
        if cancel.is_set():
            raise InterruptedError

    def pressure(_):
        waiting.set()
        return capacity(slots=4)

    def peer():
        with mp.turn() as ticket:
            peer_ready.set()
            assert released.wait(5)
            with mp.window(4, SIZE, capacity(), ticket) as count:
                return count

    with ThreadPoolExecutor(2) as pool, mp.window(7, SIZE, capacity()):
        blocked = pool.submit(mp.run, [1], SIZE, pressure, check, None, None, None, None)
        try:
            assert waiting.wait(5)
            follower = pool.submit(peer)
            assert peer_ready.wait(5)
        finally:
            cancel.set()
        with pytest.raises(InterruptedError):
            blocked.result(timeout=5)
        released.set()
        assert follower.result(timeout=5) == 1
    assert not mp._waiting and not mp._slots and not mp._reserved
