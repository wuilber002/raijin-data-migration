from types import SimpleNamespace

from app import raiju_multipart as mp


def host(_size=0):
    return SimpleNamespace(memory_available_bytes=12 << 30, memory_total_bytes=16 << 30,
                           effective_cap=16, factor=1)


def test_receipts_and_occupancy():
    start = mp.snapshot()
    def save(*_):
        assert mp.snapshot()["occupied"] >= 1
    mp.run([1, 2], 64 << 20, host, lambda: None,
           lambda n: (b"abc", {}, {"download": .1}), save, None, lambda *_: None)
    end = mp.snapshot()
    assert end["bytes"] - start.get("bytes", 0) == 6
    assert end["download_ms"] - start.get("download_ms", 0) == 200
    assert end["occupied"] == end["waiting"] == end["reserved_bytes"] == 0


def test_fifo_divides_budget_among_contenders():
    with mp.participant(), mp.participant(), mp.participant(), mp.participant():
        with mp.turn() as first, mp.turn() as second:
            with mp.window(8, 64 << 20, host(), first) as count:
                assert count == 2
                with mp.window(8, 64 << 20, host(), second) as borrowed:
                    assert borrowed == 4
    assert mp.snapshot()["participants"] == 0
