"""Resumable window math versus the unchanged original source report."""

from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import random

import pytest

from app import console_completion_windows as windows, main
from test_restored_transfer_priority import session

AT = datetime(2026, 12, 4, tzinfo=timezone.utc)


def interval(start, end):
    return (AT+timedelta(microseconds=start) if start is not None else None,
            AT+timedelta(microseconds=end) if end is not None else None)


def ordered(rows):
    return sorted(rows, key=lambda pair: windows._time(pair[0]) or AT-timedelta(days=10))


def consume(rows, size):
    state, gaps = windows.empty(), []
    for offset in range(0, len(rows), size):
        before = deepcopy(state)
        page = windows.advance(state, rows[offset:offset+size])
        assert state == before
        # This is the same physical JSON roundtrip as a durable checkpoint;
        # no Python datetime/iterator or growing per-window list is retained.
        state = json.loads(json.dumps(page['checkpoint'], allow_nan=False))
        gaps.extend(page['gaps'])
        assert len(json.dumps(state)) < 1024 and len(page['gaps']) <= size
    sealed = windows.seal(state)
    assert windows.seal(sealed) == sealed
    return windows.result(sealed), gaps


@pytest.mark.parametrize('size', [1, 2, 7, 1000])
@pytest.mark.parametrize('pairs', [[], [(None, None)], [(1, 1), (5, 1)],
    [(0, 1_000_000)], [(0, 10_000_000), (1_000_000, 2_000_000), (3_000_000, 30_000_000)],
    [(0, 1_000_000), (1_000_000, 2_000_000), (4_000_000, 6_000_000)],
    [(0, 5_000_000), (0, 2_000_000), (0, 20_000_000), (19_000_000, 20_000_000)],
    [(None, 1), (0, None), (0, 2), (1, 5), (9, 10)]])
def test_partitioned_windows_and_gaps_match_complete_legacy_union(size, pairs):
    rows = ordered([interval(*pair) for pair in pairs])
    result, gaps = consume(rows, size)
    expected = main._completion_windows(rows)
    assert result['active_seconds'] == main._completion_window_seconds(expected)
    assert result['idle_seconds'] == main._completion_gap_seconds(expected)
    assert result['windows'] == len(expected)
    assert result['started_at'] == (expected[0][0].isoformat() if expected else None)
    assert result['completed_at'] == (expected[-1][1].isoformat() if expected else None)
    assert gaps == [dict(left_end=left[1].isoformat(), right_start=right[0].isoformat())
        for left, right in zip(expected, expected[1:])]


@pytest.mark.parametrize('seed', range(20))
def test_random_parallel_work_preserves_full_union_across_json_restarts(seed):
    randomizer = random.Random(seed)
    rows = [interval(start, start+randomizer.randrange(-1, 400_000))
        for start in (randomizer.randrange(0, 100_000_000) for _ in range(300))]
    rows = ordered(rows)
    expected = main._completion_windows(rows)
    for size in (1, 17, 300):
        result, _ = consume(rows, size)
        assert result['active_seconds'] == main._completion_window_seconds(expected)
        assert result['idle_seconds'] == main._completion_gap_seconds(expected)
        assert result['windows'] == len(expected)


def test_seconds_are_not_truncated_per_page_or_window_and_keep_legacy_float_order():
    rows = [interval(index*1_000_000, index*1_000_000+100_000) for index in range(10)]
    expected = main._completion_window_seconds(main._completion_windows(rows))
    # Preserve even the legacy binary-float boundary, rather than introducing
    # an unrelated precision/rounding change while moving work off the GET.
    assert expected == 0  # Sequential addition yields 0.9999999999999999.
    assert consume(rows, 1)[0]['active_seconds'] == expected
    tiny = [interval(index*1_000_000, index*1_000_000+600_000) for index in range(3)]
    assert consume(tiny, 1)[0]['active_seconds'] == 1
    assert consume(tiny, 1)[0]['idle_seconds'] == 0


def test_fixed_offsets_and_legacy_naive_utc_normalize_without_losing_instants():
    offset = timezone(timedelta(hours=-3))
    rows = [(AT.replace(tzinfo=None), AT+timedelta(seconds=3)),
        ((AT+timedelta(seconds=1)).astimezone(offset), (AT+timedelta(seconds=7)).astimezone(offset))]
    result, gaps = consume(rows, 1)
    assert result['active_seconds'] == 7 and result['windows'] == 1 and gaps == []
    assert result['started_at'] == AT.isoformat()
    assert result['completed_at'] == (AT+timedelta(seconds=7)).isoformat()
    encoded = [[windows._stamp(windows._time(value)) for value in pair] for pair in rows]
    assert consume(encoded, 1)[0] == result


def test_failed_page_preserves_previous_checkpoint_and_emits_no_partial_gaps():
    state = windows.advance(windows.empty(), [interval(10, 20)])['checkpoint']
    before = deepcopy(state)
    with pytest.raises(ValueError, match='not ordered'):
        windows.advance(state, [interval(30, 40), interval(5, 8)])
    assert state == before
    assert windows.result(windows.seal(state))['intervals'] == 1


@pytest.mark.parametrize('change', [dict(protocol=2), dict(protocol=True), dict(sealed=1),
    dict(accepted=True), dict(discarded=-1), dict(closed_windows=2**63),
    dict(closed_seconds=float('nan')), dict(closed_seconds=10**1000), dict(gap_seconds=-1),
    dict(closed_windows=1), dict(closed_seconds=1), dict(gap_seconds=1), dict(last_at=AT.isoformat()),
    dict(extra='unknown checkpoint field')])
def test_bad_or_future_checkpoint_is_rejected_without_rewrite(change):
    state = dict(windows.empty(), **change)
    before = dict(state)
    with pytest.raises(ValueError):
        windows.advance(state, [])
    assert state == before


@pytest.mark.parametrize('page', [[interval(0, 1)]*1001, iter([interval(0, 1)]),
    [True], [(AT,)], [(AT, 'bad timestamp')]])
def test_invalid_or_unbounded_page_never_advances(page):
    state = windows.empty()
    with pytest.raises(ValueError):
        windows.advance(state, page)
    assert state == windows.empty()


def test_partial_results_cannot_be_published_and_finished_stream_cannot_be_extended():
    state = windows.advance(windows.empty(), [interval(0, 1_000_000)])['checkpoint']
    with pytest.raises(ValueError, match='not fully consumed'):
        windows.result(state)
    with pytest.raises(ValueError, match='already sealed'):
        windows.advance(windows.seal(state), [])


def test_large_disjoint_history_has_constant_checkpoint_and_bounded_gap_pages():
    state, count = windows.empty(), 0
    for first in range(0, 20_000, 100):
        page = windows.advance(state, [interval(index*2_000_000, index*2_000_000+1_000_000)
            for index in range(first, first+100)])
        state = json.loads(json.dumps(page['checkpoint']))
        count += len(page['gaps'])
        assert len(json.dumps(state)) < 1024 and len(page['gaps']) <= 100
    result = windows.result(windows.seal(state))
    assert result['intervals'] == result['windows'] == result['active_seconds'] == 20_000
    assert result['idle_seconds'] == count == 19_999


def test_sql_checkpoint_cursor_and_gap_page_commit_rollback_and_resume_together(session):
    # A real transaction/JSON checkpoint test, NOT a claim that the production
    # Root producer, frozen input pages or rollout have already been wired.
    from sqlalchemy import Column, Integer, MetaData, Table, Text, func, select, update
    metadata = MetaData()
    checkpoints = Table('completion_window_checkpoint_fixture', metadata,
        Column('id', Integer, primary_key=True), Column('cursor', Integer, nullable=False),
        Column('checkpoint', Text, nullable=False))
    gaps = Table('completion_window_gap_fixture', metadata,
        Column('left_end', Text, primary_key=True), Column('right_start', Text, nullable=False))
    engine = session.bind
    metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(checkpoints.insert().values(id=1, cursor=0, checkpoint=json.dumps(windows.empty())))
    rows = [interval(start*1_000_000, end*1_000_000) for start, end in ((0, 4), (1, 2), (5, 6), (7, 9), (8, 10))]
    def page(connection, stop, *, fault=False):
        current = connection.execute(select(checkpoints).where(checkpoints.c.id == 1).with_for_update()).mappings().one()
        progress = windows.advance(json.loads(current['checkpoint']), rows[current['cursor']:stop])
        connection.execute(update(checkpoints).where(checkpoints.c.id == 1).values(
            cursor=stop, checkpoint=json.dumps(progress['checkpoint'])))
        if progress['gaps']:
            connection.execute(gaps.insert(), progress['gaps'])
        if fault:
            raise RuntimeError('fixture failure after checkpoint and gap writes')
    with engine.begin() as connection:
        page(connection, 3)
    with engine.connect() as connection:
        before = dict(connection.execute(select(checkpoints)).mappings().one())
        assert connection.scalar(select(func.count()).select_from(gaps)) == 1
    with pytest.raises(RuntimeError, match='fixture failure'):
        with engine.begin() as connection:
            page(connection, 5, fault=True)
    with engine.connect() as connection:
        assert dict(connection.execute(select(checkpoints)).mappings().one()) == before
        assert connection.scalar(select(func.count()).select_from(gaps)) == 1
    with engine.begin() as connection:
        page(connection, 5)
    # New connection, no retained Python accumulator from the previous page.
    with engine.begin() as connection:
        current = connection.execute(select(checkpoints)).mappings().one()
        sealed = windows.seal(json.loads(current['checkpoint']))
        connection.execute(update(checkpoints).where(checkpoints.c.id == 1).values(checkpoint=json.dumps(sealed)))
    with engine.connect() as connection:
        current = connection.execute(select(checkpoints)).mappings().one()
        result = windows.result(json.loads(current['checkpoint']))
        assert current['cursor'] == 5 and result['active_seconds'] == 8 and result['idle_seconds'] == 2
        assert result['intervals'] == 5 and result['windows'] == 3
        assert connection.scalar(select(func.count()).select_from(gaps)) == 2
