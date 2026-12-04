"""Frozen point-dependency joins match the unmodified source statistics."""

from copy import deepcopy
from datetime import timedelta

import pytest
from sqlalchemy import delete
from sqlalchemy.orm import Session

from app import main, console_completion_inputs as inputs, console_completion_resolve as resolve
from app import console_completion_windows as windows, console_read_models as rm
from test_console_completion_inputs import AT, row, input_model, pricing_postgres


def segment(**values):
    return dict(dict(entity_id=1, queue_item_id=2, wave_id=3, started_at=AT, completed_at=None, bytes_transferred=0), **values)


def contexts(*, elapsed=None, terminal=None):
    # Deliberately different owners/queue wave: original joins are by ID,
    # not by a newly invented ownership-equality condition.
    return dict(queues={2: inputs.encode('transfer_queue_items', dict(row('transfer_queue_items'),
        source_id=10, object_id=4, wave_id=50))},
        objects={4: inputs.encode('objects', dict(row('objects'), source_id=20,
            transfer_elapsed_seconds=elapsed))},
        waves={3: inputs.encode('waves', dict(row('waves'), source_id=30,
            transfer_observed_completed_at=terminal))})


@pytest.mark.parametrize('end,elapsed,terminal,expected', [
    (None, .000007, None, .000007), (None, None, 5, 5),
    (-1, 3, 10, 3), (0, -1, 10, 10), (1, 99, 100, 1),
    (None, 0, None, None), (None, 0, -1, -1),
])
def test_zero_byte_open_and_reversed_intervals_use_exact_original_fallback(end, elapsed, terminal, expected):
    page = [dict(segment(), completed_at=AT+timedelta(seconds=end) if end is not None else None)]
    captured = contexts(elapsed=elapsed, terminal=AT+timedelta(seconds=terminal) if terminal is not None else None)
    before = deepcopy((page, captured))
    assert resolve.references(page, captured['queues']) == dict(objects=[4], waves=[3])
    assert resolve.intervals(page, **captured) == [(AT, AT+timedelta(seconds=expected) if expected is not None else None)]
    assert (page, captured) == before


def test_inner_join_absences_are_not_confused_with_outer_join_absence_or_unloaded_context():
    page, captured = [segment()], contexts(terminal=AT+timedelta(seconds=1))
    captured['objects'][4] = None
    assert resolve.intervals(page, **captured) == [(AT, AT+timedelta(seconds=1))]
    del captured['objects'][4]
    with pytest.raises(inputs.InputUpgradePending, match='not been frozen'):
        resolve.intervals(page, **captured)
    captured['waves'][3] = None
    assert resolve.intervals(page, **captured) == []
    del captured['waves'][3]
    with pytest.raises(inputs.InputUpgradePending): resolve.intervals(page, **captured)
    captured['queues'][2] = None
    assert resolve.intervals(page, **captured) == []
    assert resolve.references(page, captured['queues']) == dict(objects=[], waves=[])
    del captured['queues'][2]
    with pytest.raises(inputs.InputUpgradePending): resolve.intervals(page, **captured)


def test_unknown_dependency_protocol_fails_closed_without_reinterpreting_the_frame():
    captured = contexts(elapsed=1)
    captured['objects'][4]['completion_input_version'] += 1
    before = deepcopy(captured)
    with pytest.raises(inputs.InputUpgradePending): resolve.intervals([segment()], **captured)
    assert captured == before


def test_null_segment_wave_is_excluded_by_inner_join_without_loading_unneeded_parents():
    page = [segment(wave_id=None)]
    assert resolve.references(page, {}) == dict(objects=[], waves=[])
    assert resolve.intervals(page, queues={}, objects={}, waves={}) == []


@pytest.mark.parametrize('change,expected', [
    ({'worker_target': 0, 'completion_throttle_retry': True}, 'worker_unavailable_seconds'),
    ({'completion_throttle_retry': True, 'host_capacity_factor': .5}, 'throttle_retry_seconds'),
    ({'host_capacity_factor': .5}, 'capacity_limited_seconds'),
    ({'completion_marginal_gain': True}, 'capacity_limited_seconds'),
    ({'host_capacity_factor': 0}, 'dispatch_or_lease_seconds'),
    ({'host_capacity_factor': None}, 'dispatch_or_lease_seconds'),
])
def test_idle_decision_precedence_preserves_existing_zero_factor_semantics(change, expected):
    value = dict(row('transfer_dispatch_batches'), worker_target=2,
        completion_throttle_retry=False, completion_marginal_gain=False)
    value.update(change)
    assert resolve.idle_kind(inputs.encode('transfer_dispatch_batches', value)) == expected
    assert resolve.idle_kind(None) == 'dispatch_or_lease_seconds'


@pytest.mark.parametrize('bad_page', [iter([]), [None], [dict(segment(), queue_item_id=True)],
    [dict(segment(), started_at=None)], [segment()]*1001])
def test_malformed_or_unbounded_pages_are_rejected_without_partial_results(bad_page):
    with pytest.raises(ValueError): resolve.intervals(bad_page, **contexts())


def test_page_join_plus_resumable_union_matches_the_full_original_source_report(input_model):
    with Session(input_model) as session:
        session.execute(delete(main.TransferLaneSegment))
        for identity, start, end, size in ((1, 0, None, 0), (2, 1, 2, 100), (3, 3, 2, 0)):
            session.add(main.TransferLaneSegment(id=identity, source_id=1, wave_id=1, queue_item_id=1,
                started_at=AT+timedelta(seconds=start), completed_at=AT+timedelta(seconds=end) if end is not None else None,
                bytes_transferred=size))
        session.commit()
        expected = main.source_completion_statistics(session, session.get(main.Source, 1), completed=True)
        # Frozen packets below are read at this single fixture point. This
        # test proves resolution semantics, not the pending durable-context
        # frame's concurrent mutation/fence guarantee.
        segments = [dict(entity_id=entity.id, queue_item_id=entity.queue_item_id, wave_id=entity.wave_id,
            started_at=entity.started_at, completed_at=entity.completed_at, bytes_transferred=entity.bytes_transferred)
            for entity in session.query(main.TransferLaneSegment).order_by(main.TransferLaneSegment.started_at, main.TransferLaneSegment.id)]
    with input_model.connect() as connection:
        values = rm._payloads(connection, [dict(entity_type=kind, entity_id=1)
            for kind in ('objects', 'waves', 'transfer_queue_items')])
    captured = {name: {1: values[(kind, 1)]} for name, kind in (
        ('objects', 'objects'), ('waves', 'waves'), ('queues', 'transfer_queue_items'))}
    state = windows.empty()
    for entry in segments:
        state = windows.advance(state, resolve.intervals([entry], **captured))['checkpoint']
    actual = windows.result(windows.seal(state))
    assert actual['active_seconds'] == expected['transfer']['actual_seconds'] == 1
    assert actual['idle_seconds'] == expected['idle']['transfer_lane_seconds']
    assert actual['windows'] == expected['evidence']['transfer_windows'] == 3
