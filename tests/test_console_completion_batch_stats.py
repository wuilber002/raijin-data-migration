from datetime import timedelta
import json

import pytest

from app import console_completion_batch_stats as stats, console_completion_inputs as inputs
from test_console_completion_inputs import row, AT


def packet(offset=0, workers=0, link=None):
    return inputs.encode('transfer_dispatch_batches', dict(row('transfer_dispatch_batches'),
        started_at=AT+timedelta(microseconds=offset), worker_target=workers, observed_lane_mbps=link))


def test_exact_worker_sum_and_positive_dispatch_rates_not_per_object_measurements():
    rows = [(1, packet(0, 0, None)), (3, packet(1, 5, 1.125)), (4, packet(1, 9, 3.375)),
        (8, packet(2, 0, -100)), (9, packet(3, 0, 0))]
    value = stats.empty()
    for item in rows: value = stats.fold(json.loads(json.dumps(value)), [item])
    assert value == stats.fold(stats.empty(), rows)
    assert value['batches'] == 5
    assert stats.result(value) == dict(samples=2, peak_workers=9, average_workers=7.,
        observed_link_mbps=dict(minimum=1.12, average=2.25, maximum=3.38, samples=2))
    value = stats.fold(value, [(10, packet(4, 2**60+3, 1.))])
    assert value['worker_sum'] == 2**60+17
    assert stats.result(value)['average_workers'] == round((2**60+17)/3, 1)
    assert len(json.dumps(value)) < 2048


def test_no_dispatch_samples_keep_null_link_statistics_and_zero_workers():
    assert stats.result(stats.empty()) == dict(samples=0, peak_workers=0, average_workers=0,
        observed_link_mbps=dict(minimum=None, average=None, maximum=None, samples=0))


@pytest.mark.parametrize('changes', [dict(worker_sum=-1), dict(batches=True), dict(link_sum=float('nan')),
    dict(link_samples=1), dict(peak_workers=1), dict(last_at=AT.isoformat()), dict(last_id=1),
    dict(extra='unsupported'), dict(worker_sum=2**10000), dict(link_sum=2**10000)])
def test_invalid_checkpoints_are_not_converted_to_zero(changes):
    with pytest.raises(ValueError): stats.decode(dict(stats.empty(), **changes))


@pytest.mark.parametrize('bad', [lambda first:[first], lambda _first:[(2, packet(-1, 1, 1))],
    lambda _first:[(True, packet(1))], lambda _first:[(3, {'completion_input_version':9})]])
def test_duplicate_out_of_order_and_future_input_preserve_callers_checkpoint(bad):
    first = (2, packet(0, 5, 2))
    value = stats.fold(stats.empty(), [first])
    saved = dict(value)
    with pytest.raises(ValueError): stats.fold(value, bad(first))
    assert value == saved
