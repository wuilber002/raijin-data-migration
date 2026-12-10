"""Moderate I/O feedback is time based, not multiplied by metadata turns."""
import json
from threading import Event
import pytest
from app import console_read_worker as worker,host_resources
from test_console_read_worker import resource_sample


class Clock:
    value=0.
    def __call__(self):return self.value


def test_short_io_spike_never_halves_packet_or_earns_growth():
    clock=Clock();adaptive=worker.AdaptiveBatch(worker.Budget(),clock=clock)
    for index in range(50):
        clock.value=index*.05
        assert adaptive.choose(resource_sample(io_wait_ratio=.18))==200
        adaptive.observe(dict(processed=200),.1,resource_sample(io_wait_ratio=.18))
    assert adaptive.fast==0 and adaptive.decision=='IO_OBSERVING'
    clock.value=2.5
    adaptive.choose(resource_sample())
    clock.value=10
    assert adaptive.choose(resource_sample(io_wait_ratio=.18))==200


@pytest.mark.parametrize('step',[.01,.05,.25,1.])
def test_sustained_io_reduces_at_most_once_per_five_seconds(step):
    clock=Clock();adaptive=worker.AdaptiveBatch(worker.Budget(),clock=clock)
    reductions=[]
    for index in range(round(14/step)+1):
        clock.value=round(index*step,6)
        adaptive.choose(resource_sample(io_wait_ratio=.18))
        if adaptive.decision=='IO_BACKOFF':reductions.append(clock.value)
    assert reductions==[3.,8.,13.]
    assert adaptive.size==25


def test_missing_sample_breaks_sustained_pressure_and_never_grows():
    clock=Clock();adaptive=worker.AdaptiveBatch(worker.Budget(),clock=clock)
    adaptive.choose(resource_sample(io_wait_ratio=.18));clock.value=2
    adaptive.choose(None);clock.value=3
    assert adaptive.choose(resource_sample(io_wait_ratio=.18))==200
    clock.value=5.9
    assert adaptive.choose(resource_sample(io_wait_ratio=.18))==200
    assert adaptive.fast==0


@pytest.mark.parametrize('sample',[
    resource_sample(io_wait_ratio=.35),resource_sample(load_ratio=.65),
    resource_sample(own_used_bytes=900*1024**2),
])
def test_hard_pressure_bypasses_moderate_io_timer(sample):
    clock=Clock();adaptive=worker.AdaptiveBatch(worker.Budget(),clock=clock)
    assert adaptive.choose(sample)==100
    assert adaptive.decision=='HARD_RESOURCE_BACKOFF'


def test_admission_io_pause_and_resume_watermarks_are_unchanged():
    assert host_resources.pressure(resource_sample(io_wait_ratio=.35))=='RESOURCE_PRESSURE_IO'
    assert host_resources.pressure(resource_sample(io_wait_ratio=.20),resuming=True)=='RESOURCE_PRESSURE_IO'
    assert host_resources.pressure(resource_sample(io_wait_ratio=.19),resuming=True) is None


@pytest.mark.parametrize('resource',[False,True])
def test_external_rollback_or_resource_pause_clears_the_moderate_io_sequence(resource):
    clock=Clock();adaptive=worker.AdaptiveBatch(worker.Budget(),clock=clock)
    adaptive.choose(resource_sample(io_wait_ratio=.18));clock.value=2
    adaptive.reduce(resource=resource)
    held_size=adaptive.size
    clock.value=3
    assert adaptive.choose(resource_sample(io_wait_ratio=.18))==held_size
    clock.value=5.9
    assert adaptive.choose(resource_sample(io_wait_ratio=.18))==held_size
    clock.value=6
    assert adaptive.choose(resource_sample(io_wait_ratio=.18))==max(1,held_size//2)


def test_decision_telemetry_accepts_only_fixed_codes(capsys):
    telemetry=worker.Telemetry('producer')
    for decision in ['IO_OBSERVING','IO_BACKOFF','IO_COOLDOWN','https://private/p/secret']:
        telemetry.record(dict(processed=0),.1,batch_decision=decision)
    telemetry.emit(force=True)
    payload=capsys.readouterr().out
    assert 'secret' not in payload
    assert json.loads(payload.split('telemetry: ')[1])['adaptive_batch']['decisions']==dict(
        IO_OBSERVING=1,IO_BACKOFF=1,IO_COOLDOWN=1)


def test_actual_loop_maintenance_gap_clears_io_duration_and_growth_credit(monkeypatch):
    adaptive=worker.AdaptiveBatch(worker.Budget(),clock=Clock())
    adaptive.io_since,adaptive.fast=0.,1
    monkeypatch.setattr(worker,'AdaptiveBatch',lambda _budget:adaptive)
    monkeypatch.setattr(worker.maintenance,'admit',lambda *_a,**_k:None)
    stop=Event()
    worker.start(object(),mode='producer',blocking=True,stop=stop,boundary=lambda _state:stop.set())
    assert adaptive.io_since is None and adaptive.fast==0
