from threading import Event, Thread
import pytest

from app import aws_region_probe


def test_fast_route_wins_without_waiting_for_slow_route():
    started, release = Event(), Event()

    def probe(name):
        if name == 'slow':
            started.set()
            assert release.wait(5)
            raise RuntimeError('timeout')
        assert started.wait(5)
        return {'region':'sa-east-1'}

    try:
        route, result = aws_region_probe.first_success(['slow','fast'], probe)
        assert route == 'fast' and result['region'] == 'sa-east-1'
        assert not release.is_set()
    finally:
        release.set()


def test_deadline_returns_without_releasing_a_still_running_probe():
    started,release=Event(),Event()
    def slow(_name):
        started.set()
        assert release.wait(5)
        return {'region':'sa-east-1'}
    try:
        with pytest.raises(RuntimeError,match='Prazo'):
            aws_region_probe.first_success(['slow'],slow,timeout_seconds=.05)
        assert started.is_set() and not release.is_set()
    finally:
        release.set()


def test_timed_out_running_probes_keep_capacity_reserved():
    release=Event();started=[Event(),Event()]
    def slow(index):
        started[index].set()
        assert release.wait(5)
        return index
    def timed_out():
        with pytest.raises(RuntimeError,match='Prazo'):
            aws_region_probe.first_success([0,1],slow,timeout_seconds=.1)
    owner=Thread(target=timed_out)
    try:
        owner.start()
        assert all(event.wait(2) for event in started)
        owner.join(2)
        assert not owner.is_alive()
        with pytest.raises(aws_region_probe.ProbeBusy):
            aws_region_probe.run_one(lambda:None)
    finally:
        release.set();owner.join(2)


def test_manual_probe_deadline_does_not_wait_for_dns_or_release_slot_early():
    release=Event();started=Event()
    def slow():
        started.set()
        assert release.wait(5)
    try:
        with pytest.raises(aws_region_probe.ProbeBusy,match='Prazo'):
            aws_region_probe.run_one(slow,timeout_seconds=.05)
        assert started.is_set() and not release.is_set()
    finally:
        release.set()
