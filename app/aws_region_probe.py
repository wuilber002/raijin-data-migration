"""Bounded, reusable read-only regional probe coordination.

Workers never hold database sessions. An abandoned network call keeps its slot
until it actually finishes; returning early cannot create unbounded threads.
"""
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, TimeoutError as FutureTimeout, wait
from threading import BoundedSemaphore
import time

_slots = BoundedSemaphore(2)
_executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix='aws-region-probe')


class ProbeBusy(RuntimeError):
    pass


def run_one(probe, *, timeout_seconds=15):
    """Bound caller wait, retaining capacity while network work continues."""
    if not 0 < timeout_seconds <= 60:
        raise ValueError('Invalid probe deadline')
    if not _slots.acquire(blocking=False):
        raise ProbeBusy('Validações regionais ocupadas; tente novamente.')
    try:
        future=_executor.submit(probe)
    except BaseException:
        _slots.release()
        raise
    future.add_done_callback(lambda _future:_slots.release())
    try:
        return future.result(timeout=timeout_seconds)
    except FutureTimeout:
        future.cancel()
        raise ProbeBusy('Prazo do teste de rota excedido; tente novamente.') from None


def first_success(candidates, probe, *, timeout_seconds=35):
    """Return the first successful (candidate, result), at most two in flight."""
    remaining = iter(candidates)
    active = {}
    last_error = None
    exhausted = False
    if not 0 < timeout_seconds <= 60:
        raise ValueError('Invalid probe deadline')
    deadline = time.monotonic() + timeout_seconds

    def submit_one():
        nonlocal exhausted
        if exhausted:
            return False
        if not _slots.acquire(blocking=False):
            return False
        try:
            candidate = next(remaining)
        except StopIteration:
            exhausted = True
            _slots.release()
            return False
        try:
            future = _executor.submit(probe, candidate)
        except BaseException:
            _slots.release()
            raise
        future.add_done_callback(lambda _future: _slots.release())
        active[future] = candidate
        return True

    submit_one()
    submit_one()
    if not active:
        raise ProbeBusy('Validações regionais ocupadas; tente novamente.')
    while active:
        finished, _ = wait(active, timeout=max(0,deadline-time.monotonic()), return_when=FIRST_COMPLETED)
        if not finished:
            for future in active:
                future.cancel()
            raise RuntimeError('Prazo da validação regional excedido.')
        for future in finished:
            candidate = active.pop(future)
            try:
                result = future.result()
            except RuntimeError as error:
                last_error = error
            else:
                for other in active:
                    other.cancel()
                return candidate, result
        while len(active) < 2 and submit_one():
            pass
    if not exhausted:
        raise ProbeBusy('Validações regionais ocupadas; tente novamente.')
    raise last_error or RuntimeError('Nenhuma rota regional disponível.')
