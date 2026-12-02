"""Private namespace selection for an isolated replacement projection.

There is no request parameter or tenant ID setter here. Public readers always
use slot 1. Only the existing consolidator may enter the fixed candidate slot;
the replacement must not change public flags or broadcast publications.
"""

from contextlib import contextmanager
from contextvars import ContextVar

_slot = ContextVar("console_generation_control_slot", default=1)


def slot():
    return _slot.get()


def require_active():
    if slot() != 1:
        raise ValueError("This operation requires the active projection context")


@contextmanager
def candidate():
    token = _slot.set(2)
    try:
        yield
    finally:
        _slot.reset(token)
