"""Supply only the runtime grant in isolated pre-existing scheduler simulations."""
from datetime import datetime, timezone

from app import express_dispatch_control


def _simulated_window(session, **options):
    return express_dispatch_control.DispatchWindow(1, datetime.max.replace(tzinfo=timezone.utc))


def grant_dispatch(monkeypatch):
    monkeypatch.setattr(express_dispatch_control, 'active_window', _simulated_window)


def grant_in_child():
    """Only for fresh, disposable worker processes using fake cloud clients."""
    express_dispatch_control.active_window = _simulated_window
