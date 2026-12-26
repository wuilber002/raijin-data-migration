"""Supply only the runtime grant in isolated pre-existing scheduler simulations."""
from app import express_dispatch_control


def grant_dispatch(monkeypatch):
    monkeypatch.setattr(express_dispatch_control, 'active_revision', lambda session, **options: 1)


def grant_in_child():
    """Only for fresh, disposable worker processes using fake cloud clients."""
    express_dispatch_control.active_revision = lambda session, **options: 1
