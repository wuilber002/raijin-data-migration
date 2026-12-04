"""Explicit administrative writers participate in the maintenance barrier."""

from contextlib import contextmanager


@contextmanager
def admitted(engine, *, component='console-consolidator'):
    from app import maintenance, console_read_models as rm
    token = maintenance.admit(engine, component)
    if token is None:
        raise rm.ProjectionUnavailable('A manutenção está ativa; operação de geração suspensa.')
    try:
        yield
    finally:
        maintenance.finish(engine, token, component)
