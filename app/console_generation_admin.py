"""Administrative generation writers participate in the maintenance barrier."""

from contextlib import contextmanager


@contextmanager
def admitted(engine):
    from app import maintenance, console_read_models as rm
    token = maintenance.admit(engine, 'console-consolidator')
    if token is None:
        raise rm.ProjectionUnavailable('A manutenção está ativa; operação de geração suspensa.')
    try:
        yield
    finally:
        maintenance.finish(engine, token, 'console-consolidator')
