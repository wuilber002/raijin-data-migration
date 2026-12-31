"""Keep Raiju progress writes bounded without replaying provider calls."""
from time import sleep

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError


def limit(session):
    if session.get_bind().dialect.name == "postgresql":
        with session.no_autoflush:
            session.execute(text("""SELECT set_config('lock_timeout',
                LEAST(NULLIF(setting::int,0),2000)::text,true)
                FROM pg_settings WHERE name='lock_timeout'"""))


def persist(session, write):
    """Retry only a rolled-back receipt, never an upload or uncertain commit."""
    if session.get_bind().dialect.name != "postgresql":
        write()
    else:
        limit(session)
        for attempt in range(3):
            try:
                with session.begin_nested():
                    write()
                    session.flush()
                break
            except DBAPIError as error:
                if getattr(error.orig, "sqlstate", None) != "55P03" or attempt == 2:
                    raise
                sleep(.1 * (attempt + 1))
    session.commit()
