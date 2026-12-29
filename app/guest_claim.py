"""Isolate slow SQL during optional shared-slot refill, never during delivery."""
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError


class GuestClaimTimeout(Exception):
    """The guest savepoint was rolled back; no item was submitted."""


def bounded(session, claim):
    if session.get_bind().dialect.name != 'postgresql':
        return claim()
    # begin_nested flushes the owner's pending work BEFORE creating the
    # savepoint. Neither errors there nor savepoint release errors are retries.
    with session.begin_nested():
        previous = session.execute(text("""
            SELECT current_setting('statement_timeout'),
                   current_setting('statement_timeout')::interval
        """)).first()
        if not previous[1] or previous[1].total_seconds() > 8:
            session.execute(text("SET LOCAL statement_timeout = '8s'"))
        try:
            result = claim()
        except DBAPIError as exc:
            original = exc.orig
            if (not exc.connection_invalidated
                    and getattr(original, 'sqlstate', None) == '57014'
                    and 'statement timeout' in str(original).lower()):
                raise GuestClaimTimeout from exc
            raise
        session.execute(text("SELECT set_config('statement_timeout', :prior, true)"),
                        {'prior': previous[0]})
        return result
