"""Redacted control and lane observations, never dispatch authority."""
from datetime import datetime, timezone

from sqlalchemy import case, func, literal, select, text
from sqlalchemy.exc import SQLAlchemyError

from app.express_sample_contract import previous_dispatch_hold


class GrantConflict(Exception):
    """A bound observation requires inactive controls and no lane reservation."""


def require_inactive(point):
    if previous_dispatch_hold(point) is not False or point.get('multipart_reserved') is not False or any(
            point[kind]['state'] not in ('ABSENT', 'REVOKED') for kind in ('preparation', 'dispatch')):
        raise GrantConflict


def snapshot(connection):
    from app.express_authorization import grants
    from app.express_dispatch_control import dispatch_control, previous_dispatch_held
    from app.express_window_reservation import multipart_reserved

    p, d = grants.c, dispatch_control.c
    now = func.statement_timestamp() if connection.dialect.name == 'postgresql' else datetime.now(timezone.utc)
    anchor = select(literal(1).label('id')).subquery()
    # Revocation cannot settle in-flight work. Even an expired or zero-byte
    # commit reservation holds the lane. Never project identifiers or tokens.
    row = connection.execute(select(
        p.revision, p.proposal.is_(None), d.revision,
        case((d.revoked_at.is_(None), 'UNREVOKED'),
             (d.revoked_at.between(d.issued_at, now), 'REVOKED'),
             else_='UNCONFIRMED'),
        multipart_reserved(), previous_dispatch_held(),
    ).select_from(anchor.outerjoin(grants, p.id == anchor.c.id)
                        .outerjoin(dispatch_control, d.id == anchor.c.id))).one()

    def control(revision, state):
        if revision is None:
            return dict(state='ABSENT', revision=0)
        return dict(state=state, revision=revision)

    result = dict(preparation=control(row[0], 'REVOKED' if row[1] else 'UNREVOKED'),
                  dispatch=control(row[2], row[3]), multipart_reserved=row[4])
    if result['dispatch']['state'] == 'REVOKED':
        result['previous_dispatch_held'] = row[5]
    return result


def observe(engine):
    """One bounded read per capture edge, outside the timed polling loop."""
    if engine is None:
        return None
    try:
        with engine.connect() as connection, connection.begin():
            if connection.dialect.name == 'postgresql':
                connection.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
                connection.execute(text("SET LOCAL statement_timeout = '1500ms'"))
                connection.execute(text("SET LOCAL lock_timeout = '250ms'"))
            return snapshot(connection)
    except SQLAlchemyError:
        return None


def bundle_snapshot(session):
    """Keep runtime metadata usable even on a missing or locked control table."""
    if session is None:
        return None
    try:
        connection = session.connection()
        with connection.begin_nested():
            return snapshot(connection)
    except SQLAlchemyError:
        return None
