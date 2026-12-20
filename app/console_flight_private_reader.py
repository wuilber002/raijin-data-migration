"""Opt-in, exact-scope flight board. No automatic enrollment or rollout."""
from sqlalchemy import inspect, select

from app import console_flight_private_publications as publications


# Never forward exception text (it may contain SQL or data from a payload).
_READ_FAILURES = frozenset({
    'FLIGHT_CAPTURE_INCOMPLETE',
    'FLIGHT_PRIVATE_PUBLICATION_ROOT_PENDING',
    'FLIGHT_PRIVATE_PUBLICATION_ORIGINAL_PENDING',
    'FLIGHT_PRIVATE_PUBLICATION_UNAVAILABLE',
    'FLIGHT_PRIVATE_PUBLICATION_CHANGED',
    'FLIGHT_PRIVATE_PUBLICATION_STALE',
    'FLIGHT_PRIVATE_PUBLICATION_OWNER_NOT_READY',
    'FLIGHT_PRIVATE_READER_CHANGED',
    'FLIGHT_PRIVATE_READER_DISABLED',
})


FAMILIES = {
    'GLOBAL': 'flight-global',
    'SOURCE': 'flight-source',
    'RUN': 'flight-run',
    'PROJECT': 'flight-project',
}


def _scope(*, source_id=None, run_id=None, project_id=None):
    scope_type, scope_id, arguments = publications._arguments(
        source_id=source_id, run_id=run_id, project_id=project_id)
    return FAMILIES[scope_type], scope_id, arguments


def _flag(connection, current, family, scope_id, *, check_capture=False):
    from app import console_read_models as rm
    query = select(rm.routes)
    if check_capture:
        # Only the activation kind matters here. Avoid loading all cohort
        # members or relying on a transaction-cached scope at READ COMMITTED.
        activation = rm.scopes.activation
        query = query.add_columns(select(activation.c.kind).where(
            activation.c.tenant_id == current['tenant_id']).scalar_subquery().label('capture_kind'))
    row = connection.execute(query.where(
        rm.routes.c.tenant_id == rm.route_owner(current),
        rm.routes.c.route == family,
        rm.routes.c.scope_id == scope_id)).mappings().first()
    if check_capture and row is not None and (row['capture_kind'] not in (None, 'ALL')
            or current['state'] != 'SHADOW' or rm._health(current, None)['availability'] != 'AVAILABLE'):
        raise rm.ProjectionUnavailable('FLIGHT_CAPTURE_INCOMPLETE')
    return row


def enabled(connection, current, *, source_id=None, run_id=None,
            project_id=None):
    """Exact policy only: no global inheritance across scope kinds."""
    family, scope_id, _arguments = _scope(source_id=source_id, run_id=run_id,
        project_id=project_id)
    row = _flag(connection, current, family, scope_id)
    return bool(row and row['enabled'])


def payload(connection, current, *, now, source_id=None, run_id=None,
            project_id=None, observation=None, check_capture=False):
    """Read only one enabled protected point and recheck policy afterward."""
    from app import console_read_models as rm

    family, scope_id, arguments = _scope(source_id=source_id, run_id=run_id,
        project_id=project_id)
    before = _flag(connection, current, family, scope_id, check_capture=check_capture)
    if not before or not before['enabled']:
        raise rm.ProjectionUnavailable('FLIGHT_PRIVATE_READER_DISABLED')
    result = publications.load(connection, current, now=now,
                               observation=observation, **arguments)
    latest = rm.state(connection)
    after = _flag(connection, latest, family, scope_id, check_capture=check_capture)
    if (any(latest[field] != current[field] for field in (
            'state', 'capture_enabled', 'baseline_complete', 'consecutive_failures')
            if field in current)
            or (latest['tenant_id'], latest['generation'], latest['version'])
            != (current['tenant_id'], current['generation'], current['version'])
            or after is None or dict(after) != dict(before)
            or not after['enabled']):
        raise rm.ProjectionUnavailable('FLIGHT_PRIVATE_READER_CHANGED')
    return result


def read(session, *, now, source_id=None, run_id=None, project_id=None):
    """Return None only for legacy requests, never for a failed promoted read."""
    from fastapi import HTTPException
    from app import console_read_models as rm, console_read_panels as panels

    if panels.current(session) is not None or session.info.get('console_projection_validation'):
        return None
    # Legacy source + run denotes an intersection, not either exact scope.
    if source_id is not None and run_id is not None:
        return None
    if any(value is not None and (type(value) is not int or not 0 < value < 2**63)
           for value in (source_id, run_id, project_id)):
        return None
    family, identity, arguments = _scope(source_id=source_id, run_id=run_id,
                                         project_id=project_id)
    connection = session.connection()
    if (not inspect(connection).has_table(rm.control.name)
            or not rm.route_enabled(connection, family, identity)):
        return None
    try:
        current = rm.state(connection)
        info = {}
        result = payload(connection, current, now=now, observation=info, check_capture=True, **arguments)
        panels.note_http_read(info)
        return result
    except (rm.ProjectionUnavailable, ValueError) as error:
        reason = error.args[0] if len(error.args) == 1 else None
        if type(reason) is not str or reason not in _READ_FAILURES:
            reason = 'FLIGHT_READ_UNAVAILABLE'
        raise HTTPException(status_code=503,
            detail='Timeline consolidada indisponível. Tente atualizar novamente.',
            headers={'Retry-After': '5', 'X-Raijin-Error-Code': reason,
                     'Cache-Control': 'no-store'}) from error


def notify_publication(connection, current, scope_type, scope_id):
    """Only an explicitly enabled scope can advertise a committed board."""
    from app import console_read_models as rm
    from sqlalchemy import text
    if connection.dialect.name != 'postgresql' or rm.generation_context.slot() != 1:
        return
    family = FAMILIES[scope_type]
    flag = _flag(connection, current, family, scope_id)
    if flag and flag['enabled']:
        payload = rm.dumps(dict(kind='FLIGHT_BOARD_PUBLISHED', family=family,
                                scope_id=str(scope_id), version=str(current['version'])))
        connection.execute(text("SELECT pg_notify('raijin_console_change', :payload)"),
                           dict(payload=payload))


def configure(connection, current, *, promote=False, demote=False,
              source_id=None, run_id=None, project_id=None):
    """Change one exact policy inside the caller's admitted transaction."""
    from app import console_read_models as rm
    from app import console_wave_report_gate as gate

    if (connection.get_transaction() is None or type(promote) is not bool
            or type(demote) is not bool or promote and demote):
        raise ValueError('Invalid private flight reader rollout')
    family, scope_id, arguments = _scope(source_id=source_id, run_id=run_id,
        project_id=project_id)
    if demote:
        gate._write_flag(connection, current, family, scope_id, False)
        return {'family': family, 'scope_id': scope_id, 'enabled': False,
                'promoted': False}
    pointer, owner = publications.authorized(connection, current, **arguments)
    identity = (dict(pointer), owner['generation'],
                publications._material(owner))
    if promote:
        gate._write_flag(connection, current, family, scope_id, True,
                         verified=True)
    final_pointer, final_owner = publications.authorized(
        connection, current, **arguments)
    if identity != (dict(final_pointer), final_owner['generation'],
                    publications._material(final_owner)):
        raise rm.ProjectionUnavailable('FLIGHT_PRIVATE_READER_PROOF_CHANGED')
    row = _flag(connection, current, family, scope_id)
    if promote:
        notify_publication(connection, current, pointer['scope_type'], scope_id)
    return {'family': family, 'scope_id': scope_id,
            'enabled': bool(row and row['enabled']), 'promoted': promote,
            'scope_generation': pointer['scope_generation'],
            'material_generation': pointer['material_generation']}


def configure_reader(engine, *, promote=False, demote=False, source_id=None,
                     run_id=None, project_id=None):
    """Explicit administrative wrapper; not registered or called by HTTP."""
    from app import console_read_models as rm
    from app import console_wave_report_gate as gate

    rm.generation_context.require_active()
    with gate._writer(engine) as connection:
        return configure(connection, rm.state(connection), promote=promote,
            demote=demote, source_id=source_id, run_id=run_id,
            project_id=project_id)
