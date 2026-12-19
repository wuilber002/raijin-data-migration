"""Inactive, exact-scope rollout gate for the protected flight board.

This module is intentionally not registered in the HTTP route or the generic
reader catalogue.  It defines the final read/rollback contract so rollout can
be tested before any request is allowed to select it.
"""
from sqlalchemy import select

from app import console_flight_private_publications as publications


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


def _flag(connection, current, family, scope_id):
    from app import console_read_models as rm
    return connection.execute(select(rm.routes).where(
        rm.routes.c.tenant_id == rm.route_owner(current),
        rm.routes.c.route == family,
        rm.routes.c.scope_id == scope_id)).mappings().first()


def enabled(connection, current, *, source_id=None, run_id=None,
            project_id=None):
    """Exact policy only: no global inheritance across scope kinds."""
    family, scope_id, _arguments = _scope(source_id=source_id, run_id=run_id,
        project_id=project_id)
    row = _flag(connection, current, family, scope_id)
    return bool(row and row['enabled'])


def payload(connection, current, *, now, source_id=None, run_id=None,
            project_id=None):
    """Read only one enabled protected point and recheck policy afterward."""
    from app import console_read_models as rm

    family, scope_id, arguments = _scope(source_id=source_id, run_id=run_id,
        project_id=project_id)
    before = _flag(connection, current, family, scope_id)
    if not before or not before['enabled']:
        raise rm.ProjectionUnavailable('FLIGHT_PRIVATE_READER_DISABLED')
    result = publications.load(connection, current, now=now, **arguments)
    latest = rm.state(connection)
    after = _flag(connection, latest, family, scope_id)
    if ((latest['tenant_id'], latest['generation'], latest['version'])
            != (current['tenant_id'], current['generation'], current['version'])
            or after is None or dict(after) != dict(before)
            or not after['enabled']):
        raise rm.ProjectionUnavailable('FLIGHT_PRIVATE_READER_CHANGED')
    return result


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
