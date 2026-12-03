"""Batch recovery inside Root's admitted transaction and shared page budget.

Only an explicitly prepared namespace participates. The separate admitted
activation protocol installs physical producers; this lane never does DDL.
Neither activation nor recovery certifies comparison/public-report coverage.
"""

import time

from sqlalchemy import select

from app import console_batch_capture as capture, console_batch_recovery as recovery

HINTS = {capture.ATTEMPT_HINT: 'attempt', capture.WAVE_HINT: 'wave', capture.OBJECT_HINT: 'object'}
KINDS = frozenset((capture.RESULTS, *HINTS))


def checkpoint(connection, current):
    return connection.execute(select(recovery.bootstrap).where(
        recovery.bootstrap.c.tenant_id == current['tenant_id'])).mappings().first()


def work_pending(connection, current):
    row = checkpoint(connection, current)
    return bool(row and (not row['enumerated'] or not row['references_done'] or connection.execute(select(recovery.jobs.c.owner_id).where(
        recovery.jobs.c.tenant_id == current['tenant_id']).limit(1)).first() is not None))


def pending(connection, current):
    """Owner EOF is not enough: the final emitted result page must commit too."""
    if checkpoint(connection, current) is None:
        return False
    if work_pending(connection, current):
        return True
    from app import console_capture_namespace as inbox
    return any(inbox.pending(connection, current['tenant_id'], entity_type=kind) for kind in sorted(KINDS))


def request_hint(connection, current, kind, identity, at):
    if kind not in HINTS:
        raise ValueError('Unknown Batch owner hint')
    if checkpoint(connection, current) is None:
        # Never acknowledge a producer notification before its namespace has
        # the explicit recovery intent needed to preserve and consume it.
        raise ValueError('Batch recovery has not been prepared for this namespace')
    recovery.request(connection, current, HINTS[kind], identity, at)


def advance(connection, current, at, limit, *, deadline):
    """One fair, charged page. EOF/metadata work also consumes a budget unit."""
    if type(limit) is not int or not 0 <= limit <= recovery.MAX_PAGE:
        raise ValueError('Invalid shared Batch recovery budget')
    if not limit or time.monotonic() >= deadline:
        return 0
    row = checkpoint(connection, current)
    if row is None:
        return 0
    recovery._owned(connection, current)
    # A large wave catalog and a hot attempt must not postpone one another.
    version = int(current['version'])
    # Reserved one-entity turns occur at 4 mod 8. Their parity alone is always
    # even: mix the cycle number too, or a large bootstrap would starve owners
    # despite appearing fair in ordinary multi-entity units.
    lanes = ('owners', 'bootstrap') if (version+version//8) % 2 else ('bootstrap', 'owners')
    for lane in lanes:
        if time.monotonic() >= deadline:
            return 0
        if lane == 'bootstrap':
            used = (recovery.advance_bootstrap(connection, current, at, limit, deadline=deadline)
                    if not row['enumerated'] else recovery.advance_reference_bootstrap(
                        connection, current, at, limit, deadline=deadline) if not row['references_done'] else 0)
        else:
            used = recovery.advance(connection, current, at, limit, deadline=deadline)
        if used:
            if not 0 < used <= limit:
                raise RuntimeError('Batch recovery exceeded its shared budget')
            return used
    return 0


def clone_intent(connection, active, candidate):
    """Copy opt-in intent, not data, cursors, or a premature readiness claim."""
    if checkpoint(connection, active) is not None:
        connection.execute(recovery.bootstrap.insert().values(tenant_id=candidate['tenant_id'],
            source_cursor=0, cursor_id=0, ceiling_id=None, enumerated=False))


def diagnostics(connection, current):
    from app import console_batch_activation as activation
    row = checkpoint(connection, current)
    if row is None:
        return {'configured': False, 'publication_ready': False}
    owners = list(connection.execute(select(recovery.jobs).where(
        recovery.jobs.c.tenant_id == current['tenant_id']).order_by(
            recovery.jobs.c.last_served_at, recovery.jobs.c.owner_type, recovery.jobs.c.owner_id)
        .limit(21)).mappings())
    physical = activation.ready(connection, current)
    return dict(configured=True, publication_ready=False, capture_ready=physical,
        blocked_reason='BATCH_COMPARISON_PENDING' if physical else 'BATCH_CAPTURE_AND_COMPARISON_PENDING', bootstrap=dict(row),
        pending=pending(connection, current),
        owners=[dict(value) for value in owners[:20]], owners_more=len(owners) > 20)
