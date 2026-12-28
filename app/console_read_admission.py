"""Transaction-owned slots for legacy console aggregates.

This is an admission guard, not a durable preparation queue or a result cache.
PostgreSQL owns the locks until the query transaction ends even if the HTTP
client disconnects. A busy caller gets a pending response and does no work.
"""

import hashlib

from sqlalchemy import select, text
from fastapi import HTTPException
from starlette.responses import JSONResponse

# Two-int advisory namespaces are distinct from single-bigint advisory keys.
# 824119 is reserved by the Shin source admission protocol.
_FAMILY_NAMESPACE = {'operations': 824140, 'observability': 824141, 'waves': 824143, 'source-summary': 824144,
                     'tasks': 824145, 'events': 824146, 'sources': 824147, 'project-summary': 824148,
                     'project-waves': 824149, 'project-catalog': 824150,
                     'active-operations': 824151, 'transfer-queue': 824152,
                     'deep-audits': 824153, 'discovery-queue': 824154,
                     'flight-source': 824155, 'flight-project': 824156,
                     'flight-run': 824157, 'flight-global': 824158, 'observability-details': 824159,
                     'inventory': 824160, 'operational-alerts': 824161,
                     'project-closure-preview': 824162, 'source-project-eligibility': 824163,
                     'pipeline-history': 824164, 'wave-configurations': 824165, 'restore-monitor': 824166,
                     'copy-retry-preview': 824167, 'executive-report-catalog': 824168,
                     'executive-report-configurations': 824169,
                     'oci-bucket-catalog': 824170, 'aws-connection-catalog': 824171,
                     'aws-regional-profiles': 824172, 'aws-connection-roles': 824173,
                     'aws-region-reference': 824174, 'backup-configuration': 824175,
                     'backup-bucket-catalog': 824176, 'admin-users': 824177, 'admin-web-bind': 824178,
                     'transfer-throughput-history': 824179, 'export-capabilities': 824180,
                     'export-list': 824181, 'export-status': 824182, 'wave-cost': 824183,
                     'source-cost': 824184, 'wave-report-failures': 824185,
                     'wave-report-archive': 824186, 'wave-report-reasons': 824187,
                     'configuration-waves': 824188, 'task-detail': 824189, 'aws-auth-blocks': 824190,
                     'admin-sessions': 824200, 'admin-session-history': 824201,
                     'admin-active-sessions': 824202, 'admin-auth-audit': 824203,
                     'admin-security-summary': 824204, 'import-preview': 824205,
                     'aws-secret-catalog': 824206, 'aws-permissions-report': 824207,
                     'discovery-changes': 824208, 'transfer-file-history': 824209, 'wave-objects': 824210,
                     'wave-audit-preview': 824211, 'source-audit-preview': 824212,
                     'pipeline-recovery-preview': 824213, 'wave-plan-preview': 824214,
                     'source-completion': 824215, 'source-throughput': 824216,
                     'project-archive-preview': 824217, 'wave-reprocess-preview': 824218,
                     'wave-report': 824219}
_SLOT_NAMESPACE = 824142
_SLOTS = (0, 1)
# CASE preserves lock order and short-circuits volatile calls. A plain
# boolean combination would allow the planner to reorder acquisitions.
_ADMIT = text("""
    SELECT CASE
        WHEN NOT pg_try_advisory_xact_lock(CAST(:family AS integer), CAST(:scope AS integer)) THEN false
        WHEN pg_try_advisory_xact_lock(CAST(:slots AS integer), CAST(:first AS integer)) THEN true
        ELSE pg_try_advisory_xact_lock(CAST(:slots AS integer), CAST(:second AS integer))
    END
""")
# Stable keys: adding an indicator must not rename locks used by older readers.
OBSERVABILITY_DETAIL_SCOPES = {'disk_space': 1, 'failed_tasks': 2, 'failures_24h': 3,
    'multipart_checkpoints': 4, 'repeated_failures': 5, 'restore_deadlines': 6,
    'restore_expiry': 7, 'retrying_tasks': 8, 'stalled_transfers': 9}


def _scope_key(scope_id):
    """Keep existing locks stable and map larger PostgreSQL IDs safely.

    A hash collision only serializes two unrelated contexts; it cannot let
    two readers of the same context through. Global slot locks are unchanged.
    """
    if type(scope_id) is not int or not 0 <= scope_id < 2**63:
        raise ValueError('Invalid managed console read context')
    if scope_id < 2**31:
        return scope_id
    return int.from_bytes(hashlib.sha256(str(scope_id).encode('ascii')).digest()[:4], 'big') & 0x7fffffff


def try_admit(session, family, scope_id=0):
    """Reserve one global slot and the requested context for this transaction."""
    if family not in _FAMILY_NAMESPACE:
        raise ValueError('Invalid managed console read context')
    key = _scope_key(scope_id)
    bind = session.get_bind() if hasattr(session, 'get_bind') else session
    if bind.dialect.name != 'postgresql':
        # SQLite is a local/test adapter, not the production concurrency fence.
        return True
    first, second = _SLOTS
    return bool(session.scalar(_ADMIT, {
        'family': _FAMILY_NAMESPACE[family], 'scope': key,
        'slots': _SLOT_NAMESPACE, 'first': first, 'second': second,
    }))


def pending():
    return JSONResponse(status_code=202,
        content={'raijin_async_read': {'state': 'WAITING', 'retry_after_seconds': 5}},
        headers={'Retry-After': '5', 'X-Raijin-Async-State': 'WAITING', 'Cache-Control': 'no-store'})


def _durable_preparation_pending(session, family, scope_id):
    """Require a queued unit or an unfinished bounded bootstrap for this scope."""
    from app import console_read_facts as facts, console_read_models as models, console_read_panels as panels
    connection=session.connection()
    current=models.state(connection)
    if (not current['capture_enabled'] or current['state'] not in {'BUILDING','SHADOW'}
            or current['consecutive_failures'] or models._age(current['updated_at'])>60):
        return False
    job=connection.execute(select(facts.panel_jobs.c.attempts,facts.panel_jobs.c.error_code).where(
        facts.panel_jobs.c.tenant_id==current['tenant_id'],facts.panel_jobs.c.family==family,
        facts.panel_jobs.c.scope_id==scope_id)).first()
    if job is not None:
        if family == 'wave-cost':
            return job.attempts == 0 and job.error_code in {None, 'COST_PENDING'}
        return job.attempts==0 and job.error_code in {None,'MEMBERSHIP_PENDING','EVENT_RECOVERY_PENDING','ARCHIVE_PENDING'}
    # Wave bootstrap does not enqueue costs; only a matching cost job proves work.
    if family == 'wave-cost':
        return False
    if not current['baseline_complete']:
        return True
    bootstrap=connection.execute(select(facts.panel_bootstrap).where(
        facts.panel_bootstrap.c.tenant_id==current['tenant_id'])).mappings().first()
    if bootstrap is None:
        return True
    if family in {'waves','source-summary','source-summary-light'} and not bootstrap['sources_done'] and scope_id>bootstrap['source_cursor']:
        return True
    if family in {'operations','project-summary','discovery-queue','deep-audits','active-operations','transfer-queue'} and scope_id and not bootstrap['projects_done'] and scope_id>bootstrap['project_cursor']:
        return True
    return panels.automatic_repair_eligible(connection,current,family,scope_id)


def read_projection(session, family, scope_id=0, *, managed=False, wave_page=None):
    """Wait for an existing durable publication without starting a second job.

    Only PREPARING or a verified publication race is retryable. Corrupt projections,
    scope errors, authorization failures and ordinary 503s remain failures.
    """
    from app import console_read_panels
    try:
        if wave_page is not None:
            return console_read_panels.read(session, family, scope_id, wave_page=wave_page)
        return console_read_panels.read(session, family, scope_id)
    except HTTPException as error:
        if (managed and family in console_read_panels.GLOBAL_OPERATIONAL_PANELS and error.status_code == 409
                and (error.headers or {}).get('X-Raijin-Error-Code') == 'PANEL_PUBLICATION_CHANGED'):
            return pending()
        if (managed and family == 'waves' and wave_page is not None and error.status_code == 409
                and (error.headers or {}).get('X-Raijin-Error-Code') == 'WAVE_PUBLICATION_CHANGED'):
            return pending()
        state=next((value for name,value in (error.headers or {}).items()
                    if name.lower()=='x-raijin-projection-state'),None)
        if managed and error.status_code==503 and state=='PREPARING':
            if _durable_preparation_pending(session,family,scope_id):
                return pending()
            raise HTTPException(503,detail='Preparação persistida indisponível; verifique o consolidador e o diagnóstico.',
                                headers={'Cache-Control':'no-store','X-Raijin-Error-Code':'PROJECTION_PREPARATION_UNAVAILABLE'}) from None
        if managed and error.status_code==503 and state=='ERROR':
            # Preserve legacy retry hints only for unmanaged callers.
            headers = {k: v for k, v in error.headers.items()
                       if k.lower() not in {'retry-after', 'cache-control', 'x-raijin-error-code'}}
            raise HTTPException(error.status_code,detail=error.detail,
                headers={**headers, 'Cache-Control': 'no-store',
                         'X-Raijin-Error-Code':'PROJECTION_PREPARATION_UNAVAILABLE'}) from None
        raise
