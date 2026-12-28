"""Small, metadata-only diagnostic of global asynchronous panel readers.

This never reads snapshot bodies, starts preparation, changes route flags or
scans operational inventory. Observations are not a consistency certificate.
"""
from sqlalchemy import select

from app import console_read_facts as facts, console_read_models as models

FAMILIES=models.panels.GLOBAL_OPERATIONAL_PANELS
ERRORS=frozenset(('MEMBERSHIP_PENDING','EVENT_RECOVERY_PENDING','ARCHIVE_PENDING',
    'PIPELINE_INPUT_PENDING','FLIGHT_BOARD_INPUT_PENDING','STATEMENT_CANCELED',
    'LOCK_NOT_AVAILABLE','COST_PENDING'))


def _error(value):
    return None if value is None else value if value in ERRORS else 'OTHER'


def _reader_policies(connection, control):
    """Include explicit project opt-outs even when no snapshot or job exists."""
    flags = models.routes.c
    families = (*models.panels.PROJECT_OPERATIONAL_PANELS, 'restore-monitor')
    # The route journal is keyed by logical owner, route and scope. Bound the
    # overrides separately: a truncated list cannot prove global inheritance.
    limit = 300
    rows = connection.execute(select(flags.route, flags.scope_id, flags.enabled).where(
        flags.tenant_id == models.route_owner(control), flags.route.in_(families),
        flags.scope_id > 0).order_by(flags.route, flags.scope_id).limit(limit+1)).all()
    return dict(truncated=len(rows)>limit, items=[
        dict(family=row.route, project_id=row.scope_id, policy='ON' if row.enabled else 'OFF')
        for row in rows[:limit]])


def _project_panels(connection, control, observed_at):
    # Two bounded metadata queries include missing snapshots and
    # projects with no queued job. Never fetch JSON bodies or inventory.
    saved, jobs = models.snapshots.c, facts.panel_jobs.c
    tenant = control['tenant_id']
    families = models.panels.PROJECT_OPERATIONAL_PANELS
    limit = 50
    points = select(saved.scope_id, saved.scope_type, saved.version, saved.computed_at,
        saved.generation, saved.contract_version).where(saved.tenant_id == tenant,
        saved.scope_type.in_(['ui/'+f for f in families]), saved.scope_id > 0)
    queued = select(jobs.scope_id, jobs.family, jobs.queued_at, jobs.requested_version,
        jobs.attempts, jobs.error_code).where(jobs.tenant_id == tenant,
        jobs.family.in_(families), jobs.scope_id > 0)
    rows = {}
    for point in connection.execute(points.order_by(saved.scope_id, saved.scope_type).limit(limit+1)):
        rows[point.scope_id,point.scope_type[3:]] = dict(snapshot_version=point.version,
            snapshot_computed_at=point.computed_at, snapshot_generation_matches=point.generation==control['generation'],
            snapshot_contract_matches=point.contract_version==models.CONTRACT_VERSION)
    for job in connection.execute(queued.order_by(jobs.scope_id,jobs.family).limit(limit+1)):
        rows.setdefault((job.scope_id,job.family),{}).update(requested_version=job.requested_version,
            pending_seconds=max(0,int((observed_at-facts.timestamp(job.queued_at)).total_seconds())),
            attempts=job.attempts,error_code=_error(job.error_code))
    return dict(truncated=len(rows)>limit, items=[
        dict(project_id=project, family=family, **rows[project,family])
        for project,family in sorted(rows)[:limit]])


def snapshot(session):
    connection=session.connection()
    control=connection.execute(select(models.control.c.tenant_id,models.control.c.capture_tenant_id,
        models.control.c.capture_enabled,models.control.c.baseline_complete,models.control.c.state,
        models.control.c.generation,models.control.c.version,models.control.c.updated_at,
        models.control.c.last_error_code,models.control.c.last_error_at,models.control.c.consecutive_failures)
        .where(models.control.c.id==1)).mappings().first()
    if control is None:
        return {'available':False,'reason':'READ_MODEL_CONTROL_UNAVAILABLE'}
    owner=models.route_owner(control)
    global_routes=(*FAMILIES, 'restore-monitor')
    route_rows=connection.execute(select(models.routes.c.route,models.routes.c.enabled,
        models.routes.c.verified_version,models.routes.c.verified_at).where(
        models.routes.c.tenant_id==owner,models.routes.c.scope_id==0,
        models.routes.c.route.in_(global_routes)).limit(len(global_routes))).mappings()
    routes={row['route']:row for row in route_rows}
    scope_names=['ui/'+family for family in FAMILIES]
    snapshot_rows=connection.execute(select(models.snapshots.c.scope_type,models.snapshots.c.generation,
        models.snapshots.c.contract_version,models.snapshots.c.version,models.snapshots.c.computed_at).where(
        models.snapshots.c.tenant_id==control['tenant_id'],models.snapshots.c.scope_id==0,
        models.snapshots.c.scope_type.in_(scope_names)).limit(len(FAMILIES))).mappings()
    snapshots={row['scope_type'][3:]:row for row in snapshot_rows}
    job_rows=connection.execute(select(facts.panel_jobs.c.family,facts.panel_jobs.c.queued_at,
        facts.panel_jobs.c.due_at,facts.panel_jobs.c.attempts,facts.panel_jobs.c.error_code,
        facts.panel_jobs.c.requested_version).where(facts.panel_jobs.c.tenant_id==control['tenant_id'],
        facts.panel_jobs.c.scope_id==0,facts.panel_jobs.c.family.in_(FAMILIES)).limit(len(FAMILIES))).mappings()
    jobs={row['family']:row for row in job_rows}
    panels=[]
    observed_at=models.now()
    for family in FAMILIES:
        route=routes.get(family);saved=snapshots.get(family);job=jobs.get(family)
        panels.append(dict(family=family,scope='global',
            pending_seconds=max(0, int((observed_at-facts.timestamp(job['queued_at'])).total_seconds())) if job else None,
            route_policy='UNSET' if route is None else 'ON' if route['enabled'] else 'OFF',
            route_verified_version=route['verified_version'] if route else None,
            route_verified_at=route['verified_at'] if route else None,
            snapshot_present=saved is not None,snapshot_version=saved['version'] if saved else None,
            snapshot_computed_at=saved['computed_at'] if saved else None,
            snapshot_generation_matches=saved['generation']==control['generation'] if saved else None,
            snapshot_contract_matches=saved['contract_version']==models.CONTRACT_VERSION if saved else None,
            pending_job=None if job is None else dict(queued_at=job['queued_at'],due_at=job['due_at'],
                attempts=job['attempts'],error_code=_error(job['error_code']),requested_version=job['requested_version'])))
    monitor=routes.get('restore-monitor')
    return dict(available=True,observed_at=observed_at,project_panels=_project_panels(connection,control,observed_at),
        project_route_overrides=_reader_policies(connection,control),
        monitor_route_policy='UNSET' if monitor is None else 'ON' if monitor['enabled'] else 'OFF',
        control=dict(state=control['state'],capture_enabled=control['capture_enabled'],
        baseline_complete=control['baseline_complete'],version=control['version'],updated_at=control['updated_at'],
        consecutive_failures=control['consecutive_failures'],last_error_code=_error(control['last_error_code']),
        last_error_at=control['last_error_at']),panels=panels,
        note='Metadados globais não atômicos. Conteúdo idêntico preserva snapshot_computed_at e versão. '
             'pending_seconds mede a espera da tarefa atual, não a idade do conteúdo nem a equivalência. '
             'Políticas ON e snapshots não comprovam cobertura nem leitura efetiva. Monitor de restore usa política e pontos próprios.')
