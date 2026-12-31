"""Paged lifecycle monitor: small live metadata, paid per-wave numeric points.

No browser schedules work or folds cells. Root publishes one bounded wave per
unit; HTTP only reads those points. Display dismissal remains a real domain
decision and cannot be authorized by an eventually consistent point.
"""
import base64
import json
import math
import time

from fastapi import HTTPException
from sqlalchemy import and_, case, func, or_, select, text, update
from sqlalchemy.exc import DBAPIError

from app import console_read_facts as facts
from app.restore_monitor_totals import DELIVERED

PROTOCOL = 1
FAMILY = 'restore-monitor-wave'
READER = 'restore-monitor'
SCOPE = 'ui/'+FAMILY
MAX_ROW = 4096
REFERENCE_OBJECT_PAGE = 8192
REFERENCE_INDEX_READY = text("""
    SELECT EXISTS (
        SELECT 1 FROM pg_index i
        JOIN pg_class idx ON idx.oid = i.indexrelid
        JOIN pg_am am ON am.oid = idx.relam
        WHERE i.indexrelid = to_regclass('ix_objects_monitor_wave_id')
          AND i.indrelid = to_regclass('objects')
          AND i.indisvalid AND i.indisready AND i.indislive
          AND i.indexprs IS NULL AND i.indnkeyatts = 2 AND am.amname = 'btree'
          AND pg_get_indexdef(i.indexrelid, 1, true) = 'wave_id'
          AND pg_get_indexdef(i.indexrelid, 2, true) = 'id'
          AND pg_get_expr(i.indpred, i.indrelid) = '(wave_id IS NOT NULL)'
    )
""")
NAV_VERSION = 1
NAV_KINDS = ('tasks', 'events')
NAV_EVENTS = ('BATCH_RESTORE_SUBMITTED', 'RESTORE_REQUEST_ACCEPTED', 'RESTORE_REQUEST_FAILED',
    'CONTINUOUS_TRANSFER_SETUP_FAILED', 'TASK_FAILED_PERMANENTLY', 'RESTORE_OBJECTS_RELEASED',
    'RESTORE_AVAILABLE', 'CONTINUOUS_WAVE_COMPLETED')
NAV_TASKS = 'monitor_attempted_tasks'
NAV_EVENT_FACTS = 'monitor_processing_events'
FIELDS = dict(total_files='objects', total_bytes='bytes',
    restored_files='restored_objects', restored_bytes='restored_bytes',
    transferred_files='transferred_objects', transferred_bytes='transferred_bytes',
    failed_files='failed_objects', failed_bytes='failed_bytes')


def proof_route(current, *, independent=False):
    """Lossless generation binding in the existing 32-character route journal."""
    generation=current['generation']
    try:
        if type(generation) is not str or len(generation)!=32:
            _fail()
        value=bytes.fromhex(generation)
        if len(value)!=16:
            _fail()
    except ValueError:
        _fail()
    return ('mr2:' if independent else 'rm2:')+base64.urlsafe_b64encode(value).decode().rstrip('=')


def encode(kind, row):
    if kind not in NAV_KINDS:
        return {}
    return dict(monitor_nav_version=NAV_VERSION, monitor_attempted=kind=='tasks' and bool(
        (row.get('attempts') or 0)>0 or (row.get('failure_count') or 0)>0
        or row.get('error') is not None or row.get('state') in ('RUNNING','SUCCEEDED','FAILED')))


def aliases(kind, payload):
    if kind not in NAV_KINDS:
        return {}
    current=payload if payload and payload.get('monitor_nav_version')==NAV_VERSION else None
    if current:
        # These are membership seeks, never owners of task/event wake-ups.
        current={**current,'fact_expires_at':None,'expiry_accounted':True}
    if kind=='tasks':
        return {NAV_TASKS:current if current and current.get('monitor_attempted') is True else None}
    return {NAV_EVENT_FACTS:current if current and current.get('kind') in NAV_EVENTS else None}


def prepare_upgrade(connection):
    # Only bounded replay of small metadata; no domain enumeration at startup.
    from app import console_read_models as rm
    owners=select(rm.control.c.tenant_id).where(rm.control.c.id.in_((1,2)),rm.control.c.capture_enabled.is_(True))
    connection.execute(update(facts.checkpoint).where(facts.checkpoint.c.entity_type.in_(NAV_KINDS),
        facts.checkpoint.c.tenant_id.in_(owners))
        .values(cursor_id=0, done=False))


TRANSFERRING = ('TRANSFERRING', 'TRANSFER_DRAINING', 'RESTORE_DRAINING')
RESTORING = ('RESTORE_REQUESTED', 'RESTORE_REQUEST_ACCEPTED', 'RESTORING', 'RESTORED')
SCHEDULED = ('RESTORE_SCHEDULED', 'READY_FOR_RESTORE')
FINISHED = ('COMPLETED', 'VERIFIED')
READY = ('AVAILABLE', 'READY', 'MULTIPART_RESUME')


def _priority(status, transferable):
    return case((transferable, 0), (status.in_(TRANSFERRING), 1),
        (status.in_(RESTORING), 2), (status.in_(SCHEDULED), 3),
        (status.in_(FINISHED), 4), else_=5)


def policy(wave, *, tenant=None, overview=False, navigation_inputs=False):
    """Same lifecycle rules over original receipts or indexed applied facts.

    The original branch is only for the legacy reader/admin comparison. The
    promoted reader cannot reach it: its tenant always selects derived seeks.
    """
    from app import main
    if tenant is None:
        items = main.TransferQueueItem.__table__
        scope = (items.c.wave_id == wave.c.id,)
        expires = items.c.restore_expires_at
        receipts=(select(main.Task.id).where(main.Task.wave_id==wave.c.id,or_(main.Task.attempts>0,
            main.Task.failure_count>0,main.Task.error.is_not(None),
            main.Task.state.in_(('RUNNING','SUCCEEDED','FAILED')))).exists(),
            select(main.RestoreAttempt.id).where(main.RestoreAttempt.wave_id==wave.c.id).exists(),
            select(main.TransferLaneSegment.id).where(main.TransferLaneSegment.wave_id==wave.c.id).exists(),
            select(main.Event.id).where(main.Event.wave_id==wave.c.id,main.Event.kind.in_(NAV_EVENTS)).exists())
    else:
        index=facts.facts
        def receipt(kinds, *conditions):
            return select(index.c.entity_id).where(index.c.tenant_id==tenant,index.c.entity_type.in_(kinds),
                index.c.wave_id==wave.c.id,*conditions).exists()
        items = index
        scope = (index.c.tenant_id == tenant, index.c.entity_type == 'transfer_queue_items',
                 index.c.wave_id == wave.c.id)
        expires = index.c.expires_at
        receipts=(receipt((NAV_TASKS,'restore_attempts','transfer_lane_segments',NAV_EVENT_FACTS)),)
    source = main.Source.__table__
    work = select(items.c.wave_id).where(*scope).correlate(wave)
    copying = work.where(items.c.state == 'LEASED').exists()
    ready = work.where(items.c.state.in_(READY)).exists()
    active = and_(source.c.archived_at.is_(None), wave.c.status.in_(TRANSFERRING + RESTORING))
    transferable = and_(active, or_(ready, copying))
    attempted=or_(wave.c.restore_monitor_dismissed_at.is_not(None),wave.c.restore_observed_at.is_not(None),
        wave.c.first_restore_available_at.is_not(None),wave.c.transfer_observed_started_at.is_not(None),
        wave.c.transfer_observed_completed_at.is_not(None),wave.c.restore_reapproval_detected_at.is_not(None),
        wave.c.batch_job_id.is_not(None),wave.c.poll_count>0,copying,*receipts)
    eligible=and_(wave.c.status!='SUPERSEDED',
        or_(wave.c.status.in_(TRANSFERRING + RESTORING + SCHEDULED + FINISHED),attempted),
        or_(wave.c.status!='COMPLETED',wave.c.restore_monitor_dismissed_at.is_(None)))
    if overview:
        # A wave can still be draining when one of its copies has failed.
        eligible = and_(transferable, ~work.where(items.c.state == 'FAILED').exists())
    # A retry alone does not make a wave transferable. Its pending deadline
    # still matters when another file in the same wave can move.
    # MIN retains NULL for missing expiry and avoids sorting each ready queue.
    deadline = select(func.min(expires)).where(*scope, expires.is_not(None),
        items.c.state.in_(READY + ('LEASED', 'RETRY_WAIT'))).correlate(wave)
    if navigation_inputs:
        return eligible, case((active, ready), else_=False), case((active, copying), else_=False), deadline
    priority = _priority(wave.c.status, transferable)
    return eligible, priority, case((transferable, deadline.scalar_subquery())), and_(active, ready)


def navigation(project, tenant=None, *, overview=False):
    """Rank the entire visible set before paging, without reading object inventory."""
    from app import main
    wave, source = main.Wave.__table__, main.Source.__table__
    eligible, ready, copying, deadline = policy(wave, tenant=tenant, overview=overview, navigation_inputs=True)
    # Share readiness across ranking, expiry and totals. Keep the original
    # independent policy for administrative comparisons. Never materialize
    # queue rows, historical receipts or inventory here.
    flags = select(wave.c.id, wave.c.status, ready.label('ready'), copying.label('copying')
        ).select_from(wave).join(source, source.c.id == wave.c.source_id).where(
            source.c.migration_project_id == project if project is not None else True,
            eligible).cte('monitor_flags').prefix_with('MATERIALIZED', dialect='postgresql')
    transferable = or_(flags.c.ready, flags.c.copying)
    priority = _priority(flags.c.status, transferable)
    restoring = flags.c.status.in_(('RESTORE_REQUESTED', 'RESTORE_REQUEST_ACCEPTED',
                                   'RESTORING', 'RESTORE_DRAINING'))
    expiry = case((transferable, deadline.scalar_subquery()))
    order = (priority, expiry.asc().nulls_last(), flags.c.id)
    if not overview:
        # Pin P0 before pagination using the same ownership rule as the crown.
        # Keep lifecycle and expiry order within each group.
        from app import express_priority
        order = (case((express_priority.requires_window(flags.c.id), 0), else_=1), *order)
    return select(flags.c.id.label('wave_id'), func.row_number().over(order_by=order).label('position'),
        func.count().over().label('total'),
        func.count(case((restoring, 1))).over().label('restoring_waves'),
        func.count(case((flags.c.ready, 1))).over().label('available_waves')
    ).select_from(flags.join(wave, wave.c.id == flags.c.id)).cte('monitor_navigation')


def page_rows(connection, project, tenant, page, limit, *, overview=False):
    from app import main
    wave,source=main.Wave.__table__,main.Source.__table__
    ranked = navigation(project, tenant, overview=overview)
    offset=(page-1)*limit
    start=case((ranked.c.total<=offset,ranked.c.total-((ranked.c.total-1)%limit+1)),else_=offset)
    # Bound the join *before* touching stored bodies or probing publication jobs.
    # Keep missing points visible so the reader fails closed instead of shrinking a page.
    from app import console_read_models as rm
    visible = select(ranked).where(ranked.c.position>start,ranked.c.position<=start+limit
        ).cte('monitor_page').prefix_with('MATERIALIZED', dialect='postgresql')
    table = rm.snapshots
    pending = select(facts.panel_jobs.c.scope_id).where(
        facts.panel_jobs.c.tenant_id==tenant, facts.panel_jobs.c.family==FAMILY,
        facts.panel_jobs.c.scope_id==visible.c.wave_id).correlate(visible).exists()
    return list(connection.execute(select(wave.c.id,wave.c.source_id,wave.c.name,wave.c.status,
        wave.c.planned_restore_at,wave.c.restore_observed_at,wave.c.transfer_observed_started_at,source.c.name.label('source_name'),
        main.MigrationProject.name.label('project_name'),visible.c.total,visible.c.position,
        visible.c.restoring_waves,visible.c.available_waves, pending.label('pending'),
        table.c.generation,table.c.contract_version,table.c.version,table.c.computed_at,
        func.substr(table.c.payload_json,1,MAX_ROW+1).label('body'))
        .select_from(wave).join(source,source.c.id==wave.c.source_id)
        .outerjoin(main.MigrationProject,main.MigrationProject.id==source.c.migration_project_id)
        .join(visible,visible.c.wave_id==wave.c.id)
        .outerjoin(table,and_(table.c.tenant_id==tenant,table.c.scope_type==SCOPE,
                              table.c.scope_id==visible.c.wave_id))
        .order_by(visible.c.position)).mappings())


def publication_targets(connection, current, project):
    """Match the global page policy and retain the project queue hint.

    At most eight indexed flags/proofs, independent of the number of waves.
    A monitor-only publication must not mark the rich queue as promoted.
    """
    from app import console_read_models as rm
    inherited = proof_route(current)
    independent = proof_route(current, independent=True)
    flags = {(route, scope): (enabled, version) for route, scope, enabled, version in
             connection.execute(select(rm.routes.c.route, rm.routes.c.scope_id,
                 rm.routes.c.enabled, rm.routes.c.verified_version).where(
                     rm.routes.c.tenant_id == rm.route_owner(current),
                     rm.routes.c.scope_id.in_([0, project]),
                     rm.routes.c.route.in_([READER, 'transfer-queue', inherited, independent])))}

    def enabled(route, scope, *, proof=False):
        active, version = flags.get((route, scope), flags.get((route, 0), (False, None)))
        return active is True and (not proof or type(version) is int and 0 <= version <= current['version'])

    targets = []
    explicit = (READER, 0) in flags
    if (enabled(READER if explicit else 'transfer-queue', 0)
            and enabled(independent if explicit else inherited, 0, proof=True)
            and rm.scopes.covers_reader(connection, READER, 0)):
        targets.append((READER, None))
    if (project and (READER, project) not in flags and not explicit
            and enabled('transfer-queue', project) and enabled(inherited, project, proof=True)):
        targets.append(('transfer-queue', project))
    return targets


def approved(connection,current,project, *, independent=False):
    from app import console_read_models as rm
    row=connection.execute(select(rm.routes.c.enabled,rm.routes.c.verified_version).where(
        rm.routes.c.tenant_id==rm.route_owner(current),rm.routes.c.route==proof_route(current,independent=independent),
        rm.routes.c.scope_id.in_([project,0])).order_by(rm.routes.c.scope_id.desc()).limit(1)).first()
    return bool(row and row[0] is True and type(row[1]) is int and 0<=row[1]<=current['version'])


def reader_policy(connection, current, project):
    """An explicit monitor policy wins; absent policies retain the queue gate.

    In particular OFF must not fall through to an inherited queue ON. No flag
    is created here and an old queue proof cannot certify a new monitor route.
    """
    from app import console_read_models as rm
    row=connection.execute(select(rm.routes.c.enabled, rm.routes.c.route).where(
        rm.routes.c.tenant_id==rm.route_owner(current),rm.routes.c.route.in_([READER, 'transfer-queue']),
        rm.routes.c.scope_id.in_([project,0])).order_by(
            (rm.routes.c.route==READER).desc(),rm.routes.c.scope_id.desc()).limit(1)).first()
    return (row[0] is True, row[1]==READER) if row else (False, False)


def _fail():
    from app import console_read_models as rm
    raise rm.ProjectionUnavailable('Acompanhamento histórico persistido em preparação ou incompatível; nenhum cálculo foi iniciado pela leitura.')


def _validate(value, identity, source):
    if (type(value) is not dict or set(value)-{'storage_classes','tier_totals','expiry_clock','expiry_window'} != {'protocol','wave_id','source_id','status',*FIELDS}
            or type(value.get('storage_classes', [])) is not list
            or any(type(name) is not str or not 1 <= len(name) <= 64 for name in value.get('storage_classes', []))
            or type(value['protocol']) is not int or value['protocol'] != PROTOCOL
            or type(value['wave_id']) is not int or value['wave_id'] != identity
            or type(value['source_id']) is not int or value['source_id'] != source
            or type(value['status']) is not str or not 1 <= len(value['status']) <= 64
            or any(type(value[key]) is not int or not 0 <= value[key] < 2**127 for key in FIELDS)
            or any(value[prefix+'_files'] > value['total_files'] or value[prefix+'_bytes'] > value['total_bytes']
                for prefix in ('restored','transferred','failed'))
            or value['transferred_files']+value['failed_files'] > value['total_files']):
        _fail()
    if 'expiry_clock' in value:
        clock = value['expiry_clock']
        if (type(clock) is not dict or set(clock) != {'has_restore', 'expires_at'}
                or type(clock['has_restore']) is not bool
                or (clock['expires_at'] is not None and (
                    not clock['has_restore'] or type(clock['expires_at']) is not str
                    or facts.timestamp(clock['expires_at']) is None))):
            _fail()
    if 'expiry_window' in value:
        window = value['expiry_window']
        if (type(window) is not dict or window.keys() != expiry_window({}).keys()
                or any(type(window[key]) is not int or not 0 <= window[key] <= value['total_files']
                       for key in ('pending_files', 'untimed_files'))
                or window['untimed_files'] > window['pending_files']
                or type(window['pending_bytes']) is not int
                or not 0 <= window['pending_bytes'] <= value['total_bytes']):
            _fail()
        first = value.get('expiry_clock', {}).get('expires_at')
        last = window['last_expires_at']
        if (first is None) != (last is None) or (last is not None and (
                type(last) is not str or facts.timestamp(last) < facts.timestamp(first))):
            _fail()
    if 'tier_totals' in value:
        tiers = value['tier_totals']
        if (type(tiers) is not dict or sorted(tiers) != value.get('storage_classes')
                or any(type(row) is not dict or set(row) != {'objects', 'bytes'}
                       or any(type(n) is not int or n < 0 for n in row.values()) for row in tiers.values())
                or sum(row['objects'] for row in tiers.values()) > value['total_files']
                or sum(row['bytes'] for row in tiers.values()) > value['total_bytes']):
            _fail()


def _decode(point,current,identity,source):
    from app import console_read_models as rm
    if (not point or point['generation']!=current['generation'] or point['contract_version']!=rm.CONTRACT_VERSION
            or not 0<=point['version']<=current['version'] or len(point['body'])>MAX_ROW):
        _fail()
    value=json.loads(point['body'])
    _validate(value,identity,source)
    return value


def expiry_clock(has_restore, expires):
    return dict(has_restore=bool(has_restore), expires_at=(
        facts.timestamp(expires).isoformat() if expires is not None else None))


def expiry_window(total):
    last = facts.timestamp(total.get('last_pending_expiry'))
    return dict(pending_files=total.get('pending_files', 0), pending_bytes=total.get('pending_bytes', 0),
                untimed_files=total.get('untimed_files', 0), last_expires_at=last.isoformat() if last else None)


def build(view, identity):
    """One admitted Root unit, fixed all: dimensions and bounded ledger PK."""
    from app import console_read_models as rm, console_source_report_pages as pages
    from app.console_export_report_values import MAX_WAVE_LEDGER
    pages._check(view)
    raw = view.connection.scalar(select(func.substr(rm.ledger.c.payload_json,1,MAX_WAVE_LEDGER+1)).where(
        rm.ledger.c.tenant_id==view.tenant,rm.ledger.c.entity_type=='waves',rm.ledger.c.entity_id==identity))
    if raw is None:
        return None
    try:
        if len(raw)>MAX_WAVE_LEDGER:
            _fail()
        packet=json.loads(raw)
        source=packet['s']
        if type(source) is not int or source<1:
            _fail()
        tiers={}
        pending={}
        total=pages._totals(view,identity,metrics=tuple(set(pages.METRICS)|set(FIELDS.values())),
                            storage_classes=tiers, restore_pending=pending)
        objects = facts.facts
        scoped = (objects.c.tenant_id == view.tenant, objects.c.entity_type == 'objects',
                  objects.c.wave_id == identity)
        # Use the indexed fact edges in the background, never on an HTTP read.
        expires = None
        if pending.get('pending_files'):
            edge = select(objects.c.expires_at).where(
                *scoped, objects.c.expires_at.is_not(None), objects.c.state.notin_(DELIVERED)).limit(1)
            expires, pending['last_pending_expiry'] = view.connection.execute(select(
                edge.order_by(objects.c.expires_at).scalar_subquery(),
                edge.order_by(objects.c.expires_at.desc()).scalar_subquery())).one()
        value=dict(protocol=PROTOCOL,wave_id=identity,source_id=source,status=packet['t'],
            storage_classes=sorted(tiers),tier_totals=tiers,
            expiry_clock=expiry_clock(total['restore_requested_objects'], expires),
            expiry_window=expiry_window(pending),
            **{name:total[key] for name,key in FIELDS.items()})
        _validate(value,identity,source)
        pages._check(view)
        return value
    except (KeyError,ValueError,TypeError,RecursionError):
        _fail()


def read(session, *, project_id=None, page=1, limit=5, overview=False):
    """Never query objects/queue/ledger/cells or write from a request."""
    from app import main, console_read_models as rm, console_read_panels as panels
    connection=session.connection()
    current=connection.execute(select(rm.control).where(
        rm.control.c.id==rm.generation_context.slot())).mappings().first()
    if current is None:
        return None
    enabled,independent=reader_policy(connection,current,project_id or 0)
    if not enabled:
        return None
    try:
        if not rm.scopes.covers_reader(connection,READER if independent else 'transfer-queue',project_id or 0):
            _fail()
        if not current['baseline_complete'] or not approved(connection,current,project_id or 0,independent=independent):
            _fail()
        rows=page_rows(connection,project_id,current['tenant_id'],page,limit,overview=overview)
        total=int(rows[0]['total']) if rows else 0
        current_page=(int(rows[0]['position'])-1)//limit+1 if rows else 1
        ids=[row['id'] for row in rows]
        points={row['id']:row for row in rows}
        if len(points)!=len(ids) or any(row['body'] is None for row in rows):
            _fail()
        health=rm.projection_health(connection, current)
        reasons=list(health['reason_codes'])
        if any(row['pending'] for row in rows):
            reasons.append('PANEL_PUBLICATION_PENDING')
        if ids and rm.membership.blocked(connection,current['tenant_id'],list({row['source_id'] for row in rows})):
            reasons.append('MEMBERSHIP_CHANGES_PENDING')
        items=[]
        for row in rows:
            point=points.get(row['id'])
            value=_decode(point,current,row['id'],row['source_id'])
            if value['status']!=row['status']:
                reasons.append('WAVE_METADATA_PENDING')
            items.append(dict(wave_id=row['id'],wave_name=row['name'],source_id=row['source_id'],
                storage_classes=value.get('storage_classes', []),
                tier_totals=value.get('tier_totals', {}),
                project_name=row['project_name'],
                source_name=row['source_name'],status=row['status'],operational_state=row['status'],
                planned_restore_at=row['planned_restore_at'],restore=dict(requested_at=row['restore_observed_at']),
                expiry_clock=value.get('expiry_clock', expiry_clock(row['restore_observed_at'] is not None, None)),
                expiry_window=value.get('expiry_window'),
                operational_state_since=row['transfer_observed_started_at'] if row['status'] in ('TRANSFERRING','TRANSFER_DRAINING','RESTORE_DRAINING','RESTORED') else None,
                can_dismiss=row['status']=='COMPLETED',**{key:value[key] for key in FIELDS}))
        latest=rm.state(connection)
        if (latest['tenant_id'],latest['generation'])!=(current['tenant_id'],current['generation']):
            _fail()
        info=dict(availability='STALE' if reasons else 'AVAILABLE',reason_codes=list(dict.fromkeys(reasons)),
            contract_version=rm.CONTRACT_VERSION,generation=current['generation'],
            version=min((point['version'] for point in points.values()),default=current['version']),
            computed_at=min((facts.timestamp(point['computed_at']) for point in points.values()),default=facts.timestamp(current['updated_at'])))
        panels.note_http_read(info)
        return dict(project_id=project_id,items=items,page=current_page,page_size=limit,total_items=total,
            restoring_waves=rows[0]['restoring_waves'] if rows else 0,
            available_waves=rows[0]['available_waves'] if rows else 0,
            total_pages=max(1,(total+limit-1)//limit),generated_at=info['computed_at'],read_model=info)
    except (rm.ProjectionUnavailable,ValueError,TypeError,KeyError,RecursionError) as error:
        message=str(error) if isinstance(error,rm.ProjectionUnavailable) else 'Acompanhamento histórico persistido incompatível; necessária revisão administrativa.'
        raise HTTPException(503,detail=message,headers={'Retry-After':'5'}) from None


def configure_reader(engine, project, *, promote=False, demote=False):
    """Explicit full-history comparison, independent of transfer-queue DTOs.

    Installation, HTTP and Root never invoke this writer. Admission fences the
    comparison against maintenance; proof and flag commit together or not at
    all. Existing queue policies/proofs are never changed, even on rollback.
    """
    from app import console_read_models as rm, console_read_panels as panels
    from app.console_generation_admin import admitted
    rm.generation_context.require_active()
    if type(project) is not int or not 0<=project<2**63 or promote and demote:
        raise ValueError('Invalid monitor administration')
    with admitted(engine), panels._comparison_transaction(engine) as connection:
        if not rm._lock(connection):
            raise rm.ProjectionUnavailable('Aguarde o checkpoint atual do Root.')
        current=rm.state(connection)
        key=dict(tenant_id=rm.route_owner(current),route=READER,scope_id=project)
        if demote:
            rm._upsert(connection,rm.routes,dict(**key,enabled=False,verified_version=0,verified_at=rm.now()),
                ('tenant_id','route','scope_id'),('enabled',))
            return dict(family=READER,scope_id=project,enabled=False)
        if (current['state']!='SHADOW' or not current['baseline_complete'] or not current['capture_enabled']
                or not rm.facts.ready(connection,current['tenant_id'])
                or not rm.scopes.covers_reader(connection,READER,project)):
            raise rm.ProjectionUnavailable('Monitor aguarda cobertura completa e baseline; leitura não promovida.')
        if rm.capture_namespace.pending(connection,current['tenant_id']):
            raise rm.ProjectionUnavailable('Existem mudanças pendentes; aguarde a consolidação.')
        if rm.projection_health(connection,current,None)['availability']!='AVAILABLE':
            raise rm.ProjectionUnavailable('Monitor persistido desatualizado; leitura não promovida.')
        result=compare(connection,current,project)
        if promote:
            if not result['matches']:
                raise rm.ProjectionUnavailable('Divergência de contrato; leitura não promovida.')
            values=dict(enabled=True,verified_version=current['version'],verified_at=rm.now())
            for route in (proof_route(current,independent=True),READER):
                rm._upsert(connection,rm.routes,{**key,'route':route,**values},
                    ('tenant_id','route','scope_id'),tuple(values))
        return dict(family=READER,scope_id=project,promoted=promote,version=current['version'],
            monitor_waves_checked=result['waves_checked'],**result)


def _reference_groups(read_groups, objects, ids):
    """Aggregate only after the indexed seek has selected a bounded page."""
    from app.restore_monitor_totals import expiry_fields
    expiry_columns = [objects.c[key] for key in ('restore_requested_at', 'restore_expires_at') if key in objects.c]
    for identity in ids:
        after = None
        while True:
            page = (select(objects.c.id, objects.c.storage_class, objects.c.state, objects.c.size_bytes, *expiry_columns)
                    .where(objects.c.wave_id == identity)
                    .where(objects.c.id > after if after is not None else True)
                    .order_by(objects.c.id).limit(REFERENCE_OBJECT_PAGE).subquery('monitor_object_page'))
            fields = [func.count().label('total_files'),
                      func.coalesce(func.sum(page.c.size_bytes), 0).label('total_bytes'), *expiry_fields(page)]
            for prefix, states in (
                ('restored', ('RESTORED', 'TRANSFERRING', 'TRANSFERRED', 'VERIFIED')),
                ('transferred', ('TRANSFERRED', 'VERIFIED')), ('failed', ('FAILED',)),
            ):
                condition = page.c.state.in_(states)
                fields.extend((
                    func.sum(case((condition, 1), else_=0)).label(prefix + '_files'),
                    func.sum(case((condition, page.c.size_bytes), else_=0)).label(prefix + '_bytes'),
                ))
            groups = list(read_groups(select(page.c.storage_class, func.max(page.c.id).label('last_id'),
                                             *fields).group_by(page.c.storage_class)))
            for group in groups:
                yield dict(wave_id=identity, **{key: value for key, value in group.items()
                                               if key != 'last_id'})
            if sum(group['total_files'] for group in groups) < REFERENCE_OBJECT_PAGE:
                break
            after = max(group['last_id'] for group in groups)


def compare(connection,current,project,*,budget_seconds=30,max_bytes=16*1024**2):
    """Explicit administrative reference, NEVER an HTTP read or background job.

    The caller owns a repeatable-read transaction and, for promotion, the Root lock.
    Compare every wave, including dismissed historical rows, before its queue
    flag can be promoted. No prefix-only success and no mutation/reader rollout.
    """
    from app import main, console_read_models as rm
    if (type(budget_seconds) not in (int,float) or not math.isfinite(budget_seconds)
            or not 0<budget_seconds<=300 or type(max_bytes) is not int or not 1024<=max_bytes<=256*1024**2):
        raise ValueError('Invalid monitor reference admission')
    deadline=time.monotonic()+budget_seconds
    timeout_message = 'Comparação histórica excedeu o tempo; nenhuma promoção parcial.'
    postgres = connection.dialect.name == 'postgresql'
    def query(statement):
        remaining=deadline-time.monotonic()
        if remaining<=0:
            raise rm.ProjectionUnavailable(timeout_message)
        if postgres:
            connection.exec_driver_sql(f"SET LOCAL statement_timeout='{max(1,min(30000,math.ceil(remaining*1000)))}ms'")
        try:
            return connection.execute(statement)
        except DBAPIError as error:
            original = error.orig
            primary = getattr(getattr(original, 'diag', None), 'message_primary', '') or ''
            if (getattr(original, 'sqlstate', None) == '57014'
                    and 'statement timeout' in primary.lower()):
                raise rm.ProjectionUnavailable(timeout_message) from None
            raise
    wave,source,objects=main.Wave.__table__,main.Source.__table__,main.ObjectRecord.__table__
    native_eligible,native_priority,native_expiry,native_ready=policy(wave)
    derived_eligible,derived_priority,derived_expiry,derived_ready=policy(wave,tenant=current['tenant_id'])
    table=rm.snapshots
    checked=used=after=0
    matches=True
    try:
        if postgres:
            connection.exec_driver_sql('SET LOCAL max_parallel_workers_per_gather=0')
            if not query(REFERENCE_INDEX_READY).scalar_one():
                raise rm.ProjectionUnavailable(
                    'Historical comparison index unavailable / Índice da comparação histórica indisponível: '
                    'scripts/create-monitor-wave-index.sh')
        while True:
            rows=list(query(select(wave.c.id,wave.c.source_id,wave.c.status,
                native_eligible.label('native_eligible'),derived_eligible.label('derived_eligible'),
                native_priority.label('native_priority'),derived_priority.label('derived_priority'),
                native_expiry.label('native_expiry'),derived_expiry.label('derived_expiry'),
                native_ready.label('native_ready'),derived_ready.label('derived_ready'))
                .join(source,source.c.id==wave.c.source_id)
                .where(source.c.migration_project_id==project if project else True,wave.c.id>after)
                .order_by(wave.c.id).limit(25)).mappings())
            if not rows:break
            ids=[row['id'] for row in rows]
            points={row['scope_id']:row for row in query(select(table.c.scope_id,table.c.generation,
                table.c.contract_version,table.c.version,func.substr(table.c.payload_json,1,MAX_ROW+1).label('body'))
                .where(table.c.tenant_id==current['tenant_id'],table.c.scope_type==SCOPE,table.c.scope_id.in_(ids))).mappings()}
            values={row['id']:_decode(points.get(row['id']),current,row['id'],row['source_id']) for row in rows}
            if query(select(facts.panel_jobs.c.scope_id).where(facts.panel_jobs.c.tenant_id==current['tenant_id'],
                    facts.panel_jobs.c.family==FAMILY,facts.panel_jobs.c.scope_id.in_(ids)).limit(1)).first():
                _fail()
            from app import restore_monitor_totals
            counts=restore_monitor_totals.combine(
                _reference_groups(lambda statement: query(statement).mappings(), objects, ids))
            for row in rows:
                matches=matches and row['native_eligible']==row['derived_eligible'] and row['native_priority']==row['derived_priority']
                matches=matches and row['native_expiry']==row['derived_expiry'] and row['native_ready']==row['derived_ready']
                value=values[row['id']]
                expected=counts.get(row['id'],{})
                reference={key:int(expected.get(key,0)) for key in FIELDS}
                if 'storage_classes' in value:
                    matches=matches and value['storage_classes']==expected.get('storage_classes',[])
                if 'tier_totals' in value:
                    reference['tier_totals']=expected.get('tier_totals',{})
                    matches=matches and value['tier_totals']==reference['tier_totals']
                if 'expiry_clock' in value:
                    reference['expiry_clock']=expiry_clock(expected.get('has_restore_request'),
                                                             expected.get('pending_restore_expires_at'))
                    matches=matches and value['expiry_clock']==reference['expiry_clock']
                if 'expiry_window' in value:
                    reference['expiry_window']=expiry_window(expected)
                    matches=matches and value['expiry_window']==reference['expiry_window']
                matches=matches and value['status']==row['status'] and all(value[key]==reference[key] for key in FIELDS)
                used+=len(points[row['id']]['body'].encode('utf-8'))+len(json.dumps(reference).encode('utf-8'))
                if used>max_bytes:
                    raise rm.ProjectionUnavailable('Comparação histórica excedeu os bytes; nenhuma promoção parcial.')
                checked+=1
            after=ids[-1]
            if len(rows)<25:break
        if time.monotonic()>=deadline:
            raise rm.ProjectionUnavailable(timeout_message)
        return dict(matches=matches,waves_checked=checked,reference_bytes=used)
    except (ValueError,TypeError,KeyError,RecursionError):
        _fail()
