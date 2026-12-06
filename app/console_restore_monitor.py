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
from sqlalchemy import case, func, or_, select

from app import console_read_facts as facts

PROTOCOL = 1
FAMILY = 'restore-monitor-wave'
SCOPE = 'ui/'+FAMILY
MAX_ROW = 4096
FIELDS = dict(total_files='objects', total_bytes='bytes',
    restored_files='restored_objects', restored_bytes='restored_bytes',
    transferred_files='transferred_objects', transferred_bytes='transferred_bytes',
    failed_files='failed_objects', failed_bytes='failed_bytes')


def proof_route(current):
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
    return 'rm1:'+base64.urlsafe_b64encode(value).decode().rstrip('=')


def approved(connection,current,project):
    from app import console_read_models as rm
    row=connection.execute(select(rm.routes.c.enabled,rm.routes.c.verified_version).where(
        rm.routes.c.tenant_id==rm.route_owner(current),rm.routes.c.route==proof_route(current),
        rm.routes.c.scope_id.in_([project,0])).order_by(rm.routes.c.scope_id.desc()).limit(1)).first()
    return bool(row and row[0] is True and type(row[1]) is int and 0<=row[1]<=current['version'])


def _fail():
    from app import console_read_models as rm
    raise rm.ProjectionUnavailable('Acompanhamento histórico persistido em preparação ou incompatível; nenhum cálculo foi iniciado pela leitura.')


def _validate(value, identity, source):
    if (type(value) is not dict or set(value) != {'protocol','wave_id','source_id','status',*FIELDS}
            or type(value['protocol']) is not int or value['protocol'] != PROTOCOL
            or type(value['wave_id']) is not int or value['wave_id'] != identity
            or type(value['source_id']) is not int or value['source_id'] != source
            or type(value['status']) is not str or not 1 <= len(value['status']) <= 64
            or any(type(value[key]) is not int or not 0 <= value[key] < 2**127 for key in FIELDS)
            or any(value[prefix+'_files'] > value['total_files'] or value[prefix+'_bytes'] > value['total_bytes']
                for prefix in ('restored','transferred','failed'))
            or value['transferred_files']+value['failed_files'] > value['total_files']):
        _fail()


def _decode(point,current,identity,source):
    from app import console_read_models as rm
    if (not point or point['generation']!=current['generation'] or point['contract_version']!=rm.CONTRACT_VERSION
            or not 0<=point['version']<=current['version'] or len(point['body'])>MAX_ROW):
        _fail()
    value=json.loads(point['body'])
    _validate(value,identity,source)
    return value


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
        total=pages._totals(view,identity,metrics=tuple(set(pages.METRICS)|set(FIELDS.values())))
        value=dict(protocol=PROTOCOL,wave_id=identity,source_id=source,status=packet['t'],
            **{name:total[key] for name,key in FIELDS.items()})
        _validate(value,identity,source)
        pages._check(view)
        return value
    except (KeyError,ValueError,TypeError,RecursionError):
        _fail()


def read(session, *, project_id=None, after_id=0, limit=25):
    """Never query objects/queue/ledger/cells or write from a request."""
    from app import main, console_read_models as rm, console_read_panels as panels
    connection=session.connection()
    if not rm.route_enabled(connection,'transfer-queue',project_id or 0,fallback_global=True):
        return None
    try:
        if not rm.scopes.covers_reader(connection,'transfer-queue',project_id or 0):
            _fail()
        current=rm.state(connection)
        if not current['baseline_complete'] or not approved(connection,current,project_id or 0):
            _fail()
        wave,source=main.Wave.__table__,main.Source.__table__
        # This live page owns only navigation/labels and actual dismissal
        # eligibility, not inventory denominators or progress calculations.
        rows=list(connection.execute(select(wave.c.id,wave.c.source_id,wave.c.name,wave.c.status,
            wave.c.planned_restore_at,wave.c.restore_observed_at,source.c.name.label('source_name'))
            .join(source,source.c.id==wave.c.source_id).where(
                source.c.migration_project_id==project_id if project_id is not None else True,
                wave.c.id<after_id if after_id else True,
                or_(wave.c.status!='COMPLETED',wave.c.restore_monitor_dismissed_at.is_(None)))
            .order_by(wave.c.id.desc()).limit(limit+1)).mappings())
        more=len(rows)>limit
        rows=rows[:limit]
        ids=[row['id'] for row in rows]
        table=rm.snapshots
        points={row['scope_id']:row for row in connection.execute(select(table.c.scope_id,
            table.c.generation,table.c.contract_version,table.c.version,table.c.computed_at,
            func.substr(table.c.payload_json,1,MAX_ROW+1).label('body')).where(
                table.c.tenant_id==current['tenant_id'],table.c.scope_type==SCOPE,table.c.scope_id.in_(ids))).mappings()} if ids else {}
        if len(points)!=len(ids):
            _fail()
        health=rm.projection_health(connection,current,rm.capture_namespace.oldest(connection,current))
        reasons=list(health['reason_codes'])
        pending=connection.execute(select(facts.panel_jobs.c.scope_id).where(
            facts.panel_jobs.c.tenant_id==current['tenant_id'],facts.panel_jobs.c.family==FAMILY,
            facts.panel_jobs.c.scope_id.in_(ids)).limit(1)).first() if ids else None
        if pending:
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
                source_name=row['source_name'],status=row['status'],operational_state=row['status'],
                planned_restore_at=row['planned_restore_at'],restore=dict(requested_at=row['restore_observed_at']),
                can_dismiss=row['status']=='COMPLETED',**{key:value[key] for key in FIELDS}))
        latest=rm.state(connection)
        if (latest['tenant_id'],latest['generation'])!=(current['tenant_id'],current['generation']):
            _fail()
        info=dict(availability='STALE' if reasons else 'AVAILABLE',reason_codes=list(dict.fromkeys(reasons)),
            contract_version=rm.CONTRACT_VERSION,generation=current['generation'],
            version=min((point['version'] for point in points.values()),default=current['version']),
            computed_at=min((facts.timestamp(point['computed_at']) for point in points.values()),default=facts.timestamp(current['updated_at'])))
        panels.note_http_read(info)
        return dict(project_id=project_id,items=items,next_after_id=rows[-1]['id'] if more else None,
            generated_at=info['computed_at'],read_model=info)
    except (rm.ProjectionUnavailable,ValueError,TypeError,KeyError,RecursionError) as error:
        message=str(error) if isinstance(error,rm.ProjectionUnavailable) else 'Acompanhamento histórico persistido incompatível; necessária revisão administrativa.'
        raise HTTPException(503,detail=message,headers={'Retry-After':'5'}) from None


def compare(connection,current,project,*,budget_seconds=30,max_bytes=16*1024**2):
    """Explicit administrative reference, NEVER an HTTP read or background job.

    The caller owns a repeatable-read comparison transaction and the Root lock.
    Compare every wave, including dismissed historical rows, before its queue
    flag can be promoted. No prefix-only success and no mutation/reader rollout.
    """
    from app import main, console_read_models as rm
    if (type(budget_seconds) not in (int,float) or not math.isfinite(budget_seconds)
            or not 0<budget_seconds<=300 or type(max_bytes) is not int or not 1024<=max_bytes<=256*1024**2):
        raise ValueError('Invalid monitor reference admission')
    deadline=time.monotonic()+budget_seconds
    def query(statement):
        remaining=deadline-time.monotonic()
        if remaining<=0:
            raise rm.ProjectionUnavailable('Comparação histórica excedeu o tempo; nenhuma promoção parcial.')
        if connection.dialect.name=='postgresql':
            connection.exec_driver_sql(f"SET LOCAL statement_timeout='{max(1,min(30000,math.ceil(remaining*1000)))}ms'")
            connection.exec_driver_sql('SET LOCAL max_parallel_workers_per_gather=0')
        return connection.execute(statement)
    wave,source,objects=main.Wave.__table__,main.Source.__table__,main.ObjectRecord.__table__
    table=rm.snapshots
    checked=used=after=0
    matches=True
    try:
        while True:
            rows=list(query(select(wave.c.id,wave.c.source_id,wave.c.status).join(source,source.c.id==wave.c.source_id)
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
            conditions=(('restored',objects.c.state.in_(['RESTORED','TRANSFERRING','TRANSFERRED','VERIFIED'])),
                ('transferred',objects.c.state.in_(['TRANSFERRED','VERIFIED'])),('failed',objects.c.state=='FAILED'))
            counts={row['wave_id']:row for row in query(select(objects.c.wave_id,
                func.count(objects.c.id).label('total_files'),func.coalesce(func.sum(objects.c.size_bytes),0).label('total_bytes'),
                *[expression.label(name) for prefix,condition in conditions for expression,name in (
                    (func.coalesce(func.sum(case((condition,1),else_=0)),0),prefix+'_files'),
                    (func.coalesce(func.sum(case((condition,objects.c.size_bytes),else_=0)),0),prefix+'_bytes'))])
                .where(objects.c.wave_id.in_(ids)).group_by(objects.c.wave_id)).mappings()}
            for row in rows:
                value=values[row['id']]
                expected=counts.get(row['id'],{})
                reference={key:int(expected.get(key,0)) for key in FIELDS}
                matches=matches and value['status']==row['status'] and all(value[key]==reference[key] for key in FIELDS)
                used+=len(points[row['id']]['body'].encode('utf-8'))+len(json.dumps(reference).encode('utf-8'))
                if used>max_bytes:
                    raise rm.ProjectionUnavailable('Comparação histórica excedeu os bytes; nenhuma promoção parcial.')
                checked+=1
            after=ids[-1]
            if len(rows)<25:break
        if time.monotonic()>=deadline:
            raise rm.ProjectionUnavailable('Comparação histórica excedeu o tempo; nenhuma promoção parcial.')
        return dict(matches=matches,waves_checked=checked,reference_bytes=used)
    except (ValueError,TypeError,KeyError,RecursionError):
        _fail()
