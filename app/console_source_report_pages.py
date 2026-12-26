"""Paid per-wave source reports and indexed, metadata-only public pages.

Rows are independent published points, not a frozen cross-page export. The
separate CSV coordinator owns that stronger contract. No source-wide wave
array, object scan or growing attempt dimension is read by this producer.
"""
import base64
from collections import defaultdict
import json
import math
import time

from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder
from sqlalchemy import func, literal, select, text, union_all
from sqlalchemy.exc import DBAPIError

from app import console_read_facts as facts, console_source_report_metadata as planning
from app import console_export_report_values as metadata

VERSION = 2
ROW_FAMILY = 'source-report-wave'
ROW_SCOPE = 'ui/'+ROW_FAMILY
PAGE_SIZE = 20
MAX_DIMENSIONS = 256  # Finite state x S3 storage-class dimensions only.
MAX_CELL = 4096
MAX_ROW = 16384
MAX_HEADER = 8*1024**2  # Existing supported scope: <=1000 prefixes of <=1024 chars.
METRICS = ('objects','bytes','transferred_objects','transferred_bytes','failed_objects',
    'restore_requested_objects','restore_available_objects','expired_objects')
WAVE_FIELDS=frozenset(('wave_id','wave_name','status',*METRICS[:5],'restore','predicted_transfer_seconds',
    'predicted_transfer_service_seconds','transfer_calendar_elapsed_seconds','transfer_forecast_basis',
    'planned_restore_at','planned_transfer_start_at'))
RESTORE_TIMES=('requested_at','first_available_at','last_available_at','earliest_expiry_at','latest_expiry_at')
RESTORE_COUNTS=('expired_objects','requested_objects','available_objects','pending_objects')


def _date(value):
    try:
        if value is not None and (type(value) is not str or len(value)>64 or facts.timestamp(value) is None):
            _fail()
    except (ValueError,TypeError,OverflowError):
        _fail()


def validate_header(value,identity):
    if set(value)!={'report_protocol','source','generated_at'} or type(value.get('source')) is not dict:
        _fail()
    source=value['source']
    bounds=dict(name=128,s3_bucket=255,s3_prefix=1024,aws_region=64,destination_bucket=255)
    if (set(source)!={'id','s3_prefixes',*bounds} or type(source['id']) is not int or source['id']!=identity
            or any(type(source[key]) is not str or len(source[key])>maximum for key,maximum in bounds.items())
            or type(source['s3_prefixes']) is not list or not 1<=len(source['s3_prefixes'])<=1000
            or any(type(prefix) is not str or len(prefix)>1024 for prefix in source['s3_prefixes'])):
        _fail()
    if value['generated_at'] is None:
        _fail()
    _date(value['generated_at'])


def validate_row(value,source,identity):
    if (set(value)!={'report_protocol','source_id','wave'} or type(value.get('source_id')) is not int
            or value['source_id']!=source or type(value.get('wave')) is not dict):
        _fail()
    wave=value['wave']
    if (set(wave)!=WAVE_FIELDS or type(wave['wave_id']) is not int or wave['wave_id']!=identity
            or type(wave['wave_name']) is not str or not 1<=len(wave['wave_name'])<=128
            or type(wave['status']) is not str or not 1<=len(wave['status'])<=64
            or wave['transfer_forecast_basis']!='EXCLUSIVE_LANE_SERVICE'
            or any(type(wave[key]) is not int or not 0<=wave[key]<2**127 for key in (*METRICS[:5],
                'predicted_transfer_seconds','predicted_transfer_service_seconds'))
            or wave['predicted_transfer_seconds']!=wave['predicted_transfer_service_seconds']
            or wave['transferred_objects']+wave['failed_objects']>wave['objects']
            or wave['transferred_bytes']>wave['bytes']):
        _fail()
    for key in ('planned_restore_at','planned_transfer_start_at'):
        _date(wave[key])
    timing=wave['restore']
    if type(timing) is not dict or set(timing)!={*RESTORE_TIMES,*RESTORE_COUNTS,
            'restore_elapsed_seconds','average_availability_interval_seconds'}:
        _fail()
    for key in RESTORE_TIMES:
        _date(timing[key])
    if any(type(timing[key]) is not int or not 0<=timing[key]<2**127 for key in RESTORE_COUNTS):
        _fail()
    for value in (timing['restore_elapsed_seconds'],wave['transfer_calendar_elapsed_seconds']):
        if value is not None and (type(value) is not int or not 0<=value<2**63):
            _fail()
    interval=timing['average_availability_interval_seconds']
    if interval is not None and (type(interval) not in (int,float) or not math.isfinite(interval) or interval<0):
        _fail()
    if (not 0<=timing['expired_objects']<=timing['requested_objects']<=wave['objects']
            or timing['available_objects']>timing['requested_objects']
            or timing['pending_objects']!=timing['requested_objects']-timing['available_objects']):
        _fail()


def _fail():
    from app.console_read_models import ProjectionUnavailable
    raise ProjectionUnavailable('Relatório da source em preparação ou incompatível; nenhum cálculo foi iniciado pela leitura.')


def _check(view):
    from app import console_read_models as rm,console_read_panels as panels
    if panels.current(view.session) is not view:
        raise RuntimeError('Source report producer requires the admitted builder')
    if view.deadline is not None and time.monotonic() >= view.deadline:
        _fail()
    current = rm.state(view.connection)
    if current['tenant_id'] != view.tenant:
        _fail()
    return current


def _json(value, maximum):
    # Keep the existing1000 x1024-character source scope within8MiB even
    # for non-BMP Unicode. ASCII surrogate escaping would expand it to12MiB.
    try:
        raw=json.dumps(jsonable_encoder(value),ensure_ascii=False,allow_nan=False,separators=(',',':'),sort_keys=True)
        if len(raw)>maximum or len(raw.encode('utf-8'))>maximum:
            _fail()
    except (UnicodeError,ValueError,TypeError,RecursionError):
        _fail()
    return raw


def header(view, identity):
    """Only bounded source metadata, never enumerate its waves or objects."""
    from app import main
    _check(view)
    table=main.Source.__table__
    bounds=dict(name=128,s3_bucket=255,s3_prefix=1024,aws_region=64,destination_bucket=255)
    prefix=main.SourcePrefix.__table__
    prefix_page=select(prefix.c.id,func.substr(prefix.c.prefix,1,1025).label('prefix'))\
        .where(prefix.c.source_id==identity).order_by(prefix.c.id).limit(1001).subquery()
    head=select(literal(0).label('item_type'),table.c.id.label('item_id'),
        *(func.substr(table.c[name],1,limit+1).label(name) for name,limit in bounds.items()),
        literal(None).label('prefix')).where(table.c.id==identity)
    children=select(literal(1),prefix_page.c.id,*(literal(None) for _name in bounds),prefix_page.c.prefix)
    # One SQL snapshot: READ COMMITTED Root must not combine an old scalar
    # scope with a concurrently replaced set of prefix rows.
    result=list(view.connection.execute(union_all(head,children).order_by('item_type','item_id')).mappings())
    if not result or result[0]['item_type']!=0:
        return None
    row={name:result[0][name] for name in bounds}
    row['id']=identity
    if any(type(row[name]) is not str or len(row[name])>limit for name,limit in bounds.items()):
        _fail()
    prefixes=[item['prefix'] for item in result[1:]]
    if len(prefixes)>1000 or any(type(value) is not str or len(value)>1024 for value in prefixes):
        _fail()
    source=dict(row,s3_prefixes=main.normalize_source_prefixes(prefixes,row['s3_prefix']))
    value=dict(report_protocol=VERSION,source=source,generated_at=main.utcnow())
    _json(value,MAX_HEADER)
    _check(view)
    return value


def _totals(view, identity, *, metrics=METRICS, storage_classes=None, restore_pending=None):
    from app import console_read_models as rm
    cell=rm.cells
    # No attempt:<id>/history scan; every selected key has the fixed all:
    # prefix and every body has a SQL-side byte-independent character bound.
    page=list(view.connection.execute(select(func.substr(cell.c.dimension,1,257),
        func.substr(cell.c.metrics_json,1,MAX_CELL+1)).where(cell.c.tenant_id==view.tenant,
            cell.c.scope_type=='wave',cell.c.scope_id==identity,
            cell.c.dimension>='all',cell.c.dimension<'alm')
        .order_by(cell.c.dimension).limit(MAX_DIMENSIONS+1)))
    if len(page)>MAX_DIMENSIONS:
        _fail()
    total=defaultdict(int)
    try:
        for dimension,raw in page:
            if (type(dimension) is not str or len(dimension)>256 or not dimension.startswith('all:')
                    or type(raw) is not str or len(raw)>MAX_CELL):
                _fail()
            packet=json.loads(raw,parse_constant=lambda _value:_fail())
            if type(packet) is not dict or type(packet.get('objects')) is not int or packet['objects']<1:
                _fail()
            if restore_pending is not None:
                from app.restore_monitor_totals import DELIVERED, add_pending
                _, state, tier = dimension.split(':', 2)
                if state not in DELIVERED:
                    add_pending(restore_pending, tier, packet.get('restore_requested_objects', 0),
                                packet.get('restore_requested_bytes', 0))
            if storage_classes is not None:
                tier = dimension.split(':', 2)[-1]
                if tier and tier != 'UNKNOWN':
                    entry = storage_classes.setdefault(tier, dict(objects=0, bytes=0))
                    entry['objects'] += packet['objects']
                    entry['bytes'] += packet.get('bytes', 0)
            for key in metrics:
                # _metrics omits zero values, including bytes for empty files.
                value=packet.get(key,0)
                if type(value) is not int or not 0<=value<2**127:
                    _fail()
                total[key]+=value
                if total[key]>=2**127:
                    _fail()
        if (total['transferred_objects']+total['failed_objects']>total['objects']
                or total['transferred_bytes']>total['bytes']
                or total['restore_available_objects']>total['restore_requested_objects']
                or not 0<=total['expired_objects']<=total['restore_requested_objects']<=total['objects']):
            _fail()
    except (ValueError,TypeError,RecursionError):
        _fail()
    return total


def row(view, identity):
    from app import console_read_models as rm
    current=_check(view)
    raw=view.connection.scalar(select(func.substr(rm.ledger.c.payload_json,1,metadata.MAX_WAVE_LEDGER+1)).where(
        rm.ledger.c.tenant_id==view.tenant,rm.ledger.c.entity_type=='waves',rm.ledger.c.entity_id==identity))
    if raw is None:
        return None
    try:
        if len(raw)>metadata.MAX_WAVE_LEDGER:
            _fail()
        packet=json.loads(raw)
        wave=metadata.packet('waves',packet,identity)
        plans=planning.packet(packet)
        if not rm.scopes.source_allowed(view.connection,wave['source_id']):
            return None
    except (ValueError,TypeError,RecursionError):
        _fail()
    total=_totals(view,identity)
    timing=view.timing(identity,totals=total)
    first=facts.edge(view.connection,view.tenant,'transfer_lane_segments','wave',identity,'started_at')
    last=facts.edge(view.connection,view.tenant,'transfer_lane_segments','wave',identity,'completed_at',last=True)
    elapsed=max(0,int((last-first).total_seconds())) if first and last else None
    value=dict(report_protocol=VERSION,source_id=wave['source_id'],wave=dict(
        wave_id=identity,wave_name=wave['name'],status=wave['status'],
        **{key:total[key] for key in METRICS[:5]},restore=timing,
        predicted_transfer_seconds=wave['predicted_transfer_service_seconds'],
        predicted_transfer_service_seconds=wave['predicted_transfer_service_seconds'],
        transfer_calendar_elapsed_seconds=elapsed,transfer_forecast_basis='EXCLUSIVE_LANE_SERVICE',**plans))
    _json(value,MAX_ROW)
    _check(view)
    return value


def _snapshot(connection,current,scope,identity,maximum):
    from app import console_read_models as rm
    table=rm.snapshots
    columns=[func.substr(column,1,maximum+1).label(column.name) if column.name=='payload_json' else column for column in table.c]
    value=connection.execute(select(*columns).where(table.c.tenant_id==current['tenant_id'],
        table.c.scope_type==scope,table.c.scope_id==identity)).mappings().first()
    try:
        if (not value or value['generation']!=current['generation'] or value['contract_version']!=rm.CONTRACT_VERSION
                or not 0<=value['version']<=current['version'] or len(value['payload_json'])>maximum):
            _fail()
        payload=json.loads(value['payload_json'],parse_constant=lambda _v:_fail())
        if type(payload) is not dict or type(payload.get('report_protocol')) is not int or payload['report_protocol']!=VERSION:
            _fail()
    except (TypeError,ValueError,RecursionError):
        _fail()
    return payload,dict(version=value['version'],computed_at=value['computed_at'],generation=value['generation'])


def identities(connection,tenant,source,after=0,limit=PAGE_SIZE):
    table=facts.facts
    return list(connection.scalars(select(table.c.entity_id).where(table.c.tenant_id==tenant,
        table.c.entity_type=='waves',table.c.source_id==source,table.c.entity_id>after)
        .order_by(table.c.entity_id).limit(limit)))


def _cursor(current,source,after):
    value=[VERSION,current['tenant_id'],current['generation'],source,after]
    return base64.urlsafe_b64encode(json.dumps(value,separators=(',',':')).encode()).decode().rstrip('=')


def _after(value,current,source):
    if value is None:
        return 0
    try:
        if type(value) is not str or not 1<=len(value)<=512:
            raise ValueError()
        packet=json.loads(base64.b64decode(value+'='*((-len(value))%4),altchars=b'-_',validate=True))
        if (type(packet) is not list or len(packet)!=5 or type(packet[0]) is not int or packet[:4]!=[
                VERSION,current['tenant_id'],current['generation'],source]
                or type(packet[3]) is not int or type(packet[4]) is not int or not 0<packet[4]<2**63):
            raise ValueError()
        return packet[4]
    except (ValueError,TypeError,UnicodeError):
        raise HTTPException(409,detail='Página incompatível com esta source/geração; recomece pela primeira página.') from None


def proof_route(current):
    # Reuse the bounded administrative route journal, not another proof
    # table. An old whole-JSON approval cannot silently enroll protocol2, and
    # a replacement Root generation needs its own complete comparison.
    try:
        generation=current['generation']
        if type(generation) is not str or len(generation)!=32:
            _fail()
        raw=bytes.fromhex(generation)
        if len(raw)!=16:
            _fail()
    except ValueError:
        _fail()
    # Lossless UUID encoding fits the existing32-character route PK even on
    # PostgreSQL; no truncated digest or schema widening is required.
    return f"sr{VERSION}:"+base64.urlsafe_b64encode(raw).decode().rstrip('=')


def read(session,identity,*,after=None,limit=PAGE_SIZE):
    from app import console_read_models as rm,console_read_panels as panels
    if panels.current(session) is not None or session.info.get('console_projection_validation'):
        return None
    if type(identity) is not int or not 0<identity<2**63:
        raise HTTPException(422,detail='Source deve possuir um ID int64 positivo.')
    connection=session.connection()
    if not rm.route_enabled(connection,'source-report',identity,fallback_global=True):
        return None
    if type(limit) is not int or not 1<=limit<=PAGE_SIZE:
        raise HTTPException(422,detail='Limite de página deve estar entre 1 e 20.')
    if not connection.execute(text('SELECT id FROM sources WHERE id=:id'),dict(id=identity)).first():
        raise HTTPException(404,detail='Source not found')
    try:
        current=rm.state(connection)
        proof=connection.execute(select(rm.routes.c.enabled,rm.routes.c.verified_version).where(
            rm.routes.c.tenant_id==rm.route_owner(current),rm.routes.c.route==proof_route(current),
            rm.routes.c.scope_id==identity)).first()
        if not proof or proof[0] is not True or type(proof[1]) is not int or not 0<=proof[1]<=current['version']:
            _fail()
        if (not rm.scopes.covers_reader(connection,'source-report',identity) or not current['baseline_complete']
                and not rm.scopes.retain_during_expansion(connection,'ui/source-report',identity)):
            _fail()
        cursor=_after(after,current,identity)
        head,point=_snapshot(connection,current,'ui/source-report',identity,MAX_HEADER)
        validate_header(head,identity)
        page=identities(connection,current['tenant_id'],identity,cursor,limit+1)
        values=[];points=[]
        stale=connection.execute(select(facts.panel_jobs.c.family).where(facts.panel_jobs.c.tenant_id==current['tenant_id'],
            facts.panel_jobs.c.family=='source-report',facts.panel_jobs.c.scope_id==identity).limit(1)).first() is not None
        for wave_id in page[:limit]:
            item,row_point=_snapshot(connection,current,ROW_SCOPE,wave_id,MAX_ROW)
            validate_row(item,identity,wave_id)
            values.append(item['wave']);points.append(dict(wave_id=wave_id,**row_point))
            stale=stale or connection.execute(select(facts.panel_jobs.c.family).where(
                facts.panel_jobs.c.tenant_id==current['tenant_id'],facts.panel_jobs.c.family==ROW_FAMILY,
                facts.panel_jobs.c.scope_id==wave_id).limit(1)).first() is not None
        fresh=rm.state(connection)
        if (fresh['tenant_id'],fresh['generation'])!=(current['tenant_id'],current['generation']):
            _fail()
        health=rm.projection_health(connection,current,rm.capture_namespace.oldest(connection,current))
        if stale or rm.membership.panel_blocked(connection,current['tenant_id'],'source-report',identity):
            health=dict(health,availability='STALE',reason_codes=list(dict.fromkeys(health['reason_codes']+['REPORT_ROWS_PENDING'])))
        info=dict(health,contract_version=rm.CONTRACT_VERSION,generation=point['generation'],
            version=min(item['version'] for item in [point,*points]),
            computed_at=min(facts.timestamp(item['computed_at']) for item in [point,*points]))
        panels.note_http_read(info)
        return dict(head,waves=values,read_model=info,pagination=dict(protocol=VERSION,order='WAVE_ID_ASC',
            consistency='LIVE_PUBLISHED_ROWS',limit=limit,next=_cursor(current,identity,page[limit-1]) if len(page)>limit else None,
            wave_points=points))
    except rm.ProjectionUnavailable as error:
        raise HTTPException(503,detail=str(error),headers={'Retry-After':'5'}) from error
    except DBAPIError:
        raise HTTPException(503,detail='Metadados do relatório indisponíveis; nenhum recálculo foi iniciado.',
            headers={'Retry-After':'5'}) from None


def configure_reader(engine,identity,*,promote=False,demote=False,max_bytes=None,budget_seconds=None):
    """Explicit bounded-memory native comparison, never an HTTP fallback.

    The complete source is checked in twenty-wave metadata pages under the
    existing Root lock/RR reference transaction. Total byte/time admission is
    explicit; exceeding it refuses promotion, never certifies a prefix.
    """
    from types import SimpleNamespace
    from sqlalchemy import event,update
    from sqlalchemy.orm import Session
    from app import main,console_read_models as rm,console_read_panels as panels
    from app.console_generation_admin import admitted
    max_bytes=64*1024**2 if max_bytes is None else max_bytes
    budget_seconds=30. if budget_seconds is None else budget_seconds
    if (type(identity) is not int or not 0<identity<2**63 or type(max_bytes) is not int
            or not MAX_HEADER<=max_bytes<=2**31 or type(budget_seconds) not in (int,float)
            or not 0<budget_seconds<=120):
        raise ValueError('Invalid source report reference admission')
    rm.generation_context.require_active()
    deadline=time.monotonic()+budget_seconds
    with admitted(engine),panels._comparison_transaction(engine) as connection:
        if connection.dialect.name=='postgresql':
            connection.exec_driver_sql(f"SET LOCAL statement_timeout='{max(1,min(30000,int(1000*budget_seconds)))}ms'")
            connection.exec_driver_sql("SET LOCAL lock_timeout='250ms'")
        if not rm._lock(connection):
            _fail()
        current=rm.state(connection)
        if demote:
            # An explicit OFF must override an inherited old global flag as
            # well. Merely updating a missing exact row would leave it ON.
            rm._upsert(connection,rm.routes,dict(tenant_id=rm.route_owner(current),route='source-report',
                scope_id=identity,enabled=False,verified_version=0,verified_at=rm.now()),
                ('tenant_id','route','scope_id'),('enabled',))
            connection.execute(update(rm.routes).where(rm.routes.c.tenant_id==rm.route_owner(current),
                rm.routes.c.route==proof_route(current),rm.routes.c.scope_id==identity).values(enabled=False))
            return dict(family='source-report',scope_id=identity,enabled=False)
        if (current['state']!='SHADOW' or not current['baseline_complete'] or not facts.ready(connection,current['tenant_id'])
                or not rm.scopes.covers_reader(connection,'source-report',identity)
                or rm.capture_namespace.pending(connection,current['tenant_id'])
                or rm.membership.panel_blocked(connection,current['tenant_id'],'source-report',identity)):
            _fail()
        candidate,header_point=_snapshot(connection,current,'ui/source-report',identity,MAX_HEADER)
        validate_header(candidate,identity)
        if connection.execute(select(facts.panel_jobs.c.scope_id).where(facts.panel_jobs.c.tenant_id==current['tenant_id'],
            facts.panel_jobs.c.family=='source-report',facts.panel_jobs.c.scope_id==identity).limit(1)).first():
            _fail()
        with panels.building(connection,current['tenant_id']) as view:
            expected_header=header(view,identity)
        if expected_header is None:
            _fail()
        matches=(set(candidate)=={'source','generated_at','report_protocol'} and candidate['source']==expected_header['source'])
        used=len(_json(candidate,MAX_HEADER).encode('utf-8'))+len(_json(expected_header,MAX_HEADER).encode('utf-8'))
        session=Session(bind=connection,autoflush=False,join_transaction_mode='rollback_only')
        session.info['console_projection_validation']=True
        def read_only(_c,_cursor,sql,*_a):
            if sql.lstrip().split(None,1)[0].lower() in {'insert','update','delete','create','alter','drop'}:
                raise RuntimeError('Source report reference attempted a write')
        event.listen(connection,'before_cursor_execute',read_only)
        after=0;checked=0
        try:
            while True:
                if time.monotonic()>=deadline or used>max_bytes:
                    raise rm.ProjectionUnavailable('Comparação completa excedeu a admissão de tempo/bytes; nenhuma promoção parcial.')
                if connection.dialect.name=='postgresql':
                    milliseconds=max(1,min(30000,int(1000*(deadline-time.monotonic()))))
                    connection.exec_driver_sql(f"SET LOCAL statement_timeout='{milliseconds}ms'")
                    connection.exec_driver_sql("SET LOCAL max_parallel_workers_per_gather=0")
                table=main.Wave.__table__
                originals=list(connection.execute(select(table.c.id,func.substr(table.c.name,1,129).label('name'),
                    func.substr(table.c.status,1,65).label('status'),table.c.predicted_transfer_seconds,
                    table.c.planned_restore_at,table.c.planned_transfer_start_at)
                    .where(table.c.source_id==identity,table.c.id>after).order_by(table.c.id).limit(PAGE_SIZE)).mappings())
                expected_ids=[item['id'] for item in originals]
                if identities(connection,current['tenant_id'],identity,after,PAGE_SIZE)!=expected_ids:
                    matches=False
                for original in originals:
                    wave_id=original['id']
                    actual,point=_snapshot(connection,current,ROW_SCOPE,wave_id,MAX_ROW)
                    validate_row(actual,identity,wave_id)
                    if connection.execute(select(facts.panel_jobs.c.scope_id).where(facts.panel_jobs.c.tenant_id==current['tenant_id'],
                        facts.panel_jobs.c.family==ROW_FAMILY,facts.panel_jobs.c.scope_id==wave_id).limit(1)).first():
                        _fail()
                    with panels.at_time(point['computed_at']):
                        expected=main.source_report_wave_reference(SimpleNamespace(**original),session)
                    used+=len(_json(actual,MAX_ROW).encode('utf-8'))+len(_json(expected,MAX_ROW).encode('utf-8'))
                    if used>max_bytes:
                        raise rm.ProjectionUnavailable('Comparação completa excedeu a admissão de bytes; nenhuma promoção parcial.')
                    matches=matches and actual.get('source_id')==identity and panels._canonical(actual.get('wave'))==panels._canonical(jsonable_encoder(expected))
                    checked+=1
                if len(originals)<PAGE_SIZE:
                    break
                after=originals[-1]['id']
            if time.monotonic()>=deadline:
                raise rm.ProjectionUnavailable('Comparação completa excedeu a admissão de tempo; nenhuma promoção parcial.')
        finally:
            event.remove(connection,'before_cursor_execute',read_only)
            session.close()
        if promote:
            if not matches:
                raise rm.ProjectionUnavailable('Divergência no relatório completo da source; leitura não promovida.')
            rm._upsert(connection,rm.routes,dict(tenant_id=rm.route_owner(current),route='source-report',scope_id=identity,
                enabled=True,verified_version=current['version'],verified_at=rm.now()),
                ('tenant_id','route','scope_id'),('enabled','verified_version','verified_at'))
            rm._upsert(connection,rm.routes,dict(tenant_id=rm.route_owner(current),route=proof_route(current),scope_id=identity,
                enabled=True,verified_version=current['version'],verified_at=rm.now()),
                ('tenant_id','route','scope_id'),('enabled','verified_version','verified_at'))
        return dict(family='source-report',scope_id=identity,matches=matches,version=current['version'],waves_checked=checked,
            report_protocol=VERSION,reference_bytes=used,enabled=bool(promote and matches),promoted=bool(promote and matches))
