"""Bounded values for the scalable source-report input producer.

Metadata is part of the applied Root ledger, never later live Wave/Source ORM
fields. Numeric input pages use the existing derived-cell PK; even irrelevant
dimensions are paid cursor progress, not an unbounded LIKE-filtered scan.

These functions are NOT a cross-transaction snapshot, immutable export input,
or EOF certificate. A copy-on-write coordinator must preserve their before
images and frozen membership before using pages from different Root units.
No current endpoint/adapter is redirected and no replay/enrollment starts here.
"""
import json
import math

from sqlalchemy import case, func, select

from app import console_export_jobs as jobs, console_export_inputs as inputs

VERSION = 1
MAX_PACKET = 4096
MAX_SOURCE_LEDGER = 1024**2  # Includes the existing bounded completion basis.
MAX_WAVE_LEDGER = 16384
MAX_CELL = 16384
MAX_DIMENSION = 256
MAX_PAGE = 100
METRICS = ('objects', 'bytes', 'transferred_objects', 'transferred_bytes', 'failed_objects')
ALIASES = dict(name='export_report_name', status='export_report_status',
    predicted_transfer_seconds='export_report_predicted_transfer_seconds')


class UpgradePending(jobs.Unavailable):
    pass


def columns(kind, available):
    """Private aliases: do not change another consumer's selected fields."""
    if kind not in {'sources','waves'}:
        return []
    result = []
    for name, maximum in (('name',128), ('status',64)) if kind == 'waves' else (('name',128),):
        if name in available:
            result.append(f'substr({name},1,{maximum+1}) AS {ALIASES[name]}')
    if kind == 'waves' and 'predicted_transfer_seconds' in available:
        result.append('predicted_transfer_seconds AS '+ALIASES['predicted_transfer_seconds'])
    return result


def _text(value, maximum):
    if type(value) is not str or not 1 <= len(value) <= maximum:
        raise jobs.Unavailable('EXPORT_REPORT_METADATA_INVALID')
    return value


def _integer(value, *, minimum=0, maximum=2**127-1):
    if not jobs._int(value, minimum, maximum):
        raise jobs.Unavailable('EXPORT_REPORT_VALUE_INVALID')
    return value


def _metadata(kind, value):
    if type(value) is not dict or kind not in {'sources','waves'}:
        raise jobs.Unavailable('EXPORT_REPORT_METADATA_INVALID')
    keys = {'id','name'} | ({'source_id','status','predicted_transfer_service_seconds'} if kind == 'waves' else set())
    if set(value) != keys:
        raise jobs.Unavailable('EXPORT_REPORT_METADATA_INVALID')
    _integer(value['id'], minimum=1, maximum=2**63-1)
    _text(value['name'],128)
    if kind == 'waves':
        _integer(value['source_id'], minimum=1, maximum=2**63-1)
        _text(value['status'],64)
        _integer(value['predicted_transfer_service_seconds'], maximum=2**63-1)
    jobs._json(value,MAX_PACKET)  # Includes Unicode and structural admission.
    return dict(value)


def encode(kind, row):
    if kind not in {'sources','waves'}:
        return {}
    def field(name):
        alias=ALIASES.get(name)
        return row[alias] if alias in row else row.get(name)
    try:
        value = dict(id=row.get('id'),name=field('name'))
        if kind == 'waves':
            predicted=field('predicted_transfer_seconds')
            if predicted is not None and (type(predicted) not in (int,float) or not math.isfinite(predicted)):
                raise ValueError()
            value.update(source_id=row.get('source_id'),status=field('status'),
                predicted_transfer_service_seconds=int(predicted or 0))
        value=_metadata(kind,value)
    except (ValueError, TypeError, OverflowError):
        value=None  # Known invalid is distinct from missing old coverage.
    return dict(source_report_metadata_version=VERSION,source_report_metadata=value)


def packet(kind, payload, identity):
    if (type(payload) is not dict or type(payload.get('source_report_metadata_version')) is not int
            or payload['source_report_metadata_version'] != VERSION):
        raise UpgradePending('EXPORT_REPORT_METADATA_REPLAY_REQUIRED')
    value=_metadata(kind,payload.get('source_report_metadata'))
    if value['id'] != identity or kind == 'waves' and (
            value['source_id'] != payload.get('s') or value['status'] != payload.get('t')):
        raise jobs.Unavailable('EXPORT_REPORT_METADATA_OWNER_MISMATCH')
    return value


def _owned(connection,current,budget):
    from app import console_read_models as rm
    inputs._root_budget(connection,budget)
    actual=rm.state(connection)
    if ((actual['tenant_id'],actual['generation']) != (current['tenant_id'],current['generation'])
            or actual['state'] != 'SHADOW' or not actual['capture_enabled'] or not actual['baseline_complete']):
        raise jobs.Unavailable('EXPORT_REPORT_ROOT_UNAVAILABLE')


def read_metadata(connection,current,kind,identity,budget,*,_entity_units=1):
    """Applied bounded PK only; absent membership returns None, never live ORM.

    A coordinator may pay the enclosing fixed-size source/wave phase once and
    pass zero here. Byte/deadline/Root admission is never bypassed.
    """
    from app import console_read_models as rm
    _owned(connection,current,budget)
    if kind not in {'sources','waves'} or not jobs._int(identity,1) or not jobs._int(_entity_units,0,1):
        raise ValueError('Invalid report metadata identity')
    maximum=MAX_SOURCE_LEDGER if kind=='sources' else MAX_WAVE_LEDGER
    # SQL substr bounds characters, not UTF-8 bytes. The normal writer emits
    # ASCII JSON, but admission must remain bounded for a noncanonical row.
    budget.pay(_entity_units,4*(maximum+1))
    raw=connection.scalar(select(func.substr(rm.ledger.c.payload_json,1,maximum+1)).where(
        rm.ledger.c.tenant_id == current['tenant_id'],rm.ledger.c.entity_type == kind,rm.ledger.c.entity_id == identity))
    if raw is None:
        return None
    if type(raw) is not str or len(raw)>maximum:
        raise jobs.Unavailable('EXPORT_REPORT_LEDGER_INCOMPATIBLE')
    try:
        return packet(kind,json.loads(raw),identity)
    except (TypeError,RecursionError,json.JSONDecodeError):
        raise jobs.Unavailable('EXPORT_REPORT_LEDGER_INCOMPATIBLE') from None


def read_times(connection,current,wave,budget,*,_entity_units=1):
    """Five top-one sparse index seeks, not per-object MIN/MAX or history."""
    from app import console_read_facts as facts
    _owned(connection,current,budget)
    if not jobs._int(wave,1) or not jobs._int(_entity_units,0,1):
        raise ValueError('Invalid report timing identity')
    budget.pay(_entity_units,1024)
    choices=(('objects','requested_at',False),('objects','restored_at',False),('objects','restored_at',True),
        ('transfer_lane_segments','started_at',False),('transfer_lane_segments','completed_at',True))
    result=[]
    for kind,field,last in choices:
        value=facts.edge(connection,current['tenant_id'],kind,'wave',wave,field,last=last)
        result.append(value.isoformat() if value else None)
    return dict(zip(('requested_at','first_available_at','last_available_at','transfer_started_at','transfer_completed_at'),result))


def read_cell_page(connection,current,wave,after,budget,*,limit=MAX_PAGE):
    """Every returned key advances; irrelevant dimensions have no body read.

    No prefix-filtered scan can walk a growing collection before LIMIT. Order
    and cursor comparison use the same database collation as the existing PK.
    Coordinator must freeze/replay before-images; this is a live-unit primitive.
    """
    from app import console_read_models as rm
    _owned(connection,current,budget)
    if (not jobs._int(wave,1) or type(after) is not str or len(after)>MAX_DIMENSION
            or not jobs._int(limit,1,MAX_PAGE)):
        raise ValueError('Invalid report cell cursor')
    maximum=min(limit,budget.entities-budget.used_entities)
    if maximum<1:
        raise inputs.Deferred('EXPORT_INPUT_UNIT_EXHAUSTED')
    budget.pay(maximum,maximum*(4*(MAX_CELL+1)+4*MAX_DIMENSION))
    cell=rm.cells
    body=case((func.substr(cell.c.dimension,1,4)=='all:',func.substr(cell.c.metrics_json,1,MAX_CELL+1)),else_=None)
    rows=list(connection.execute(select(func.substr(cell.c.dimension,1,MAX_DIMENSION+1).label('dimension'),body.label('body'))
        .where(cell.c.tenant_id==current['tenant_id'],cell.c.scope_type=='wave',cell.c.scope_id==wave,cell.c.dimension>after)
        .order_by(cell.c.dimension).limit(maximum)).mappings())
    for row in rows:
        if type(row['dimension']) is not str or not 1<=len(row['dimension'])<=MAX_DIMENSION:
            raise jobs.Unavailable('EXPORT_REPORT_CELL_INCOMPATIBLE')
    # Paid request capacity is conservative; no claim to count physical pages.
    return [dict(row) for row in rows]


def empty_totals():
    return dict.fromkeys(METRICS,0)


def fold(total,rows):
    """Pure numeric fold, for an admitted page of already frozen cell images."""
    if type(total) is not dict or set(total)!=set(METRICS) or type(rows) is not list or len(rows)>MAX_PAGE:
        raise jobs.Unavailable('EXPORT_REPORT_FOLD_INCOMPATIBLE')
    value={key:_integer(total[key]) for key in METRICS}
    for row in rows:
        if type(row) is not dict or set(row)!={'dimension','body'}:
            raise jobs.Unavailable('EXPORT_REPORT_CELL_INCOMPATIBLE')
        dimension=_text(row['dimension'],MAX_DIMENSION)
        if not dimension.startswith('all:'):
            if row['body'] is not None:
                raise jobs.Unavailable('EXPORT_REPORT_CELL_INCOMPATIBLE')
            continue
        raw=row['body']
        if type(raw) is not str or len(raw)>MAX_CELL:
            raise jobs.Unavailable('EXPORT_REPORT_CELL_INCOMPATIBLE')
        try:
            item=json.loads(raw)
            if type(item) is not dict or type(item.get('objects')) is not int or item['objects']<1:
                raise ValueError()
            for key in METRICS:
                value[key]=_integer(value[key]+_integer(item.get(key,0)))
        except (ValueError,TypeError,RecursionError):
            raise jobs.Unavailable('EXPORT_REPORT_CELL_INCOMPATIBLE') from None
    if (value['transferred_objects']+value['failed_objects']>value['objects'] or value['transferred_bytes']>value['bytes']):
        raise jobs.Unavailable('EXPORT_REPORT_TOTALS_INCOMPATIBLE')
    return value


def csv_values(source,wave,total,times):
    """One native 16-field row. Inputs must belong to the SAME frozen point."""
    from app import console_read_facts as facts
    source=_metadata('sources',source);wave=_metadata('waves',wave)
    if wave['source_id']!=source['id'] or type(times) is not dict or set(times)!={
            'requested_at','first_available_at','last_available_at','transfer_started_at','transfer_completed_at'}:
        raise jobs.Unavailable('EXPORT_REPORT_ROW_OWNER_MISMATCH')
    total=fold(total,[])
    try:
        dates={}
        for key,value in times.items():
            if value is not None and (type(value) is not str or len(value)>64):raise ValueError()
            dates[key]=facts.timestamp(value)
        def elapsed(end,start):
            return max(0,int((dates[end]-dates[start]).total_seconds())) if dates[end] and dates[start] else None
        return [source['name'],wave['id'],wave['name'],wave['status'],*(total[key] for key in METRICS),
            *(str(dates[key]) if dates[key] else '' for key in ('requested_at','first_available_at','last_available_at')),
            elapsed('last_available_at','requested_at'),wave['predicted_transfer_service_seconds'],
            elapsed('transfer_completed_at','transfer_started_at'),'EXCLUSIVE_LANE_SERVICE']
    except (ValueError,OverflowError,TypeError):
        raise jobs.Unavailable('EXPORT_REPORT_TIMES_INCOMPATIBLE') from None
