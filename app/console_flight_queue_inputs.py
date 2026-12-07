"""Exact queue-preview packets and coverage, separate from dispatch eligibility."""
import json

from sqlalchemy import func, select

from app import console_flight_queue_projection as projection

VERSION=1
KIND='transfer_queue_items'
DIMENSION='board:queue-inputs'
MAX_PACKET=2048


def known(value):
    return bool(value and type(value.get('board_queue_version')) is int and value['board_queue_version']==VERSION)


def encode(kind,row):
    if kind!=KIND:return {}
    required={'id','source_id','wave_id','object_id','state','size_bytes','priority_score','available_at','retry_at','restore_expires_at'}
    if not required<=row.keys():return {}
    try:
        item=projection.item({key:row['restore_expires_at' if key=='restore_expires_at' else key] for key in projection.ITEM})
        projection.lane._id(row['source_id']);projection.lane._id(row['object_id'])
        item.update(source_id=row['source_id'],object_id=row['object_id'])
    except (ValueError,TypeError,KeyError,OverflowError):item=None
    return dict(board_queue_version=VERSION,board_queue_input=item)


def packet(value,identity):
    if not known(value):
        from app.console_completion_inputs import InputUpgradePending
        raise InputUpgradePending('Ready queue metadata replay pending')
    item=value.get('board_queue_input')
    if type(item) is not dict or set(item)!=(projection.ITEM|{'source_id','object_id'}):
        raise ValueError('Invalid ready queue packet')
    result=projection.item({key:item[key] for key in projection.ITEM})
    result.update(source_id=projection.lane._id(item['source_id']),object_id=projection.lane._id(item['object_id']))
    if result!=item or result['id']!=identity or result['source_id']!=value.get('s') or result['wave_id']!=value.get('w'):
        raise ValueError('Ready queue packet ownership disagrees')
    return result


def contributions(value):
    if not known(value) or value.get('w') is None:return {}
    metrics=dict(objects=1)
    try:packet(value,value['board_queue_input']['id'])
    except (ValueError,TypeError,KeyError,OverflowError):metrics['invalid_objects']=1
    return {('wave',value['w'],DIMENSION):metrics}


def count(connection,current,wave):
    """Finite queue-state cells, independent of the number of queued objects."""
    from app import console_read_models as rm,console_flight_board_inputs as board
    cell=rm.cells
    # Alphabetic successor, not ':' -> ';': PostgreSQL locale collations may
    # assign punctuation different/ignorable weights. Validate the prefix too.
    rows=list(connection.execute(select(func.substr(cell.c.dimension,1,97),func.substr(cell.c.metrics_json,1,MAX_PACKET+1))
        .where(cell.c.tenant_id==current['tenant_id'],cell.c.scope_type=='wave',cell.c.scope_id==wave,
            cell.c.dimension>='queue',cell.c.dimension<'queuf').order_by(cell.c.dimension).limit(65)))
    if len(rows)>64:raise rm.ProjectionUnavailable('Estados da fila excedem o contrato de metadados.')
    total=0
    for dimension,raw in rows:
        value=json.loads(raw) if len(raw)<=MAX_PACKET else None
        if (type(value) is not dict or type(value.get('objects')) is not int or not 1<=value['objects']<2**63
                or not dimension.startswith('queue:') or not 1<=len(dimension[6:])<=32):
            raise rm.ProjectionUnavailable('Contagem aplicada da fila incompatível.')
        total+=value['objects']
    raw=connection.scalar(select(func.substr(cell.c.metrics_json,1,MAX_PACKET+1)).where(cell.c.tenant_id==current['tenant_id'],
        cell.c.scope_type=='wave',cell.c.scope_id==wave,cell.c.dimension==DIMENSION))
    coverage=json.loads(raw) if raw is not None and len(raw)<=MAX_PACKET else {} if raw is None else None
    if (type(coverage) is not dict or not set(coverage)<={'objects','invalid_objects'}
            or any(type(v) is not int or not 0<=v<2**63 for v in coverage.values()) or coverage.get('invalid_objects',0)):
        raise rm.ProjectionUnavailable('Cobertura da prévia da fila incompatível.')
    if coverage.get('objects',0)<total:raise board.InputsPending(KIND)
    if coverage.get('objects',0)!=total:raise rm.ProjectionUnavailable('Cobertura da fila diverge do total aplicado.')
    if total==0 and connection.execute(select(rm.facts.facts.c.entity_id).where(rm.facts.facts.c.tenant_id==current['tenant_id'],
            rm.facts.facts.c.entity_type==KIND,rm.facts.facts.c.wave_id==wave).order_by(rm.facts.facts.c.entity_id).limit(1)).first():
        raise board.InputsPending(KIND)
    return total
