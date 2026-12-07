"""Sparse applied capacity inputs, not a public or frozen capacity profile.

Runtime positives and source positives have independent temporal seeks. Source
project moves replace ONE owner row, never rewrite the measurement history.
The future same-point hierarchy must freeze these pages and merge per-source
heads; joining/filtering a global history in an HTTP request is not permitted.
"""
import json
import math

from sqlalchemy import (BigInteger,Boolean,Column,DateTime,Float,Index,Integer,MetaData,
    String,Table,Text,delete,func,inspect,select,text,tuple_,update)

from app.console_read_facts import timestamp

VERSION=1
FAMILY='flight-capacity-replay'
RUNTIME='runtime_lane_measurements'
SOURCE='transfer_lane_measurements'
KINDS=('sources',SOURCE,RUNTIME)
INDEPENDENT=(RUNTIME,)
MAX_PAGE=8
metadata=MetaData()
observations=Table('console_flight_capacity_observations',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('entity_type',String(64),primary_key=True),
    Column('entity_id',BigInteger,primary_key=True),Column('protocol',Integer,nullable=False),
    Column('classification',String(16),nullable=False),Column('source_id',BigInteger),
    Column('observed_at',DateTime(timezone=True)),Column('mbps',Float),
    Index('ix_flight_capacity_observed','tenant_id','entity_type','classification','observed_at','entity_id'),
    Index('ix_flight_capacity_source','tenant_id','entity_type','classification','source_id','observed_at','entity_id'))
owners=Table('console_flight_capacity_owners',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('source_id',BigInteger,primary_key=True),
    Column('protocol',Integer,nullable=False),Column('valid',Boolean,nullable=False),Column('project_id',BigInteger),
    Index('ix_flight_capacity_project','tenant_id','project_id','source_id'),
    Index('ix_flight_capacity_owner_guard','tenant_id','valid','source_id'))
replays=Table('console_flight_capacity_replays',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('entity_type',String(64),primary_key=True),
    Column('protocol',Integer,nullable=False),Column('root_generation',String(32),nullable=False),
    Column('cursor_id',BigInteger,nullable=False),Column('eof',Boolean,nullable=False),
    Column('done',Boolean,nullable=False),Column('waiting_json',Text,nullable=False))


def preflight(connection,*,mandatory=False):
    inspector=inspect(connection);found=[inspector.has_table(t.name) for t in metadata.sorted_tables]
    if not any(found) and not mandatory:return False
    if not all(found):raise ValueError('Capacity input family is absent or partial')
    for table in metadata.sorted_tables:
        actual={c['name']:c for c in inspector.get_columns(table.name)}
        if set(actual)!=set(table.c.keys()) or inspector.get_pk_constraint(table.name)['constrained_columns']!=[c.name for c in table.primary_key]:
            raise ValueError('Capacity input shape is incompatible')
        for expected in table.c:
            field=actual[expected.name];compatible=isinstance(field['type'],type(expected.type))
            if isinstance(expected.type,BigInteger) and connection.dialect.name=='sqlite':compatible=isinstance(field['type'],Integer)
            if isinstance(expected.type,String) and not isinstance(expected.type,Text):compatible=compatible and field['type'].length==expected.type.length
            if isinstance(expected.type,DateTime) and connection.dialect.name=='postgresql':compatible=compatible and field['type'].timezone
            if not compatible or field['nullable']!=expected.nullable:raise ValueError('Capacity input field is incompatible')
        indices={i['name']:i['column_names'] for i in inspector.get_indexes(table.name)}
        if any(indices.get(i.name)!=[c.name for c in i.columns] for i in table.indexes):raise ValueError('Capacity input index is incompatible')
    return True


def install(connection):
    revision=connection.scalar(text('SELECT version FROM raijin_schema_revisions ORDER BY version DESC LIMIT 1')) \
        if inspect(connection).has_table('raijin_schema_revisions') else 0
    if not preflight(connection,mandatory=(revision or 0)>=116):metadata.create_all(connection)


def _id(value,nullable=False):
    if value is None and nullable:return None
    if type(value) is not int or not 0<value<2**63:raise ValueError('Invalid capacity identity')
    return value


def _packet(kind,value):
    if type(value) is not dict:raise ValueError('Invalid capacity metadata')
    if kind=='sources':
        if set(value)!={'id','project_id'}:raise ValueError('Invalid capacity owner shape')
        return dict(id=_id(value['id']),project_id=_id(value['project_id'],True))
    if kind not in (RUNTIME,SOURCE) or set(value)!={'id','source_id','observed_at','mbps'}:raise ValueError('Invalid capacity sample shape')
    rate=value['mbps'];at=value['observed_at'];source=value['source_id']
    if type(rate) not in (int,float) or not math.isfinite(rate) or type(at) is not str or len(at)>64 or timestamp(at) is None:
        raise ValueError('Invalid capacity measurement')
    if kind==RUNTIME and source is not None:raise ValueError('Runtime observation has a source')
    return dict(id=_id(value['id']),source_id=None if kind==RUNTIME else _id(source),observed_at=timestamp(at).isoformat(),mbps=float(rate))


def encode(kind,row):
    if kind not in KINDS:return {}
    try:
        value=(dict(id=row['id'],project_id=row['migration_project_id']) if kind=='sources' else
            dict(id=row['id'],source_id=row['source_id'] if kind==SOURCE else None,
                observed_at=timestamp(row['observed_at']).isoformat(),mbps=row['aggregate_mbps']))
        value=_packet(kind,value)
    except (ValueError,TypeError,KeyError,AttributeError,OverflowError):value=None
    return dict(capacity_input_version=VERSION,capacity_input=value)


def packet(kind,identity,value):
    if type(value.get('capacity_input_version')) is not int or value['capacity_input_version']!=VERSION:
        raise ValueError('Capacity metadata replay pending')
    result=_packet(kind,value.get('capacity_input'))
    if result['id']!=identity or kind==SOURCE and result['source_id']!=value.get('s') \
            or kind=='sources' and result['project_id']!=value.get('p'):
        raise ValueError('Capacity metadata ownership disagrees')
    return result


def sync(connection,current,changes):
    selected={key:value for key,value in changes.items() if key[0] in KINDS}
    if len(selected)>1000:raise ValueError('Capacity replacement exceeds Root batch')
    owner_ids=[];sample_ids=[];owner_rows=[];sample_rows=[]
    for (kind,identity),value in selected.items():
        _id(identity)
        if kind=='sources':
            owner_ids.append(identity)
            if value is not None:
                try:item=packet(kind,identity,value)
                except (ValueError,TypeError,KeyError,OverflowError):item=None
                owner_rows.append(dict(tenant_id=current['tenant_id'],source_id=identity,protocol=VERSION,
                    valid=item is not None,project_id=item['project_id'] if item else None))
        else:
            sample_ids.append((kind,identity))
            if value is None:continue
            try:item=packet(kind,identity,value)
            except (ValueError,TypeError,KeyError,OverflowError):item=None
            # Zeros/negative samples never occupy temporal pages. Unknowns are
            # quarantined explicitly, never confused with an empty valid lane.
            if item is not None and item['mbps']<=0:continue
            sample_rows.append(dict(tenant_id=current['tenant_id'],entity_type=kind,entity_id=identity,
                protocol=VERSION,classification='POSITIVE' if item else 'INVALID',
                source_id=item['source_id'] if item else None,observed_at=timestamp(item['observed_at']) if item else None,
                mbps=item['mbps'] if item else None))
    if owner_ids:
        connection.execute(delete(owners).where(owners.c.tenant_id==current['tenant_id'],owners.c.source_id.in_(owner_ids)))
    if sample_ids:
        connection.execute(delete(observations).where(observations.c.tenant_id==current['tenant_id'],
            tuple_(observations.c.entity_type,observations.c.entity_id).in_(sample_ids)))
    if owner_rows:connection.execute(owners.insert(),owner_rows)
    if sample_rows:connection.execute(observations.insert(),sample_rows)


def prepare(connection,current,*,fresh=False):
    from app import console_read_models as rm
    if not current['capture_enabled']:return
    existing={r['entity_type']:r for r in connection.execute(select(replays).where(replays.c.tenant_id==current['tenant_id'])).mappings()}
    for kind in KINDS:
        if kind not in existing:
            connection.execute(replays.insert().values(tenant_id=current['tenant_id'],entity_type=kind,protocol=VERSION,
                root_generation=current['generation'],cursor_id=0,eof=fresh,done=fresh,waiting_json='[]'))
    if not fresh and any(kind not in existing or not existing[kind]['done'] for kind in KINDS):
        stamp=rm.now()
        rm._upsert(connection,rm.facts.panel_jobs,dict(tenant_id=current['tenant_id'],family=FAMILY,scope_id=0,
            queued_at=stamp,due_at=stamp,attempts=0,requested_version=current['version']),
            ('tenant_id','family','scope_id'),('requested_version',))


def prepare_independent_facts(connection,current):
    """Only these kinds use their own completeness, never reset other facts."""
    from app import console_read_models as rm
    for kind in INDEPENDENT:
        if connection.execute(select(rm.facts.checkpoint.c.entity_type).where(rm.facts.checkpoint.c.tenant_id==current['tenant_id'],
                rm.facts.checkpoint.c.entity_type==kind)).first() is None:
            connection.execute(rm.facts.checkpoint.insert().values(tenant_id=current['tenant_id'],entity_type=kind,cursor_id=0,done=True))


def _controls(connection,current):
    rows=list(connection.execute(select(*(func.substr(c,1,1025).label(c.name) if c.name=='waiting_json' else c for c in replays.c))
        .where(replays.c.tenant_id==current['tenant_id']).limit(4)).mappings())
    if {r['entity_type'] for r in rows}!=set(KINDS):raise ValueError('Capacity coverage is incomplete')
    result={}
    for row in rows:
        if (row['protocol']!=VERSION or row['root_generation']!=current['generation']
                or type(row['cursor_id']) is not int or not 0<=row['cursor_id']<2**63
                or type(row['eof']) is not bool or type(row['done']) is not bool
                or len(row['waiting_json'])>1024):raise ValueError('Invalid capacity replay checkpoint')
        waiting=json.loads(row['waiting_json'])
        if type(waiting) is not list or len(waiting)>MAX_PAGE or waiting!=sorted({_id(i) for i in waiting}) \
                or any(i>row['cursor_id'] for i in waiting) or row['done'] and (not row['eof'] or waiting):
            raise ValueError('Invalid capacity replay acknowledgements')
        result[row['entity_type']]=dict(row,waiting=waiting)
    return result


def advance(connection,current,limit):
    from app import console_flight_lane_builds as builds
    builds._check(connection,current)
    if type(limit) is not int or not 1<=limit<=1000:raise ValueError('Invalid capacity replay budget')
    with connection.begin_nested():
        result=_advance(connection,current,limit)
        builds._check(connection,current)
        return result


def _advance(connection,current,limit):
    from app import console_read_models as rm
    controls=_controls(connection,current)
    row=next((controls[k] for k in KINDS if not controls[k]['done']),None)
    if row is None:return 1,True
    kind=row['entity_type'];key=(replays.c.tenant_id==current['tenant_id'],replays.c.entity_type==kind)
    if row['waiting']:
        pending=connection.execute(select(rm.changes.c.entity_id).where(rm.changes.c.tenant_id==current['tenant_id'],
            rm.changes.c.entity_type==kind,rm.changes.c.entity_id.in_(row['waiting'])).limit(1)).first()
        if pending:return 1,False
        connection.execute(update(replays).where(*key).values(waiting_json='[]',done=row['eof']))
        return 1,False
    ids=list(connection.scalars(select(rm.ledger.c.entity_id).where(rm.ledger.c.tenant_id==current['tenant_id'],
        rm.ledger.c.entity_type==kind,rm.ledger.c.entity_id>row['cursor_id']).order_by(rm.ledger.c.entity_id).limit(min(limit,MAX_PAGE))))
    if ids:
        stamp=rm.now()
        rm._upsert(connection,rm.changes,[dict(tenant_id=current['tenant_id'],entity_type=kind,entity_id=i,bootstrap=False,
            queued_at=stamp,changed_at=stamp) for i in ids],('tenant_id','entity_type','entity_id'),('changed_at',))
    connection.execute(update(replays).where(*key).values(cursor_id=ids[-1] if ids else row['cursor_id'],
        waiting_json=rm.dumps(ids),eof=len(ids)<min(limit,MAX_PAGE),done=not ids))
    return max(1,len(ids)),False


def require_ready(connection,current,kind):
    from app import console_read_models as rm
    if kind not in KINDS:raise ValueError('Unknown capacity coverage kind')
    row=_controls(connection,current)[kind]
    if not row['done']:raise rm.ProjectionUnavailable('Metadados de capacidade ainda em preparo.')
    if kind in INDEPENDENT:
        original=connection.execute(select(rm.bootstrap.c.enumerated).where(rm.bootstrap.c.tenant_id==current['tenant_id'],
            rm.bootstrap.c.entity_type==kind)).scalar_one_or_none()
        pending=connection.execute(select(rm.changes.c.entity_id).where(rm.changes.c.tenant_id==current['tenant_id'],
            rm.changes.c.entity_type==kind,rm.changes.c.bootstrap.is_(True)).limit(1)).first()
        if original is not True or pending:raise rm.ProjectionUnavailable('Captura inicial de runtime ainda em preparo.')


def page(connection,current,kind,*,source_id=None,after=None,limit=MAX_PAGE):
    """Private applied input page; NOT a frozen or assembled capacity result."""
    from app import console_read_models as rm,console_flight_lane_builds as builds
    builds._check(connection,current)
    if kind not in (RUNTIME,SOURCE) or type(limit) is not int or not 1<=limit<=MAX_PAGE:raise ValueError('Invalid capacity sample page')
    if kind==SOURCE:_id(source_id)
    elif source_id is not None:raise ValueError('Runtime sample has no source filter')
    require_ready(connection,current,kind)
    t=observations
    base=(t.c.tenant_id==current['tenant_id'],t.c.entity_type==kind)
    if connection.execute(select(t.c.entity_id).where(*base,t.c.classification=='INVALID').order_by(t.c.observed_at,t.c.entity_id).limit(1)).first():
        raise rm.ProjectionUnavailable('Medições de capacidade incompatíveis; nenhuma taxa foi inventada.')
    query=select(t).where(*base,t.c.classification=='POSITIVE')
    if kind==SOURCE:query=query.where(t.c.source_id==source_id)
    if after is not None:
        if type(after) is not list or len(after)!=2:raise ValueError('Invalid capacity sample cursor')
        at=timestamp(after[0]);_id(after[1])
        if at is None:raise ValueError('Invalid capacity sample cursor')
        query=query.where(tuple_(t.c.observed_at,t.c.entity_id)<(at,after[1]))
    rows=list(connection.execute(query.order_by(t.c.observed_at.desc(),t.c.entity_id.desc()).limit(limit)).mappings())
    output=[]
    for row in rows:
        value=_packet(kind,dict(id=row['entity_id'],source_id=row['source_id'],observed_at=timestamp(row['observed_at']).isoformat(),mbps=row['mbps']))
        if row['protocol']!=VERSION or value['mbps']<=0:raise ValueError('Invalid sparse positive observation')
        output.append(value)
    return dict(items=output,next=[output[-1]['observed_at'],output[-1]['id']] if len(output)==limit else None)


def project_sources(connection,current,project_id,*,after=0,limit=MAX_PAGE):
    from app import console_read_models as rm,console_flight_lane_builds as builds
    builds._check(connection,current);_id(project_id)
    if type(after) is not int or not 0<=after<2**63 or type(limit) is not int or not 1<=limit<=MAX_PAGE:
        raise ValueError('Invalid project capacity membership page')
    require_ready(connection,current,'sources')
    if rm.scopes.configuration(connection)['kind']!='ALL':raise rm.ProjectionUnavailable('Capacidade de projeto exige cobertura de todas as sources.')
    if connection.execute(select(owners.c.source_id).where(owners.c.tenant_id==current['tenant_id'],owners.c.valid.is_(False))
            .order_by(owners.c.source_id).limit(1)).first():raise rm.ProjectionUnavailable('Pertencimento de capacidade incompatível.')
    rows=list(connection.execute(select(owners).where(owners.c.tenant_id==current['tenant_id'],owners.c.project_id==project_id,
        owners.c.source_id>after).order_by(owners.c.source_id).limit(limit)).mappings())
    for row in rows:
        if row['protocol']!=VERSION or row['valid'] is not True:raise ValueError('Invalid project capacity membership')
        _id(row['source_id'])
    return dict(items=[r['source_id'] for r in rows],next=rows[-1]['source_id'] if len(rows)==limit else None)
