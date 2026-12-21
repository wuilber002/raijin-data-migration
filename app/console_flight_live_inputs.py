"""Sparse APPLIED candidates for exact source live-capacity snapshots.

This is NOT a frozen basis or a sum. The Root owner must freeze candidates
with its own clock/COW before using them in a capacity hierarchy. No activity
aggregate, current-revision filter, wave filter, GET replay or domain query.
"""
import json
import math
import re
from datetime import datetime,timedelta

from sqlalchemy import (BigInteger,Boolean,Column,DateTime,Float,Index,Integer,
    MetaData,String,Table,delete,func,inspect,literal_column,select,text,tuple_,update)

from app import console_flight_lane_builds as lane

VERSION=1
FAMILY='flight-live-replay'
MAX_PAGE=8
MAX_PACKET=16384
metadata=MetaData()
rows=Table('console_flight_live_inputs',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('entity_id',BigInteger,primary_key=True),
    Column('protocol',Integer,nullable=False),Column('classification',String(16),nullable=False),
    Column('source_id',BigInteger),Column('progress_at',DateTime(timezone=True)),Column('mbps',Float),
    Index('ix_flight_live_source_time','tenant_id','source_id','classification','progress_at','entity_id'))
INCOMPATIBLE=(rows.c.protocol!=literal_column('1'))|(rows.c.classification!=literal_column("'VALID'"))
Index('ix_flight_live_invalid',rows.c.tenant_id,rows.c.source_id,rows.c.entity_id,
    postgresql_where=INCOMPATIBLE,sqlite_where=INCOMPATIBLE)
replays=Table('console_flight_live_replays',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('protocol',Integer,nullable=False),
    Column('root_generation',String(32),nullable=False),Column('cursor_id',BigInteger,nullable=False),
    Column('done',Boolean,nullable=False))


def preflight(connection,*,mandatory=False):
    i=inspect(connection);found=[i.has_table(t.name) for t in metadata.sorted_tables]
    if not any(found) and not mandatory:return False
    if not all(found):raise ValueError('Live capacity inputs are absent or partial')
    for t in metadata.sorted_tables:
        fields={c['name']:c for c in i.get_columns(t.name)}
        if set(fields)!=set(t.c.keys()) or i.get_pk_constraint(t.name)['constrained_columns']!=[c.name for c in t.primary_key]:
            raise ValueError('Live capacity input shape is incompatible')
        for c in t.c:
            actual=fields[c.name];compatible=isinstance(actual['type'],type(c.type))
            if isinstance(c.type,BigInteger) and connection.dialect.name=='sqlite':compatible=isinstance(actual['type'],Integer)
            if isinstance(c.type,String):compatible=compatible and actual['type'].length==c.type.length
            if isinstance(c.type,DateTime) and connection.dialect.name=='postgresql':compatible=compatible and actual['type'].timezone
            if not compatible or actual['nullable']!=c.nullable:raise ValueError('Live capacity field is incompatible')
        indices={v['name']:v for v in i.get_indexes(t.name)}
        for index in t.indexes:
            actual=indices.get(index.name,{})
            if actual.get('column_names')!=[c.name for c in index.columns] or actual.get('unique'):
                raise ValueError('Live capacity index is incompatible')
            if index.name=='ix_flight_live_invalid':
                stored=actual.get('dialect_options',{}).get(connection.dialect.name+'_where')
                expected=index.dialect_options[connection.dialect.name]['where']
                if _index_predicate(str(stored))!=_index_predicate(str(expected)):
                    raise ValueError('Live capacity guard predicate is incompatible')
    return True


def _index_predicate(value):
    # Parse the tiny supported expression, preserving grouping and literal
    # case. Erasing parentheses/lowercasing the whole SQL could accept a
    # different guard (or classification <> 'valid' instead of 'VALID').
    if len(value)>4096:raise ValueError('Live guard predicate exceeds admission')
    pattern=re.compile(r'''\s+|'(?:[^']|'')*'|::(?:character\s+varying|text)\b|<>|!=|"[a-z_][a-z_0-9]*"|[a-z_][a-z_0-9]*|[0-9]+|[().]''',re.I)
    tokens=[];end=0
    for match in pattern.finditer(value):
        if match.start()!=end:raise ValueError('Unknown live guard predicate')
        token=match.group();end=match.end()
        if token.isspace() or token.startswith('::'):continue
        tokens.append(token if token.startswith("'") else token.strip('"').lower().replace('!=','<>'))
    if end!=len(value) or len(tokens)>64:raise ValueError('Unknown live guard predicate')
    flat=[];index=0
    while index<len(tokens):
        if tokens[index]==rows.name and tokens[index+1:index+2]==['.']:index+=2
        else:flat.append(tokens[index]);index+=1
    position=0
    def atom():
        nonlocal position
        if position>=len(flat):raise ValueError('Incomplete live guard predicate')
        token=flat[position];position+=1
        if token=='(':
            result=expression()
            if position>=len(flat) or flat[position]!=')':raise ValueError('Unbalanced live guard predicate')
            position+=1;return result
        if token not in ('protocol','classification','1',"'VALID'"):raise ValueError('Unknown live guard operand')
        return ('atom',token)
    def comparison():
        nonlocal position
        left=atom()
        if position<len(flat) and flat[position]=='<>':
            position+=1;return ('neq',left,atom())
        return left
    def expression():
        nonlocal position
        left=comparison()
        while position<len(flat) and flat[position]=='or':
            position+=1;left=('or',left,comparison())
        return left
    result=expression()
    if position!=len(flat):raise ValueError('Unknown live guard structure')
    return result


def install(connection):
    revision=connection.scalar(text('SELECT version FROM raijin_schema_revisions ORDER BY version DESC LIMIT 1')) \
        if inspect(connection).has_table('raijin_schema_revisions') else 0
    if not preflight(connection,mandatory=(revision or 0)>=148):metadata.create_all(connection)


def _id(value):
    if type(value) is not int or not 0<value<2**63:raise ValueError('Invalid live capacity identity')
    return value


def _packet(value):
    if type(value) is not dict or type(value.get('t')) is not str or not 1<=len(value['t'])<=32:
        raise ValueError('Unknown object state for live capacity')
    source=_id(value.get('s'))
    if value['t']!='TRANSFERRING':return None
    if type(value.get('detail_version')) is not int or value['detail_version']!=1 or 'v' not in value:
        raise ValueError('Live progress metadata is not covered')
    rate=value['v']
    if rate is None:rate=0.
    if type(rate) not in (int,float) or not math.isfinite(rate):raise ValueError('Unknown live capacity rate')
    stamp=value.get('last_progress_at')
    if stamp is not None and (type(stamp) is not str or not 1<=len(stamp)<=64 or lane.timestamp(stamp) is None):
        raise ValueError('Unknown live capacity progress time')
    if stamp is None or rate==0:return None
    return dict(source_id=source,progress_at=lane.timestamp(stamp),mbps=float(rate))


def _control(connection,current):
    return connection.execute(select(replays).where(replays.c.tenant_id==current['tenant_id'])).mappings().first()


def _known(row,current):
    return bool(row and row['protocol']==VERSION and row['root_generation']==current['generation']
        and type(row['cursor_id']) is int and 0<=row['cursor_id']<2**63 and type(row['done']) is bool)


def sync(connection,current,changes):
    selected={identity:value for (kind,identity),value in changes.items() if kind=='objects'}
    if not selected:return
    if len(selected)>1000:raise ValueError('Live capacity replacement exceeds Root batch')
    control=_control(connection,current)
    if control is None or not _known(control,current):return  # Unprepared/future owner, never adopted.
    for identity in selected:_id(identity)
    from app import console_flight_capacity_basis
    console_flight_capacity_basis.observe(connection,current,{('objects',i):value for i,value in selected.items()})
    protected=set(connection.scalars(select(rows.c.entity_id).where(rows.c.tenant_id==current['tenant_id'],
        rows.c.entity_id.in_(selected),(rows.c.protocol!=VERSION)|rows.c.classification.not_in(('VALID','INVALID')))))
    writable=[identity for identity in selected if identity not in protected];output=[]
    for identity in writable:
        value=selected[identity]
        if value is None:continue
        try:packet=_packet(value)
        except (ValueError,TypeError,KeyError,OverflowError,AttributeError):
            source=value.get('s') if type(value) is dict else None
            packet=dict(source_id=source if type(source) is int and 0<source<2**63 else None,progress_at=None,mbps=None)
            classification='INVALID'
        else:
            if packet is None:continue
            classification='VALID'
        output.append(dict(tenant_id=current['tenant_id'],entity_id=identity,protocol=VERSION,
            classification=classification,**packet))
    if writable:connection.execute(delete(rows).where(rows.c.tenant_id==current['tenant_id'],rows.c.entity_id.in_(writable)))
    if output:connection.execute(rows.insert(),output)


def prepare(connection,current,*,fresh=False):
    with connection.begin_nested():
        _prepare(connection,current,fresh=fresh)
        if not fresh:lane._check(connection,current)


def _prepare(connection,current,*,fresh=False):
    """Explicit Root preparation only; never called by installation or a GET."""
    from app import console_read_models as rm
    rm.generation_context.require_active()
    if not current['capture_enabled']:raise rm.ProjectionUnavailable('Captura live aguarda Root ativo.')
    if fresh:
        actual=connection.execute(select(rm.control).where(rm.control.c.tenant_id==current['tenant_id'])).mappings().first()
        if (not actual or actual['generation']!=current['generation'] or not actual['capture_enabled']
                or actual['state']!='BUILDING' or actual['baseline_complete'] or actual['version']!=0):
            raise ValueError('Fresh live coverage requires the new empty Root namespace')
    else:lane._check(connection,current)
    old=_control(connection,current)
    if old:
        if not _known(old,current):raise rm.ProjectionUnavailable('Cobertura live futura/incompatível; preservada.')
        return
    if fresh and any(connection.execute(select(t.c.tenant_id).where(t.c.tenant_id==current['tenant_id'])
            .limit(1)).first() for t in (rm.ledger,rows)):
        raise ValueError('A nonempty namespace cannot be certified as a fresh live index')
    connection.execute(replays.insert().values(tenant_id=current['tenant_id'],protocol=VERSION,
        root_generation=current['generation'],cursor_id=0,done=fresh))
    if not fresh:
        stamp=rm.now()
        rm._upsert(connection,rm.facts.panel_jobs,dict(tenant_id=current['tenant_id'],family=FAMILY,scope_id=0,
            queued_at=stamp,due_at=stamp,attempts=0,requested_version=current['version']),
            ('tenant_id','family','scope_id'),('requested_version',))


def advance(connection,current,limit):
    from app import console_read_models as rm
    lane._check(connection,current)
    if type(limit) is not int or not 1<=limit<=1000:raise ValueError('Invalid live replay budget')
    with connection.begin_nested():
        control=_control(connection,current)
        if not _known(control,current):raise rm.ProjectionUnavailable('Cobertura live incompatível; cursor preservado.')
        if control['done']:return 1,True
        page=list(connection.execute(_replay_query(current,control['cursor_id'],min(limit,MAX_PAGE))))
        changes={}
        for identity,raw in page:
            try:
                if type(raw) is not str or len(raw)>MAX_PACKET:raise ValueError('Live input packet exceeds budget')
                value=json.loads(raw)
                if type(value) is not dict:raise ValueError('A present live input is not an object packet')
            except (ValueError,TypeError,RecursionError):value={}
            changes['objects',identity]=value
        sync(connection,current,changes)
        connection.execute(update(replays).where(replays.c.tenant_id==current['tenant_id']).values(
            cursor_id=page[-1][0] if page else control['cursor_id'],done=not page))
        lane._check(connection,current)
        return max(1,len(page)),False


def _replay_query(current,after,limit):
    from app import console_read_models as rm
    return select(rm.ledger.c.entity_id,func.substr(rm.ledger.c.payload_json,1,MAX_PACKET+1)).where(
        rm.ledger.c.tenant_id==current['tenant_id'],rm.ledger.c.entity_type=='objects',rm.ledger.c.entity_id>after
        ).order_by(rm.ledger.c.entity_id).limit(limit)


def require_ready(connection,current):
    from app import console_read_models as rm
    lane._check(connection,current)
    control=_control(connection,current)
    if not _known(control,current) or not control['done']:
        raise rm.ProjectionUnavailable('Índice live aguarda preparação explícita e limitada.')


def diagnostics(connection,current):
    control=_control(connection,current)
    invalid=list(connection.execute(select(rows.c.entity_id,rows.c.source_id,rows.c.protocol,rows.c.classification)
        .where(rows.c.tenant_id==current['tenant_id'],INCOMPATIBLE)
        .order_by(rows.c.source_id,rows.c.entity_id).limit(11)).mappings())
    return dict(protocol=VERSION,coverage=None if control is None else dict(control),
        state='UNPREPARED' if control is None else 'INCOMPATIBLE' if not _known(control,current) else 'APPLIED' if control['done'] else 'PREPARING',
        invalid=[dict(r) for r in invalid[:10]],more_invalid=len(invalid)>10,frozen_basis=False)


def request_preparation(engine):
    import time
    from app import console_read_models as rm,console_generation_admin as admin
    rm.generation_context.require_active()
    with admin.admitted(engine),rm.projection_transaction(engine) as c:
        if not rm._lock(c):raise rm.ProjectionUnavailable('Aguarde o checkpoint Root.')
        rm.generation_rebuild.require_idle(c)
        c.info['console_projection_budget']=(c.get_transaction(),time.monotonic()+2)
        current=rm.state(c);prepare(c,current)
        result=diagnostics(c,current);lane._check(c,current)
        return result


def _invalid_query(current,source):
    # Keep the complete index order. PostgreSQL does not treat IS NULL like
    # equality for ordering equivalence: ORDER BY entity_id alone introduces
    # a Sort (and can read every unknown-owner entry before LIMIT 1).
    return select(rows.c.entity_id).where(rows.c.tenant_id==current['tenant_id'],
        rows.c.source_id.is_(None) if source is None else rows.c.source_id==source,INCOMPATIBLE
        ).order_by(rows.c.source_id,rows.c.entity_id).limit(1)


def _page_query(current,source,at,after,limit):
    predicates=[rows.c.tenant_id==current['tenant_id'],rows.c.source_id==source,
        rows.c.classification=='VALID',rows.c.progress_at>=at-timedelta(seconds=120)]
    if after is not None:predicates.append(tuple_(rows.c.progress_at,rows.c.entity_id)>(lane.timestamp(after[0]),after[1]))
    return select(rows).where(*predicates).order_by(rows.c.progress_at,rows.c.entity_id).limit(limit)


def page(connection,current,source,*,at,after=None,limit=MAX_PAGE):
    """APPLIED page only, never a frozen capacity rate or a coverage shortcut."""
    from app import console_read_models as rm
    require_ready(connection,current);_id(source)
    if not rm.scopes.source_allowed(connection,source):raise rm.ProjectionUnavailable('Source fora da cobertura live capturada.')
    if type(limit) is not int or not 1<=limit<=MAX_PAGE:raise ValueError('Invalid live input page size')
    if (not isinstance(at,(datetime,str)) or type(at) is str and not 1<=len(at)<=64
            or lane.timestamp(at) is None):raise ValueError('Exact live clock required')
    if after is not None:
        if type(after) is not list or len(after)!=2:raise ValueError('Invalid live input cursor')
        _id(after[1])
        if type(after[0]) is not str or not 1<=len(after[0])<=64 or lane.timestamp(after[0]) is None:raise ValueError('Invalid live input cursor time')
    if any(connection.execute(_invalid_query(current,s)).first() for s in (source,None)):
        raise rm.ProjectionUnavailable('Progresso live incompatível; nenhuma taxa foi inventada.')
    result=list(connection.execute(_page_query(current,source,lane.timestamp(at),after,limit)).mappings())
    for r in result:
        if r['protocol']!=VERSION or r['source_id']!=source or type(r['mbps']) not in (int,float) or not math.isfinite(r['mbps']) or not r['mbps']:
            raise rm.ProjectionUnavailable('Página live incompatível; preservada.')
    items=[dict(id=r['entity_id'],source_id=r['source_id'],progress_at=lane.timestamp(r['progress_at']).isoformat(),mbps=r['mbps']) for r in result]
    return dict(items=items,next=[items[-1]['progress_at'],items[-1]['id']] if len(items)==limit else None)
