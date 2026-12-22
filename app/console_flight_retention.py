"""Root-owned retirement of private observed/forecast/idle/capacity points.

No public rollout or request writer. Explicit supersession, immutable leases,
typed paid PK pages and the existing Root barrier own every mutation. Source
completion/calibration points are FOREIGN owners, never adopted by UUID alone.
Only the explicitly co-admitted source basis has its separate protocol2 adapter.
"""
import hashlib
import json
from datetime import timedelta

from sqlalchemy import (BigInteger, Column, DateTime, Index, Integer, MetaData,
    String, Table, Text, delete, func, inspect, literal, select, text, tuple_, union_all, update)
from sqlalchemy.exc import OperationalError

from app import console_flight_lane_builds as lane

VERSION = 1
SOURCE_VERSION = 2
HIERARCHY_VERSION = 3
FAMILY = 'flight-point-retirement'
GRACE_SECONDS = 3600
MAX_LEASE_SECONDS = 3600
MAX_POINT_LEASES = 64
MAX_NAMESPACE_LEASES = 512
MAX_RETIREMENTS = 64
MAX_MANIFEST = 4096
MAX_CURSOR = 2048
MAX_PAGE = 8
metadata = MetaData()
retired = Table('console_flight_points_retired', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('protocol', Integer, nullable=False), Column('root_generation', String(32), nullable=False),
    Column('state', String(16), nullable=False), Column('replacement', String(32)),
    Column('manifest_json', Text, nullable=False), Column('table_index', Integer, nullable=False),
    Column('cursor_json', Text, nullable=False), Column('not_before', DateTime(timezone=True), nullable=False),
    Column('failures', Integer, nullable=False), Column('error_code', String(80)),
    Index('ix_flight_retirement_due', 'tenant_id', 'root_generation', 'state', 'not_before', 'generation'),
    Index('ix_flight_retirement_successor', 'tenant_id', 'replacement', 'generation'))
leases = Table('console_flight_point_leases', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('lease_id', String(32), primary_key=True), Column('protocol', Integer, nullable=False),
    Column('root_generation', String(32), nullable=False), Column('expires_at', DateTime(timezone=True), nullable=False),
    Index('ix_flight_lease_expiry', 'tenant_id', 'expires_at', 'generation', 'lease_id'),
    Index('ix_flight_lease_point', 'tenant_id', 'generation', 'expires_at', 'lease_id'))


def preflight(connection, *, mandatory=False):
    i = inspect(connection); found = [i.has_table(t.name) for t in metadata.sorted_tables]
    if not any(found) and not mandatory: return False
    if not all(found): raise ValueError('Flight retirement family is absent or partial')
    for t in metadata.sorted_tables:
        columns = {c['name']: c for c in i.get_columns(t.name)}
        if set(columns) != set(t.c.keys()) or i.get_pk_constraint(t.name)['constrained_columns'] != [c.name for c in t.primary_key]:
            raise ValueError('Flight retirement shape is incompatible')
        for c in t.c:
            actual = columns[c.name]; compatible = isinstance(actual['type'], type(c.type))
            if isinstance(c.type, BigInteger) and connection.dialect.name == 'sqlite': compatible = isinstance(actual['type'], Integer)
            if isinstance(c.type, String) and not isinstance(c.type, Text): compatible = compatible and actual['type'].length == c.type.length
            if isinstance(c.type, DateTime) and connection.dialect.name == 'postgresql': compatible = compatible and actual['type'].timezone
            if not compatible or actual['nullable'] != c.nullable: raise ValueError('Flight retirement field is incompatible')
        indices = {x['name']: x for x in i.get_indexes(t.name)}
        if any(indices.get(x.name, {}).get('column_names') != [c.name for c in x.columns]
               or indices.get(x.name, {}).get('unique') for x in t.indexes):
            raise ValueError('Flight retirement index is incompatible')
    return True


def install(connection):
    revision = connection.scalar(text('SELECT version FROM raijin_schema_revisions ORDER BY version DESC LIMIT 1')) \
        if inspect(connection).has_table('raijin_schema_revisions') else 0
    if not preflight(connection, mandatory=(revision or 0) >= 147): metadata.create_all(connection)
    connection.engine._raijin_flight_retention_present = True


def _key(t, current, generation):
    return t.c.tenant_id == current['tenant_id'], t.c.generation == generation


def _point(generation):
    from app import console_completion_queue_links as links
    from app.console_flight_capacity_sampling import _hex
    _hex(generation)
    if generation == links.LIVE: raise ValueError('LIVE is never a retired private point')


def _now():
    from app import console_read_models as rm
    return rm.now()


def _installed(connection):
    # Cache only positive installation, never a missing family. If a table is
    # lost later, the actual point SELECT still fails closed, not a fallback.
    if getattr(connection.engine,'_raijin_flight_retention_present',False): return True
    def exists(name):
        if connection.dialect.name=='sqlite':
            return bool(connection.scalar(text("SELECT 1 FROM sqlite_master WHERE type='table' AND name=:name LIMIT 1"),dict(name=name)))
        return inspect(connection).has_table(name)
    if exists(retired.name):
        connection.engine._raijin_flight_retention_present = True
        return True
    # Compatibility ONLY for unreceipted old private fixtures / known <=146.
    # Losing a promised147 table must never bypass the serving fence.
    if exists('raijin_schema_revisions'):
        if (connection.scalar(text('SELECT version FROM raijin_schema_revisions ORDER BY version DESC LIMIT 1')) or 0) >= 147:
            _unavailable('Retenção receitada ausente; ponto não pode ser servido.')
    return False


def _unavailable(message='Ponto privado protegido ou incompatível; preservado.'):
    from app import console_read_models as rm
    raise rm.ProjectionUnavailable(message)


def readable(connection, current, generation, lease_id=None):
    """Only SELECTs; an old reference needs its pre-existing unexpired lease."""
    from app.console_flight_capacity_sampling import _hex
    _hex(generation)
    if not _installed(connection):
        if lease_id is not None: _unavailable('Esta revisão não comprova a referência solicitada.')
        return
    row = connection.execute(select(retired.c.protocol, retired.c.root_generation, retired.c.state,
        retired.c.table_index, retired.c.cursor_json).where(*_key(retired, current, generation))).first()
    pin = None
    if lease_id is not None:
        _point(lease_id)
        pin = connection.execute(select(leases.c.protocol, leases.c.root_generation, leases.c.expires_at).where(
            *_key(leases, current, generation), leases.c.lease_id == lease_id)).first()
        if (not pin or pin.protocol != VERSION or pin.root_generation != current['generation']
                or lane.timestamp(pin.expires_at) <= _now()): _unavailable('Referência privada expirada ou incompatível.')
    if row and (row.protocol not in (VERSION,SOURCE_VERSION,HIERARCHY_VERSION) or row.root_generation != current['generation'] or row.state != 'WORKING'
                or row.table_index != 0 or row.cursor_json != '[]' or pin is None):
        _unavailable('Ponto aposentado: use a referência válida ou o substituto completo.')


def _components():
    from app import console_flight_capacity_builds as cap, console_flight_idle_builds as idle
    from app import console_flight_queue_frames as queue
    return cap, idle, queue


def _tables(protocol=VERSION):
    if protocol==HIERARCHY_VERSION:
        from app import console_flight_hierarchy_retention as hierarchy
        return hierarchy.tables()
    if protocol==SOURCE_VERSION:
        from app import console_flight_source_retention as source
        return source.tables()
    cap, idle, queue = _components()
    # Children before EVERY header; shared LIVE indices/heads are excluded.
    return (lane.copies, lane.intervals, queue.rows, cap.copies,
        idle.contexts.copies, idle.frames.copies, idle.source.queues, idle.links.rows,
        cap.jobs, idle.jobs, lane.jobs)


def _contract():
    return hashlib.sha256(json.dumps([t.name for t in _tables()]).encode()).hexdigest()


def _foreign(connection, current, generation):
    from app import console_flight_capacity_hierarchy as hierarchy
    if hierarchy.protects(connection,current,generation):_unavailable('Coorte hierárquica ainda protege este ponto.')
    from app import console_completion_contexts as contexts, console_completion_frames as frames
    from app import console_source_completion_builds as source, console_source_series_inputs as inputs
    from app import console_source_series as series, console_flight_source_capacity as calibration
    tables = (contexts.jobs, frames.frames, source.jobs, inputs.jobs, series.jobs, calibration.jobs)
    query = union_all(*(select(literal(t.name)).where(*_key(t, current, generation)) for t in tables)).limit(1)
    if connection.execute(query).first(): _unavailable('Outro produtor é dono desta geração; retenção recusada.')


def _fixed(job, extra=()):
    return dict(protocol=job['protocol'], root_generation=job['root_generation'],
        source_version=job['source_version'], state=job['state'], sampled_at=lane.timestamp(job['sampled_at']).isoformat(),
        **{key: job[key] for key in extra})


def _describe(connection, current, generation, *, replacement=False):
    from app import console_flight_hierarchy_retention as hierarchy
    if hierarchy.owns(connection,current,generation):return hierarchy.describe(connection,current,generation)
    from app import console_flight_source_retention as source
    if source.owns(connection,current,generation):return source.describe(connection,current,generation,allow_hierarchy_reference=replacement)
    lane._check(connection, current); _point(generation); _foreign(connection, current, generation)
    cap, idle, queue = _components()
    parent = lane._get(connection, current, generation)
    if parent['protocol'] not in (1,2,queue.DEFERRED_VERSION):
        _unavailable('Protocolo da lane ainda sem contrato de coleta; ponto preservado.')
    if parent['protocol'] in (2,queue.DEFERRED_VERSION):
        # Scope builds co-admit their children atomically under derived IDs.
        # Those rows are outside the ordinary point retirement manifest.
        attached = {idle.attached_generation(generation, wave['source_id'])
                    for wave in parent['cohort']}
        if attached and connection.scalar(select(idle.jobs.c.generation).where(
                idle.jobs.c.tenant_id == current['tenant_id'],
                idle.jobs.c.generation.in_(attached)).limit(1)) is not None:
            _unavailable('A timeline ainda possui referências vinculadas a esta lane.')
    if parent['state'] not in ('DONE', 'ABORTED'): _unavailable('Lane ainda ativa; retenção recusada.')
    manifest = dict(contract=_contract(), lane=_fixed(parent), capacity=None, idle=None,
        cohort=hashlib.sha256(json.dumps([(w['id'], w['source_id']) for w in parent['cohort']]).encode()).hexdigest(),
        valid=parent['state'] == 'DONE')
    for name, owner, extra in (('capacity', cap, ('scope', 'project_id', 'configured_mbps')), ('idle', idle, ('source_id',))):
        if connection.execute(select(owner.jobs.c.generation).where(*_key(owner.jobs, current, generation))).first():
            child = owner._get(connection, current, generation)
            if child['state'] not in ('DONE', 'ABORTED'): _unavailable('Acompanhante ainda ativo; retenção recusada.')
            if any(child[key] != parent[key] for key in ('root_generation','source_version')) \
                    or lane.timestamp(child['sampled_at']) != lane.timestamp(parent['sampled_at']): _unavailable()
            manifest[name] = _fixed(child, extra)
            manifest['valid'] |= child['state'] == 'DONE'
    if parent['protocol']==queue.DEFERRED_VERSION:
        binding=queue.binding(current,parent)
        child=manifest['capacity']
        if (manifest['idle'] is not None or not child or child['scope']!='RUNTIME'
                or child['project_id'] is not None or child['configured_mbps']!=binding['configured_mbps']):
            _unavailable('Ponto diferido sem capacidade própria comprovada.')
    # No unknown orphan family may be adopted just because its UUID matches.
    for t in ((queue.rows,) if parent['protocol'] == 1 else ()) + \
            ((cap.copies,) if manifest['capacity'] is None else ()) + \
            ((idle.contexts.copies,idle.frames.copies,idle.source.queues,idle.links.rows) if manifest['idle'] is None else ()):
        if connection.execute(select(literal(1)).where(*_key(t,current,generation)).select_from(t).limit(1)).first(): _unavailable()
    return manifest


def _enqueue(connection, current, due):
    from app import console_read_models as rm
    previous = connection.execute(select(rm.facts.panel_jobs.c.due_at).where(
        rm.facts.panel_jobs.c.tenant_id == current['tenant_id'], rm.facts.panel_jobs.c.family == FAMILY,
        rm.facts.panel_jobs.c.scope_id == 0)).scalar()
    due = min(lane.timestamp(previous), due) if previous else due
    rm._upsert(connection, rm.facts.panel_jobs, dict(tenant_id=current['tenant_id'], family=FAMILY, scope_id=0,
        queued_at=_now(), due_at=due, attempts=0, requested_version=current['version']),
        ('tenant_id','family','scope_id'), ('queued_at','due_at','requested_version'))


def pin(connection, current, generation, lease_id, *, seconds=900):
    """Explicit paid admission, NEVER a GET side effect; renewal cannot extend it."""
    lane._check(connection,current); _point(generation); _point(lease_id)
    if type(seconds) is not int or not 1 <= seconds <= MAX_LEASE_SECONDS: raise ValueError('Invalid private lease lifetime')
    with connection.begin_nested():
        old = connection.execute(select(leases).where(*_key(leases,current,generation),leases.c.lease_id==lease_id)).mappings().first()
        if old:
            readable(connection,current,generation,lease_id)
            return lane.timestamp(old['expires_at'])  # Not a renewal.
        readable(connection,current,generation)
        point = _describe(connection,current,generation)
        if not point['valid']: _unavailable('Ponto sem resultado válido não recebe referência de leitura.')
        for condition, maximum in ((leases.c.generation==generation,MAX_POINT_LEASES), (literal(True),MAX_NAMESPACE_LEASES)):
            ids=list(connection.execute(select(leases.c.lease_id).where(leases.c.tenant_id==current['tenant_id'],condition)
                .order_by(leases.c.generation,leases.c.lease_id).limit(maximum)))
            if len(ids)>=maximum: _unavailable('Limite de referências privadas atingido; aguarde a coleta limitada.')
        expires=_now()+timedelta(seconds=seconds)
        connection.execute(leases.insert().values(tenant_id=current['tenant_id'],generation=generation,lease_id=lease_id,
            protocol=VERSION,root_generation=current['generation'],expires_at=expires))
        _enqueue(connection,current,expires); lane._check(connection,current)
        return expires


def retire(connection, current, generation, *, replacement=None):
    """Explicit supersession commits with its intent; no automatic eviction."""
    lane._check(connection,current); _point(generation)
    if replacement is not None: _point(replacement)
    with connection.begin_nested():
        row=connection.execute(select(retired).where(*_key(retired,current,generation))).mappings().first()
        if row:
            _record(row,current)
            if row['replacement']!=replacement: _unavailable('Substituto da retenção não pode ser trocado.')
            return lane.timestamp(row['not_before'])
        if connection.execute(select(retired.c.generation).where(retired.c.tenant_id==current['tenant_id'],
                retired.c.replacement==generation).limit(1)).first():
            _unavailable('Este resultado ainda protege um ponto em coleta.')
        ids=list(connection.execute(select(retired.c.generation).where(retired.c.tenant_id==current['tenant_id'])
            .order_by(retired.c.generation).limit(MAX_RETIREMENTS)))
        if len(ids)>=MAX_RETIREMENTS: _unavailable('Limite de retenções privadas atingido.')
        manifest=_describe(connection,current,generation)
        if manifest['valid']:
            if replacement is None or replacement==generation: _unavailable('Último resultado válido exige substituto completo.')
            newer=_describe(connection,current,replacement,replacement=True)
            if 'hierarchy' in manifest:
                from app import console_flight_hierarchy_retention as hierarchy
                if 'hierarchy' not in newer:_unavailable('Substituta de outro produtor.')
                hierarchy.successor(manifest,newer)
            elif 'basis' in manifest:
                from app import console_flight_source_retention as source
                if 'basis' not in newer:_unavailable('Substituto de outro produtor.')
                source.successor(manifest,newer)
            elif 'basis' in newer or 'hierarchy' in newer or not newer['valid'] or newer['cohort']!=manifest['cohort'] or newer['lane']['protocol']!=manifest['lane']['protocol']:
                _unavailable('Substituto não comprova a mesma coorte.')
            for kind in (() if 'basis' in manifest or 'hierarchy' in manifest else ('lane','capacity','idle')):
                previous=manifest[kind]
                if previous is None or previous['state']!='DONE': continue
                candidate=newer[kind]
                if candidate is None or candidate['source_version']<previous['source_version'] \
                        or lane.timestamp(candidate['sampled_at'])<lane.timestamp(previous['sampled_at']): _unavailable()
                for key in ('scope','project_id','source_id'):
                    if previous.get(key)!=candidate.get(key): _unavailable('Substituto pertence a outro escopo.')
            # Require all replacement components COMPLETE, not merely one valid.
            for owner in (() if 'basis' in manifest or 'hierarchy' in manifest else (lane, *_components()[:2])):
                state=connection.scalar(select(owner.jobs.c.state).where(*_key(owner.jobs,current,replacement)))
                if state is not None and state!='DONE': _unavailable('Substituto ainda parcial.')
        elif replacement is not None:
            _unavailable('Ponto sem resultado não precisa de substituto ambíguo.')
        manifest['successor']=newer if manifest['valid'] else None
        _protected(connection,current,dict(generation=generation,table_index=0,replacement=replacement),manifest)
        due=_now()+timedelta(seconds=GRACE_SECONDS)
        connection.execute(retired.insert().values(tenant_id=current['tenant_id'],generation=generation,
            protocol=HIERARCHY_VERSION if 'hierarchy' in manifest else SOURCE_VERSION if 'basis' in manifest else VERSION,
            root_generation=current['generation'],state='WORKING',replacement=replacement,
            manifest_json=lane._json(manifest,MAX_MANIFEST),table_index=0,cursor_json='[]',not_before=due,failures=0))
        _enqueue(connection,current,due); lane._check(connection,current)
        return due


def _record(row, current):
    _point(row['generation'])
    if row['replacement'] is not None: _point(row['replacement'])
    if row['protocol']==HIERARCHY_VERSION:
        from app import console_flight_hierarchy_retention as hierarchy
        return hierarchy.record(row,current)
    if row['protocol']==SOURCE_VERSION:
        from app import console_flight_source_retention as source
        return source.record(row,current)
    if (row['protocol']!=VERSION or row['root_generation']!=current['generation']
            or row['state'] not in ('WORKING','DELETING','BLOCKED') or type(row['table_index']) is not int
            or not 0<=row['table_index']<len(_tables()) or type(row['failures']) is not int or not 0<=row['failures']<2**63): _unavailable()
    value=lane._load(row['manifest_json'],MAX_MANIFEST)
    if type(value) is not dict or set(value)!={'contract','lane','capacity','idle','cohort','valid','successor'} \
            or value['contract']!=_contract() or type(value['valid']) is not bool: _unavailable()
    if (value['successor'] is None)!=(row['replacement'] is None): _unavailable()
    for point in (value,value['successor']):
        if point is None: continue
        fields={'contract','lane','capacity','idle','cohort','valid'} | ({'successor'} if point is value else set())
        if (type(point) is not dict or set(point)!=fields
                or point.get('contract')!=_contract() or type(point.get('valid')) is not bool
                or type(point.get('cohort')) is not str or len(point['cohort'])!=64
                or any(ch not in '0123456789abcdef' for ch in point['cohort'])): _unavailable()
        for name in ('lane','capacity','idle'):
            child=point[name]
            if child is None and name!='lane': continue
            fields={'protocol','root_generation','source_version','sampled_at','state'} | (
                {'scope','project_id','configured_mbps'} if name=='capacity' else {'source_id'} if name=='idle' else set())
            if (type(child) is not dict or set(child)!=fields or child['root_generation']!=current['generation']
                    or type(child['protocol']) is not int or child['protocol'] not in (
                        (1,2,3) if name=='lane' else (1,2) if name=='capacity' else (1,))
                    or child['state'] not in ('DONE','ABORTED') or type(child['source_version']) is not int
                    or not 0<=child['source_version']<=current['version']
                    or type(child['sampled_at']) is not str or not 1<=len(child['sampled_at'])<=64): _unavailable()
            lane.timestamp(child['sampled_at'])
            if name=='capacity':
                from app.console_flight_capacity_sampling import context
                context(dict(tenant=current['tenant_id'],root_generation=child['root_generation'],
                    source_version=child['source_version'],point=row['generation'],sampled_at=child['sampled_at'],
                    scope=child['scope'],project_id=child['project_id'],configured_mbps=child['configured_mbps']))
            elif name=='idle':
                from app.console_flight_lane_windows import _id
                _id(child['source_id'])
        if point['lane']['protocol']==3:
            child=point['capacity']
            if (not child or point['idle'] is not None or child['scope']!='RUNTIME' or child['project_id'] is not None
                    or any(child[k]!=point['lane'][k] for k in ('sampled_at','source_version'))
                    or point['lane']['state']=='DONE' and child['state']!='DONE'):_unavailable()
        if point['valid'] != any(point[k] is not None and point[k]['state']=='DONE' for k in ('lane','capacity','idle')): _unavailable()
    return value


def diagnostics(connection,current):
    """Bounded header samples only; no manifest, lease token or read-side write."""
    if not _installed(connection): return dict(installed=False,points=[],more=False,leases=[],leases_more=False)
    points=list(connection.execute(select(retired.c.generation,retired.c.protocol,retired.c.root_generation,
        retired.c.state,retired.c.replacement,retired.c.table_index,retired.c.not_before,
        retired.c.failures,retired.c.error_code).where(retired.c.tenant_id==current['tenant_id'])
        .order_by(retired.c.generation).limit(11)).mappings())
    references=list(connection.execute(select(leases.c.generation,leases.c.protocol,leases.c.root_generation,
        leases.c.expires_at).where(leases.c.tenant_id==current['tenant_id'])
        .order_by(leases.c.generation,leases.c.lease_id).limit(11)).mappings())
    return dict(installed=True,points=[dict(row) for row in points[:10]],more=len(points)>10,
        leases=[dict(row) for row in references[:10]],leases_more=len(references)>10)


def _protected(connection,current,row,manifest):
    if 'hierarchy' in manifest:
        from app import console_flight_hierarchy_retention as hierarchy
        if connection.execute(select(leases.c.lease_id).where(*_key(leases,current,row['generation']),
                (leases.c.protocol!=VERSION)|(leases.c.root_generation!=current['generation'])).limit(1)).first():
            _unavailable('Referência futura protege o ponto.')
        return hierarchy.protected(connection,current,row,manifest)
    if 'basis' in manifest:
        from app import console_flight_source_retention as source
        if connection.execute(select(leases.c.lease_id).where(*_key(leases,current,row['generation']),
                (leases.c.protocol!=VERSION)|(leases.c.root_generation!=current['generation'])).limit(1)).first():
            _unavailable('Referência futura protege o ponto.')
        return source.protected(connection,current,row,manifest)
    _foreign(connection,current,row['generation'])
    head=connection.execute(select(lane.heads).where(lane.heads.c.tenant_id==current['tenant_id'])).mappings().first()
    if head and (head['protocol']!=lane.VERSION or head['generation']==row['generation']): _unavailable('Captura ativa protege o ponto.')
    if connection.execute(select(leases.c.lease_id).where(*_key(leases,current,row['generation']),
            (leases.c.protocol!=VERSION)|(leases.c.root_generation!=current['generation'])).limit(1)).first():
        _unavailable('Referência futura protege o ponto.')
    cap,idle,_queue=_components()
    for name,owner in (('lane',lane),('capacity',cap),('idle',idle)):
        saved=manifest[name]
        fields=('protocol','root_generation','source_version','sampled_at','state')+tuple(k for k in ('scope','project_id','configured_mbps','source_id') if saved and k in saved)
        actual=connection.execute(select(*(owner.jobs.c[k] for k in fields)).where(
            *_key(owner.jobs,current,row['generation']))).mappings().first()
        if saved is None:
            if actual: _unavailable()
            continue
        if actual is None:
            if row['table_index']<_tables().index(owner.jobs): _unavailable()
            continue  # This exact header's own deletion page already committed.
        actual=dict(actual); actual['sampled_at']=lane.timestamp(actual['sampled_at']).isoformat()
        if actual!=saved or actual['state'] not in ('DONE','ABORTED'): _unavailable()
    if row['replacement']:
        successor=manifest['successor']
        if not isinstance(successor,dict): _unavailable()
        if connection.execute(select(retired.c.generation).where(*_key(retired,current,row['replacement']))).first(): _unavailable()
        for name,owner in (('lane',lane),('capacity',cap),('idle',idle)):
            expected=successor.get(name)
            if expected is None: continue
            actual=connection.execute(select(*(owner.jobs.c[key] for key in expected)).where(
                *_key(owner.jobs,current,row['replacement']))).mappings().first()
            if not actual: _unavailable('Substituto completo não está mais disponível.')
            actual=dict(actual); actual['sampled_at']=lane.timestamp(actual['sampled_at']).isoformat()
            if actual!=expected or actual['state']!='DONE': _unavailable()


def _page_query(current,row,table,limit):
    from app.console_source_completion_retention import _cursor
    keys,cursor=_cursor(row['cursor_json'],table)
    condition=(table.c.tenant_id==current['tenant_id'])&(table.c.generation==row['generation'])
    query=select(*keys,table.c.protocol).where(condition)
    if cursor: query=query.where(tuple_(*keys)>tuple_(*cursor))
    return query.order_by(*keys).limit(limit),keys,condition


def _page(connection,current,row,table,limit):
    query,keys,condition=_page_query(current,row,table,limit)
    rows=list(connection.execute(query))
    _cap,idle,_queue=_components()
    if row['protocol']==HIERARCHY_VERSION:
        from app import console_flight_capacity_hierarchy as hierarchy
        protocols=(hierarchy.capacity.PREFIX_VERSION,) if table is hierarchy.capacity.jobs else (1,)
    elif row['protocol']==SOURCE_VERSION:
        from app import console_flight_capacity_basis as basis
        protocols=(basis.calibration.MANAGED_VERSION,) if table is basis.calibration.jobs else (1,)
    elif table is lane.jobs:protocols=(1,2,_queue.DEFERRED_VERSION)
    else:protocols=(1,2) if table is _cap.jobs else (idle.source.VERSION,) if table is idle.source.queues else (1,)
    if any(r[-1] not in protocols for r in rows): _unavailable('Página de outro protocolo; preservada.')
    if rows:
        if keys: condition &= tuple_(*keys).in_([tuple(r[:-1]) for r in rows])
        connection.execute(delete(table).where(condition))
    return len(rows),list(rows[-1][:-1]) if rows and keys else []


def _lease_expiry_query(current,limit):
    return (select(leases).where(leases.c.tenant_id==current['tenant_id'],leases.c.expires_at<=_now(),
        leases.c.protocol==VERSION,leases.c.root_generation==current['generation'])
        .order_by(leases.c.expires_at,leases.c.generation,leases.c.lease_id).limit(limit))


def _expired(connection,current,limit):
    rows=list(connection.execute(_lease_expiry_query(current,limit)).mappings())
    for row in rows: _point(row['generation']); _point(row['lease_id'])
    if rows:
        connection.execute(delete(leases).where(tuple_(*leases.primary_key.columns).in_(
            [(r['tenant_id'],r['generation'],r['lease_id']) for r in rows])))
    return len(rows)


def next_due(connection,current):
    values=[]
    for table,column,predicate in ((leases,leases.c.expires_at,leases.c.protocol==VERSION),
            (retired,retired.c.not_before,retired.c.protocol.in_((VERSION,SOURCE_VERSION,HIERARCHY_VERSION))&retired.c.state.in_(('WORKING','DELETING')))):
        value=connection.scalar(select(column).where(table.c.tenant_id==current['tenant_id'],predicate)
            .where(table.c.root_generation==current['generation'])
            .order_by(column).limit(1))
        if value is not None: values.append(lane.timestamp(value))
    return min(values) if values else None


def advance(connection,current,limit):
    """One paid metadata/deletion page on Root; blocked points do not spin."""
    lane._check(connection,current)
    if type(limit) is not int or not 1<=limit<=1000: raise ValueError('Invalid retirement budget')
    limit=min(limit,MAX_PAGE)
    with connection.begin_nested():
        used=_expired(connection,current,limit)
        if used:
            lane._check(connection,current)
            return used
    row=connection.execute(select(*(func.substr(c,1,(MAX_MANIFEST if c.name=='manifest_json' else MAX_CURSOR)+1).label(c.name)
        if c.name in ('manifest_json','cursor_json') else c for c in retired.c)).where(
            retired.c.tenant_id==current['tenant_id'],retired.c.root_generation==current['generation'],retired.c.protocol.in_((VERSION,SOURCE_VERSION,HIERARCHY_VERSION)),
            retired.c.state.in_(('WORKING','DELETING')),retired.c.not_before<=_now())
        .order_by(retired.c.not_before,retired.c.generation).limit(1)).mappings().first()
    if row is None: return 0
    try:
        with connection.begin_nested():
            manifest=_record(row,current); _protected(connection,current,row,manifest)
            expiry=connection.scalar(select(leases.c.expires_at).where(*_key(leases,current,row['generation']),leases.c.expires_at>_now())
                .order_by(leases.c.expires_at).limit(1))
            if expiry:
                connection.execute(update(retired).where(*_key(retired,current,row['generation'])).values(not_before=expiry))
                lane._check(connection,current); return 1
            tables=_tables(row['protocol'])
            count,cursor=_page(connection,current,row,tables[row['table_index']],limit)
            index=row['table_index']+(not count)
            if index==len(tables):
                connection.execute(delete(retired).where(*_key(retired,current,row['generation'])))
                if row['protocol']==HIERARCHY_VERSION:
                    from app import console_flight_hierarchy_retention as hierarchy
                    hierarchy.after_collect(connection,current)
            else:
                connection.execute(update(retired).where(*_key(retired,current,row['generation'])).values(
                    state='DELETING',table_index=index,cursor_json=lane._json(cursor,MAX_CURSOR),failures=0,error_code=None))
            lane._check(connection,current)
            return max(1,count)
    except Exception as error:
        from app import console_read_models as rm
        if not isinstance(error,(rm.ProjectionUnavailable,ValueError,KeyError,TypeError,OverflowError,OperationalError)): raise
        if isinstance(error,OperationalError) and error.connection_invalidated: raise
        # A rechecked projection/budget error is handled by the caller as well;
        # unknown contracts must never restart a cursor or delete extra rows.
        with connection.begin_nested():
            lane._check(connection,current)
            failures=row['failures']+1 if type(row['failures']) is int and 0<=row['failures']<2**63-1 else 3
            transient=isinstance(error,OperationalError) and failures<3
            connection.execute(update(retired).where(*_key(retired,current,row['generation'])).values(
                state=row['state'] if transient else 'BLOCKED',error_code=type(error).__name__[:80],failures=failures,
                not_before=_now()+timedelta(seconds=30) if transient else row['not_before']))
            lane._check(connection,current)
        return 1


def retry(connection,current,generation):
    """Explicit paid retry after correction; never repair/restart a cursor."""
    lane._check(connection,current);_point(generation)
    with connection.begin_nested():
        row=connection.execute(select(retired).where(*_key(retired,current,generation))).mappings().first()
        if not row or row['state']!='BLOCKED': _unavailable('Retenção não está bloqueada para revisão.')
        manifest=_record(row,current)
        from app.console_source_completion_retention import _cursor
        _cursor(row['cursor_json'],_tables(row['protocol'])[row['table_index']])
        _protected(connection,current,row,manifest)
        due=max(lane.timestamp(row['not_before']),_now())
        connection.execute(update(retired).where(*_key(retired,current,generation)).values(
            state='WORKING' if row['table_index']==0 and row['cursor_json']=='[]' else 'DELETING',
            failures=0,error_code=None,not_before=due))
        _enqueue(connection,current,due);lane._check(connection,current)
