"""Root-owned coherent observed lane, captured and folded in bounded units.

No HTTP/startup work or second writer. One build captures at a time. The
selected waves' clean private points define the scalar basis; applied-ledger
before-images preserve segment membership and foreign queue/object joins.
Only a sealed input set may be resolved and globally unioned. DONE is a private
observed lane, not a complete public board, comparison proof or rollout flag.
"""
import json
import math
import time
import uuid

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, Integer,
    MetaData, String, Table, Text, func, inspect, select, text, tuple_, update)

from app import console_flight_lane_inputs as lane, console_flight_lane_windows as windows
from app import console_completion_inputs as completion
from app import console_completion_membership as membership
from app.console_read_facts import timestamp

VERSION = 1
FAMILY = 'flight-lane-build'
MAX_PAGE = 8
MAX_JSON = 2*1024**2
MAX_STATE = 32768
MAX_FORECAST_CURSOR = 2*1024**2  # <=500 names/clocks/bounds, not object history.
MAX_INPUT = 4096
PHASES = ('CAPTURE', 'CAPTURE_QUEUE', 'FIRST', 'RESOLVE', 'UNION', 'WAIT_CAPACITY', 'FORECAST', 'DONE')
KINDS = (lane.KIND, 'transfer_queue_items', 'objects')
metadata = MetaData()
heads = Table('console_flight_lane_heads', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('protocol', Integer, nullable=False),
    Column('generation', String(32)))
jobs = Table('console_flight_lane_builds', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('protocol', Integer, nullable=False), Column('root_generation', String(32), nullable=False),
    Column('source_version', BigInteger, nullable=False), Column('sampled_at', DateTime(timezone=True), nullable=False),
    Column('state', String(16), nullable=False), Column('phase', String(16), nullable=False),
    Column('cohort_json', Text, nullable=False), Column('frontiers_json', Text, nullable=False),
    Column('cursor_json', Text, nullable=False), Column('error_code', String(80)))
copies = Table('console_flight_lane_inputs', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('entity_type', String(32), primary_key=True), Column('entity_id', BigInteger, primary_key=True),
    Column('parent_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False), Column('present', Boolean, nullable=False),
    Column('wave_id', BigInteger), Column('queue_id', BigInteger), Column('started_at', DateTime(timezone=True)),
    Column('joined', Boolean, nullable=False), Column('payload_json', Text, nullable=False),
    Index('ix_flight_lane_input_wave', 'tenant_id', 'generation', 'entity_type', 'wave_id', 'entity_id'))
Index('ix_flight_lane_joined_first', copies.c.tenant_id, copies.c.generation, copies.c.entity_type,
    copies.c.wave_id, copies.c.started_at, copies.c.entity_id,
    postgresql_where=copies.c.joined.is_(True), sqlite_where=copies.c.joined.is_(True))
intervals = Table('console_flight_lane_windows', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('kind', String(16), primary_key=True), Column('entity_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False), Column('source_id', BigInteger, nullable=False),
    Column('started_at', DateTime(timezone=True), nullable=False), Column('completed_at', DateTime(timezone=True), nullable=False),
    Column('payload_json', Text, nullable=False),
    Index('ix_flight_lane_window_order', 'tenant_id', 'generation', 'kind', 'source_id', 'started_at', 'completed_at', 'entity_id'))


def preflight(connection, *, mandatory=False):
    inspector = inspect(connection)
    present = [inspector.has_table(table.name) for table in metadata.sorted_tables]
    if not any(present) and not mandatory:
        return False
    if not all(present):
        raise ValueError('Flight lane build family is absent or partial')
    for table in metadata.sorted_tables:
        actual = {c['name']:c for c in inspector.get_columns(table.name)}
        if (set(actual) != set(table.c.keys()) or inspector.get_pk_constraint(table.name)['constrained_columns']
                != [c.name for c in table.primary_key]):
            raise ValueError('Flight lane build shape is incompatible')
        for expected in table.c:
            field = actual[expected.name]
            compatible = isinstance(field['type'], type(expected.type))
            if isinstance(expected.type, BigInteger) and connection.dialect.name == 'sqlite':
                compatible = isinstance(field['type'], Integer)
            if isinstance(expected.type, String) and not isinstance(expected.type, Text):
                compatible = compatible and field['type'].length == expected.type.length
            if isinstance(expected.type, DateTime) and connection.dialect.name == 'postgresql':
                compatible = compatible and field['type'].timezone
            if not compatible or field['nullable'] != expected.nullable:
                raise ValueError('Flight lane build field is incompatible')
        indices = {i['name']:i for i in inspector.get_indexes(table.name)}
        for index in table.indexes:
            stored = indices.get(index.name, {})
            if stored.get('column_names') != [c.name for c in index.columns] or stored.get('unique'):
                raise ValueError('Flight lane build index is incompatible')
            if index.name == 'ix_flight_lane_joined_first':
                predicate = str(stored.get('dialect_options', {}).get(connection.dialect.name+'_where', ''))
                if ' '.join(predicate.lower().replace('(', '').replace(')', '').split()) not in ('joined is true', 'joined is 1'):
                    raise ValueError('Flight lane joined predicate is incompatible')
    return True


def install(connection):
    inspector = inspect(connection)
    revision = connection.scalar(text('SELECT version FROM raijin_schema_revisions ORDER BY version DESC LIMIT 1')) \
        if inspector.has_table('raijin_schema_revisions') else 0
    if not preflight(connection, mandatory=(revision or 0) >= 113):
        metadata.create_all(connection)


def _check(connection, current):
    from app import console_read_models as rm
    rm.generation_context.require_active()
    actual = rm.state(connection)
    paid = connection.info.get('console_projection_budget')
    if not paid or paid[0] is not connection.get_transaction():
        raise RuntimeError('Flight lane work requires the admitted Root transaction')
    if time.monotonic() >= paid[1]:
        raise rm.ProjectionUnavailable('Orçamento da lane esgotado; checkpoint preservado.')
    if ((actual['tenant_id'], actual['generation']) != (current['tenant_id'], current['generation'])
            or actual['state'] != 'SHADOW' or not actual['capture_enabled'] or not actual['baseline_complete']):
        raise rm.ProjectionUnavailable('Lane aguarda namespace aplicado e ativo.')


def _key(table, current, generation):
    return table.c.tenant_id == current['tenant_id'], table.c.generation == generation


def _json(value, maximum):
    raw = json.dumps(value, ensure_ascii=True, allow_nan=False, sort_keys=True, separators=(',', ':'))
    if len(raw) > maximum:
        raise ValueError('Flight lane packet exceeds budget')
    return raw


def _load(raw, maximum):
    if type(raw) is not str or len(raw) > maximum:
        raise ValueError('Flight lane packet exceeds budget')
    return json.loads(raw)


def _get(connection, current, generation, *, retirement_lease=None):
    _check(connection, current)
    return _read_checkpoint(connection, current, generation, retirement_lease=retirement_lease)


def sealed(connection, current, generation):
    """Read completed material without admitting a Root worker."""
    from app import console_read_models as rm
    row = _read_checkpoint(connection, current, generation)
    if row['state'] != 'DONE' or row['source_version'] != current['version']:
        raise rm.ProjectionUnavailable('Flight lane is not sealed for this version')
    return row


def _read_checkpoint(connection, current, generation, *, retirement_lease=None):
    from app import console_flight_retention
    console_flight_retention.readable(connection, current, generation, retirement_lease)
    from app import console_read_models as rm
    if type(generation) is not str or len(generation) != 32 or any(c not in '0123456789abcdef' for c in generation):
        raise ValueError('Invalid flight lane identity')
    row = connection.execute(select(*(func.substr(c, 1, (MAX_JSON if c.name == 'cohort_json' else
        MAX_FORECAST_CURSOR if c.name=='cursor_json' else MAX_STATE)+1).label(c.name)
        if isinstance(c.type, Text) else c for c in jobs.c)).where(*_key(jobs, current, generation))).mappings().first()
    try:
        if (not row or type(row['protocol']) is not int or row['protocol'] not in (VERSION,2,3)
                or row['root_generation'] != current['generation'] or row['state'] not in ('BUILDING','DONE','ABORTED')
                or row['phase'] not in PHASES or row['state'] == 'DONE' and row['phase'] != 'DONE'
                or type(row['source_version']) is not int or not 0<=row['source_version']<2**63
                or timestamp(row['sampled_at']) is None):
            raise ValueError('Invalid flight lane build')
        if (row['protocol']==VERSION and row['phase'] in ('CAPTURE_QUEUE','FORECAST')
                or row['protocol']!=3 and row['phase']=='WAIT_CAPACITY'):
            raise ValueError('Lane protocol cannot claim this forecast phase')
        cohort = _load(row['cohort_json'], MAX_JSON)
        frontiers = _load(row['frontiers_json'], MAX_STATE)
        cursor = _load(row['cursor_json'], MAX_STATE if row['protocol']==VERSION else MAX_FORECAST_CURSOR)
        wave_fields={'id','source_id','terminal','expected','first'}|({'name','queue_expected'} if row['protocol'] in (2,3) else set())
        cursor_fields={'wave','after','seen','raw','merged','order','union'}|({'queue_order','queue_seen','queue_ready','forecast'} if row['protocol'] in (2,3) else set())
        if row['protocol']==3:cursor_fields.add('capacity')
        if (type(cohort) is not list or len(cohort) > windows.MAX_WAVES
                or any(type(w) is not dict or set(w) != wave_fields for w in cohort)
                or [w['id'] for w in cohort] != sorted({windows._id(w['id']) for w in cohort})
                or type(frontiers) is not dict or set(frontiers) != set(KINDS)
                or any(type(v) is not int or not 0 <= v < 2**63 for v in frontiers.values())
                or type(cursor) is not dict or set(cursor) != cursor_fields
                or any(type(cursor[k]) is not int or not 0 <= cursor[k] < 2**63 for k in ('wave','after','seen','raw','merged'))
                or cursor['wave'] > len(cohort) or cursor['after'] > frontiers[
                    'transfer_queue_items' if row['phase']=='CAPTURE_QUEUE' else lane.KIND]):
            raise ValueError('Invalid flight lane checkpoint')
        for w in cohort:
            windows._id(w['source_id']); windows._count(w['expected'])
            if w['expected']>=2**63:raise ValueError('Invalid lane membership count')
            windows._stamp(w['terminal'])
            if w['first'] is not None: windows._first(w['first'])
        windows._checkpoint(cursor['union'])
        if row['protocol'] in (2,3):
            from app import console_flight_queue_projection as projection
            deferred=row['protocol']==3 and cursor['forecast'] is None
            if row['protocol']==3 and not deferred and row['phase'] not in ('FORECAST','DONE'):
                raise ValueError('Deferred capacity attached before the dependency barrier')
            if row['protocol']==3:
                from app import console_flight_queue_frames
                console_flight_queue_frames.binding(current,dict(row,cohort=cohort,cursor=cursor))
            projection._order(cursor['queue_order'])
            if deferred:
                if row['phase'] in ('FORECAST','DONE') or cursor['queue_order'] is not None or cursor['queue_seen']!=0:
                    raise ValueError('Pending capacity cannot claim a forecast')
            else:
                projection.checkpoint(cursor['forecast'])
                if row['protocol']==3:
                    profile=console_flight_queue_frames.runtime_profile(connection,current,dict(row,cursor=cursor),
                        retirement_lease=retirement_lease)
                    if not profile or any(rate!=max(1.0,profile['effective_mbps']*1_000_000/8)
                                          or basis!=profile['basis'] for _,rate,_,basis in cursor['forecast']['sources']):
                        raise ValueError('Forecast rates disagree with frozen runtime capacity')
                if timestamp(cursor['forecast']['now'])!=timestamp(row['sampled_at']):raise ValueError('Forecast clock changed')
            if (type(cursor['queue_seen']) is not int or not 0<=cursor['queue_seen']<2**63
                    or not deferred and cursor['queue_seen']!=cursor['forecast']['objects']
                    or type(cursor['queue_ready']) is not int or not cursor['queue_seen']<=cursor['queue_ready']<2**63):
                raise ValueError('Invalid forecast item coverage')
            for wave in cohort:
                if type(wave['name']) is not str or not 1<=len(wave['name'])<=128 \
                        or type(wave['queue_expected']) is not int or not 0<=wave['queue_expected']<2**63:
                    raise ValueError('Invalid forecast cohort')
            if not deferred and cursor['forecast']['waves']!=[[w['id'],w['source_id'],w['name']] for w in cohort]:
                raise ValueError('Forecast membership or labels disagree')
            if row['state']=='DONE' and (not cursor['forecast']['sealed'] or cursor['queue_seen']!=cursor['queue_ready']):
                raise ValueError('Incomplete forecast cannot claim completion')
        if (cursor['merged']>cursor['raw'] or cursor['union']['segments']>cursor['raw']
                or row['phase'] in ('UNION','WAIT_CAPACITY','FORECAST','DONE') and cursor['wave']!=len(cohort)
                or row['phase']=='WAIT_CAPACITY' and (not cursor['union']['sealed'] or cursor['forecast'] is not None)
                or row['state']=='DONE' and (not cursor['union']['sealed'] or cursor['union']['segments']!=cursor['raw']
                    or bool(cursor['raw'])!=bool(cursor['merged']))):
            raise ValueError('Incomplete lane cannot claim completion')
        if cursor['order'] is not None:
            order = cursor['order']
            if type(order) is not list or len(order) != 4:
                raise ValueError('Invalid flight lane order cursor')
            windows._id(order[0]);windows._id(order[3])
            if timestamp(order[1]) is None or timestamp(order[2]) <= timestamp(order[1]):
                raise ValueError('Invalid flight lane order cursor')
        if row['state'] == 'BUILDING':
            head = connection.execute(select(heads).where(heads.c.tenant_id == current['tenant_id'])).mappings().first()
            if not head or head['protocol'] != VERSION or head['generation'] != generation:
                raise ValueError('Flight lane head changed')
        return dict(row, cohort=cohort, frontiers=frontiers, cursor=cursor)
    except (ValueError, TypeError, KeyError, RecursionError, OverflowError) as error:
        raise rm.ProjectionUnavailable('Checkpoint da lane incompatível; dados preservados.') from error


def _begin(connection, current, wave_ids):
    """Private finite enrollment from clean wave points, never from a GET."""
    from app import console_read_models as rm, console_flight_board_inputs as board
    _check(connection, current)
    if (type(wave_ids) not in (list, tuple) or len(wave_ids) > windows.MAX_WAVES
            or len(set(wave_ids)) != len(wave_ids)):
        raise ValueError('Invalid selected flight waves')
    wave_ids = sorted(windows._id(w) for w in wave_ids)
    if rm.scopes.configuration(connection)['source_ids'] is not None or not membership.ready(connection, current):
        raise rm.ProjectionUnavailable('Lane exige cobertura global dos vínculos estrangeiros.')
    head = connection.execute(select(heads).where(heads.c.tenant_id == current['tenant_id'])).mappings().first()
    if head and (head['protocol'] != VERSION or head['generation'] is not None):
        raise rm.ProjectionUnavailable('Outra lane captura/calcula ou usa protocolo futuro.')
    p, f, j, c = rm.snapshots, rm.facts.facts, rm.facts.panel_jobs, rm.cells
    if wave_ids and connection.execute(select(j.c.scope_id).where(j.c.tenant_id == current['tenant_id'],
            j.c.family == board.FAMILY, j.c.scope_id.in_(wave_ids)).limit(1)).first():
        raise rm.ProjectionUnavailable('Waves da lane aguardam publicação; nenhum ponto misto foi aberto.')
    rows = list(connection.execute(select(p.c.scope_id, p.c.generation, p.c.contract_version,
        func.substr(p.c.payload_json, 1, board.MAX_POINT+1).label('body'), f.c.source_id, f.c.state,
        func.substr(c.c.metrics_json,1,lane.MAX_PACKET+1).label('expiry_coverage'))
        .join(f, (f.c.tenant_id == p.c.tenant_id) & (f.c.entity_type == 'waves') & (f.c.entity_id == p.c.scope_id))
        .outerjoin(c,(c.c.tenant_id==p.c.tenant_id)&(c.c.scope_type=='wave')&(c.c.scope_id==p.c.scope_id)
            &(c.c.dimension==lane.EXPIRY_DIMENSION))
        .where(p.c.tenant_id == current['tenant_id'], p.c.scope_type == board.SCOPE,
            p.c.scope_id.in_(wave_ids)).order_by(p.c.scope_id).limit(windows.MAX_WAVES))) if wave_ids else []
    if [r.scope_id for r in rows] != wave_ids:
        raise rm.ProjectionUnavailable('Wave sem ponto aplicado; lane não iniciada.')
    cohort = []
    for row in rows:
        value = _load(row.body, board.MAX_POINT)
        if (row.generation != current['generation'] or row.contract_version != rm.CONTRACT_VERSION
                or value.get('protocol') != board.VERSION or value.get('wave_id') != row.scope_id
                or value.get('source_id') != row.source_id):
            raise rm.ProjectionUnavailable('Ponto privado da wave incompatível.')
        terminal = value['object_times']['transfer_completed_at']
        expected=value['lane_candidates']['segments']
        coverage=_load(row.expiry_coverage,lane.MAX_PACKET) if row.expiry_coverage is not None else {}
        if (type(expected) is not int or not 0<=expected<2**63 or type(coverage) is not dict
                or not set(coverage)<={'objects','invalid_objects'}
                or any(type(v) is not int or not 0<=v<2**63 for v in coverage.values())
                or coverage.get('objects',0)!=expected or coverage.get('invalid_objects',0)):
            raise rm.ProjectionUnavailable('Expirações da lane aguardam replay aplicado; nenhum frame foi iniciado.')
        if row.state == 'RESTORE_SCHEDULED' or value['restore_attempt_count'] > 1 and row.state in (
                'RESTORE_REQUESTED','RESTORE_REQUEST_ACCEPTED','RESTORING'):
            terminal = None
        cohort.append(dict(id=row.scope_id, source_id=row.source_id, terminal=windows._stamp(terminal),
            expected=expected, first=None))
    frontiers = {kind:connection.scalar(select(rm.ledger.c.entity_id).where(
        rm.ledger.c.tenant_id == current['tenant_id'], rm.ledger.c.entity_type == kind)
        .order_by(rm.ledger.c.entity_id.desc()).limit(1)) or 0 for kind in KINDS}
    generation = uuid.uuid4().hex
    cursor = dict(wave=0,after=0,seen=0,raw=0,merged=0,order=None,union=windows.empty())
    connection.execute(jobs.insert().values(tenant_id=current['tenant_id'],generation=generation,
        protocol=VERSION,root_generation=current['generation'],source_version=current['version'],sampled_at=rm.now(),
        state='BUILDING',phase='CAPTURE',cohort_json=_json(cohort,MAX_JSON),frontiers_json=_json(frontiers,MAX_STATE),
        cursor_json=_json(cursor,MAX_STATE)))
    rm._upsert(connection,heads,dict(tenant_id=current['tenant_id'],protocol=VERSION,generation=generation),('tenant_id',),('generation',))
    rm._upsert(connection,j,dict(tenant_id=current['tenant_id'],family=FAMILY,scope_id=0,queued_at=rm.now(),
        due_at=rm.now(),attempts=0,requested_version=current['version']),('tenant_id','family','scope_id'),
        ('queued_at','due_at','attempts','requested_version'))
    _check(connection,current)
    return generation


def begin(connection,current,wave_ids):
    """Admission and its intent commit together, including a failed deadline."""
    with connection.begin_nested():
        generation=_begin(connection,current,wave_ids)
        _get(connection,current,generation)
        connection.info['console_lane_admitted']=(connection.get_transaction(),current['tenant_id'],generation)
        return generation


def _save(connection,current,job,**values):
    values.update(cohort_json=_json(job['cohort'],MAX_JSON),cursor_json=_json(job['cursor'],
        MAX_STATE if job['protocol']==VERSION else MAX_FORECAST_CURSOR))
    connection.execute(update(jobs).where(*_key(jobs,current,job['generation'])).values(**values))


def abort(connection,current,generation,error):
    connection.execute(update(jobs).where(*_key(jobs,current,generation),jobs.c.protocol.in_((VERSION,2,3)),
        jobs.c.root_generation==current['generation'],jobs.c.state=='BUILDING')
        .values(state='ABORTED',error_code=type(error).__name__[:80]))
    connection.execute(update(heads).where(heads.c.tenant_id==current['tenant_id'],heads.c.protocol==VERSION,
        heads.c.generation==generation).values(generation=None))


def _read(connection,current,job,kind,ids):
    rows = connection.execute(select(*(func.substr(c,1,MAX_INPUT+1).label(c.name)
        if c.name=='payload_json' else c for c in copies.c)).where(*_key(copies,current,job['generation']),
        copies.c.entity_type==kind,copies.c.entity_id.in_(ids),copies.c.parent_id==0)).mappings() if ids else []
    output = {}
    for row in rows:
        if row['protocol'] != VERSION or type(row['present']) is not bool:
            raise ValueError('Invalid frozen lane protocol')
        packet = _load(row['payload_json'],MAX_INPUT)
        if (packet is None) != (not row['present']):
            raise ValueError('Invalid absent lane input')
        _validate(kind,row['entity_id'],packet)
        if kind==lane.KIND and (row['wave_id']!=(packet['wave_id'] if packet else None)
                or row['queue_id']!=(packet['queue_item_id'] if packet else None)
                or timestamp(row['started_at'])!=(timestamp(packet['started_at']) if packet else None)):
            raise ValueError('Frozen lane order or membership disagrees')
        output[row['entity_id']] = packet
    return output


def _validate(kind,identity,value):
    if value is None:return
    expected={'elapsed'} if kind=='objects' else {'object_id'} if kind=='transfer_queue_items' else {
        'id','wave_id','queue_item_id','started_at','completed_at','bytes_transferred','nearest_expiry_at'}
    if type(value) is not dict or set(value)!=expected:raise ValueError('Invalid frozen lane packet')
    if kind=='objects':
        elapsed=value['elapsed']
        if elapsed is not None and (type(elapsed) not in (int,float) or not math.isfinite(elapsed)):
            raise ValueError('Invalid frozen logical duration')
    elif kind=='transfer_queue_items':windows._id(value['object_id'])
    else:
        if value['id']!=identity:raise ValueError('Frozen segment identity mismatch')
        windows._id(value['id']);windows._id(value['queue_item_id'])
        if value['wave_id'] is not None:windows._id(value['wave_id'])
        windows._stamp(value['started_at'],required=True);windows._stamp(value['completed_at'])
        windows._stamp(value['nearest_expiry_at']);completion._field(value['bytes_transferred'],'count')


def _minimal(kind,identity,value):
    if value is None: return None
    packet = completion.packet(kind,value)
    if packet['source_id']!=value.get('s') or packet['wave_id']!=value.get('w'):
        raise ValueError('Applied lane ownership disagrees')
    if kind == 'objects': return dict(elapsed=packet['transfer_elapsed_seconds'])
    if kind == 'transfer_queue_items': return dict(object_id=packet['object_id'])
    return dict(id=identity,wave_id=packet['wave_id'],queue_item_id=packet['queue_item_id'],
        started_at=packet['started_at'],completed_at=packet['completed_at'],
        bytes_transferred=packet['bytes_transferred'],nearest_expiry_at=windows._stamp(lane.expiry(value)))


def _store(connection,current,job,kind,values):
    for identity,value in values.items():_validate(kind,identity,value)
    rows = [dict(tenant_id=current['tenant_id'],generation=job['generation'],entity_type=kind,entity_id=identity,
        parent_id=0,protocol=VERSION,present=value is not None,wave_id=value.get('wave_id') if value else None,
        queue_id=value.get('queue_item_id') if value else None,started_at=timestamp(value.get('started_at')) if value else None,
        joined=False,payload_json=_json(value,MAX_INPUT)) for identity,value in values.items()]
    if rows:connection.execute(copies.insert(),rows)


def lookup(connection,current,job,kind,ids):
    from app import console_read_models as rm
    _check(connection,current)
    if kind not in KINDS or len(ids)>MAX_PAGE or len(set(ids))!=len(ids):raise ValueError('Invalid lane dependency page')
    for identity in ids:windows._id(identity)
    output=_read(connection,current,job,kind,ids)
    missing=[identity for identity in ids if identity not in output]
    if missing and job['phase']!='CAPTURE':raise rm.ProjectionUnavailable('Dependência não congelada antes do selo.')
    eligible=[identity for identity in missing if identity<=job['frontiers'][kind]]
    found={}
    if eligible:
        for identity,raw in connection.execute(select(rm.ledger.c.entity_id,
                func.substr(rm.ledger.c.payload_json,1,lane.MAX_LEDGER+1)).where(rm.ledger.c.tenant_id==current['tenant_id'],
                    rm.ledger.c.entity_type==kind,rm.ledger.c.entity_id.in_(eligible))):
            found[identity]=_minimal(kind,identity,_load(raw,lane.MAX_LEDGER))
    _store(connection,current,job,kind,{identity:found.get(identity) for identity in missing})
    output.update({identity:found.get(identity) for identity in missing})
    _check(connection,current)
    return output


def observe(connection,current,changes,previous):
    """Before the ordinary ledger replacement; failure aborts only this build."""
    if not any(kind in KINDS for kind,_identity in changes):return
    head=connection.execute(select(heads).where(heads.c.tenant_id==current['tenant_id'])).mappings().first()
    if not head or head['protocol']!=VERSION or head['generation'] is None:return
    from app import console_read_models as rm
    # Check ownership without a deadline first. An expired budget must abort
    # a KNOWN capture before ordinary apply, never silently lose an image.
    owner=connection.execute(select(jobs.c.protocol,jobs.c.root_generation,jobs.c.state,jobs.c.phase)
        .where(*_key(jobs,current,head['generation']))).first()
    if not owner or owner.protocol not in (VERSION,2,3) or owner.root_generation!=current['generation'] or owner.state!='BUILDING' \
            or owner.phase not in (('CAPTURE','CAPTURE_QUEUE') if owner.protocol in (2,3) else ('CAPTURE',)):return
    if owner.phase=='CAPTURE_QUEUE' and not any(kind=='transfer_queue_items' for kind,_identity in changes):
        return  # Object/segment inputs are already sealed; unrelated traffic cannot lose a queue image.
    try:
        with connection.begin_nested():
            job=_get(connection,current,head['generation'])
            selected={w['id'] for w in job['cohort']}
            for kind in KINDS if job['phase']=='CAPTURE' else ():
                ids=[i for k,i in changes if k==kind and i<=job['frontiers'][kind]]
                saved=_read(connection,current,job,kind,ids)
                values={}
                for identity in ids:
                    if identity in saved:continue
                    if time.monotonic()>=connection.info['console_projection_budget'][1]:
                        raise rm.ProjectionUnavailable('Orçamento da captura esgotado.')
                    raw=previous.get((kind,identity))
                    value=_load(raw,lane.MAX_LEDGER) if raw is not None else None
                    if kind==lane.KIND and not (value and value.get('w') in selected
                            or changes[kind,identity] and changes[kind,identity].get('w') in selected):continue
                    values[identity]=_minimal(kind,identity,value)
                _store(connection,current,job,kind,values)
            if job['protocol'] in (2,3):
                from app import console_flight_queue_frames
                console_flight_queue_frames.observe(connection,current,job,changes,previous)
            _check(connection,current)
    except Exception as error:
        abort(connection,current,head['generation'],error)


def _capture(connection,current,job,limit):
    from app import console_read_models as rm
    cursor=job['cursor'];cohort=job['cohort']
    if cursor['wave']==len(cohort):
        cursor.update(wave=0,after=0,seen=0)
        _save(connection,current,job,phase='CAPTURE_QUEUE' if job['protocol'] in (2,3) else 'FIRST');return 1
    wave=cohort[cursor['wave']];kind=lane.KIND;live=membership.rows
    conditions=(copies.c.entity_type==kind,copies.c.wave_id==wave['id'],copies.c.entity_id>cursor['after'])
    old=list(connection.scalars(select(copies.c.entity_id).where(*_key(copies,current,job['generation']),*conditions)
        .order_by(copies.c.entity_id).limit(limit)))
    ids=list(connection.scalars(select(live.c.entity_id).where(live.c.tenant_id==current['tenant_id'],
        live.c.entity_type==kind,live.c.wave_id==wave['id'],live.c.entity_id>cursor['after'],
        live.c.entity_id<=job['frontiers'][kind]).order_by(live.c.entity_id).limit(limit)))
    ids=sorted(set(old+ids))[:limit]
    segments=lookup(connection,current,job,kind,ids)
    members={i:v for i,v in segments.items() if v is not None and v['wave_id']==wave['id']}
    queues=lookup(connection,current,job,'transfer_queue_items',sorted({v['queue_item_id'] for v in members.values()}))
    lookup(connection,current,job,'objects',sorted({v['object_id'] for v in queues.values() if v is not None}))
    for identity,segment in members.items():
        if queues[segment['queue_item_id']] is None:continue
        connection.execute(update(copies).where(*_key(copies,current,job['generation']),copies.c.entity_type==kind,
            copies.c.entity_id==identity,copies.c.parent_id==0).values(joined=True))
        if segment['bytes_transferred']>0:
            key=(*_key(copies,current,job['generation']),copies.c.entity_type=='positive_heads',
                copies.c.entity_id==segment['queue_item_id'],copies.c.parent_id==wave['id'])
            saved=connection.execute(select(copies.c.protocol,func.substr(copies.c.payload_json,1,MAX_INPUT+1))
                .where(*key)).first()
            if saved and saved[0]!=VERSION:raise ValueError('Future positive head is preserved')
            before=_load(saved[1],MAX_INPUT) if saved else None
            if before is None or (timestamp(segment['started_at']),identity)>(timestamp(before['started_at']),before['id']):
                rm._upsert(connection,copies,dict(tenant_id=current['tenant_id'],generation=job['generation'],
                    entity_type='positive_heads',entity_id=segment['queue_item_id'],parent_id=wave['id'],
                    protocol=VERSION,present=True,wave_id=wave['id'],queue_id=segment['queue_item_id'],
                    started_at=timestamp(segment['started_at']),joined=False,
                    payload_json=_json(dict(id=identity,started_at=segment['started_at']),MAX_INPUT)),
                    ('tenant_id','generation','entity_type','entity_id','parent_id'),('started_at','payload_json'))
    cursor['seen']+=len(members)
    if ids:cursor['after']=ids[-1]
    if len(ids)<limit:
        if cursor['seen']!=wave['expected']:raise rm.ProjectionUnavailable('Pertencimento da lane incompleto no EOF.')
        cursor.update(wave=cursor['wave']+1,after=0,seen=0)
    _save(connection,current,job)
    return max(1,len(ids))


def _cohort(job):
    return {w['id']:dict(source_id=w['source_id'],transfer_completed_at=w['terminal'],first_segment=w['first']) for w in job['cohort']}


def _first(connection,current,job,limit):
    cursor=job['cursor'];page=job['cohort'][cursor['wave']:cursor['wave']+limit]
    for wave in page:
        row=connection.execute(select(copies.c.started_at,copies.c.entity_id).where(*_key(copies,current,job['generation']),
            copies.c.entity_type==lane.KIND,copies.c.wave_id==wave['id'],copies.c.joined.is_(True))
            .order_by(copies.c.started_at,copies.c.entity_id).limit(1)).first()
        wave['first']=[timestamp(row[0]).isoformat(),row[1]] if row else None
    cursor['wave']+=len(page)
    if cursor['wave']==len(job['cohort']):cursor.update(wave=0,after=0);_save(connection,current,job,phase='RESOLVE')
    else:_save(connection,current,job)
    return max(1,len(page))


def _put_window(connection,current,job,kind,identity,value):
    from app import console_read_models as rm
    value=windows._interval(value)
    rm._upsert(connection,intervals,dict(tenant_id=current['tenant_id'],generation=job['generation'],kind=kind,
        entity_id=identity,protocol=VERSION,source_id=value['source_id'],started_at=timestamp(value['start_at']),
        completed_at=timestamp(value['end_at']),payload_json=_json(value,MAX_STATE)),
        ('tenant_id','generation','kind','entity_id'),('protocol','source_id','started_at','completed_at','payload_json'))


def _resolve(connection,current,job,limit):
    cursor=job['cursor']
    if cursor['wave']==len(job['cohort']):_save(connection,current,job,phase='UNION');return 1
    wave=job['cohort'][cursor['wave']]
    rows=list(connection.execute(select(copies.c.entity_id,copies.c.joined,func.substr(copies.c.payload_json,1,MAX_INPUT+1))
        .where(*_key(copies,current,job['generation']),copies.c.entity_type==lane.KIND,copies.c.wave_id==wave['id'],
            copies.c.entity_id>cursor['after']).order_by(copies.c.entity_id).limit(limit)))
    context=_cohort(job)
    for identity,joined,raw in rows:
        if not joined:continue
        segment=_load(raw,MAX_INPUT);queue_id=segment['queue_item_id']
        queue=lookup(connection,current,job,'transfer_queue_items',[queue_id])[queue_id]
        obj=lookup(connection,current,job,'objects',[queue['object_id']])[queue['object_id']]
        candidates=dict.fromkeys(context)
        values=list(connection.execute(select(copies.c.parent_id,func.substr(copies.c.payload_json,1,MAX_INPUT+1),copies.c.protocol)
            .where(*_key(copies,current,job['generation']),copies.c.entity_type=='positive_heads',copies.c.entity_id==queue_id)
            .order_by(copies.c.parent_id).limit(windows.MAX_WAVES+1)))
        if len(values)>len(context):raise ValueError('Invalid frozen positive cohort')
        for parent,value,protocol in values:
            if parent not in context or protocol!=VERSION:raise ValueError('Foreign/future frozen positive wave')
            candidates[parent]=_load(value,MAX_INPUT)
        winner=windows.positive_winner(context,candidates)
        # The kernel's packet validation is retained, using only the exact
        # completion fields needed for these already frozen joins.
        queue_packet=completion.encode('transfer_queue_items',dict(source_id=wave['source_id'],wave_id=wave['id'],
            object_id=queue['object_id'],available_at=None,attempts=0))
        object_packet=completion.encode('objects',dict(source_id=wave['source_id'],wave_id=wave['id'],size_bytes=0,
            state='FROZEN',is_current_revision=False,delivery_integrity_status=None,
            restore_requested_at=None,restored_at=None,transfer_elapsed_seconds=obj['elapsed'])) if obj is not None else None
        value=windows.intervals([segment],waves=context,queues={queue_id:queue_packet},objects={queue['object_id']:object_packet},
            positive_ids={queue_id:winner},now=job['sampled_at'])[0]
        _put_window(connection,current,job,'RAW',identity,value);cursor['raw']+=1
    if rows:cursor['after']=rows[-1][0]
    if len(rows)<limit:cursor.update(wave=cursor['wave']+1,after=0)
    _save(connection,current,job)
    return max(1,len(rows))


def _union(connection,current,job,limit):
    cursor=job['cursor'];t=intervals
    query=select(t.c.entity_id,t.c.source_id,t.c.started_at,t.c.completed_at,
        func.substr(t.c.payload_json,1,MAX_STATE+1),t.c.protocol).where(*_key(t,current,job['generation']),t.c.kind=='RAW')
    if cursor['order'] is not None:
        source,start,end,identity=cursor['order']
        query=query.where(tuple_(t.c.source_id,t.c.started_at,t.c.completed_at,t.c.entity_id)
            >tuple_(source,timestamp(start),timestamp(end),identity))
    rows=list(connection.execute(query.order_by(t.c.source_id,t.c.started_at,t.c.completed_at,t.c.entity_id).limit(limit)))
    values=[]
    for _identity,source,start,end,raw,protocol in rows:
        value=windows._interval(_load(raw,MAX_STATE))
        if (protocol!=VERSION or value['source_id']!=source or timestamp(value['start_at'])!=timestamp(start)
                or timestamp(value['end_at'])!=timestamp(end)):raise ValueError('Frozen window order or protocol disagrees')
        values.append(value)
    unit=windows.advance(cursor['union'],values);closed=unit['windows']
    cursor['union']=unit['checkpoint']
    if rows:
        identity,source,start,end,_raw,_protocol=rows[-1]
        cursor['order']=[source,timestamp(start).isoformat(),timestamp(end).isoformat(),identity]
    if len(rows)<limit:
        if cursor['union']['segments']!=cursor['raw']:raise ValueError('Incomplete raw lane EOF')
        unit=windows.seal(cursor['union']);cursor['union']=unit['checkpoint'];closed+=unit['windows']
    for value in closed:
        cursor['merged']+=1;_put_window(connection,current,job,'MERGED',cursor['merged'],value)
    if cursor['union']['sealed']:
        if job['protocol'] in (2,3):
            _save(connection,current,job,phase='WAIT_CAPACITY' if job['cursor']['forecast'] is None else 'FORECAST')
        else:
            _save(connection,current,job,state='DONE',phase='DONE')
            connection.execute(update(heads).where(heads.c.tenant_id==current['tenant_id'],heads.c.protocol==VERSION,
                heads.c.generation==job['generation']).values(generation=None))
    else:_save(connection,current,job)
    return max(1,len(rows))


def advance(connection,current,limit):
    """One same-Root paid phase; nested rollback preserves cursor and output."""
    if type(limit) is not int or not 1<=limit<=1000:raise ValueError('Invalid lane unit budget')
    _check(connection,current)
    head=connection.execute(select(heads).where(heads.c.tenant_id==current['tenant_id'])).mappings().first()
    if head and head['protocol']!=VERSION:raise ValueError('Future lane head is preserved')
    if not head or head['generation'] is None:return 1,True
    with connection.begin_nested():
        job=_get(connection,current,head['generation'])
        from app import console_flight_queue_frames
        used={'CAPTURE':_capture,'CAPTURE_QUEUE':console_flight_queue_frames.capture,'FIRST':_first,
            'RESOLVE':_resolve,'UNION':_union,'WAIT_CAPACITY':console_flight_queue_frames.wait_capacity,
            'FORECAST':console_flight_queue_frames.advance}[job['phase']](
            connection,current,job,min(limit,MAX_PAGE))
        _check(connection,current)
        return used,_get(connection,current,job['generation'])['state']=='DONE'


def waiting(connection,current):
    """Bounded scheduler hint, after advance has validated the active owner."""
    _check(connection,current)
    return connection.execute(select(jobs.c.generation).join(heads,
        (heads.c.tenant_id==jobs.c.tenant_id)&(heads.c.generation==jobs.c.generation)).where(
            jobs.c.tenant_id==current['tenant_id'],jobs.c.protocol==3,jobs.c.state=='BUILDING',
            jobs.c.phase=='WAIT_CAPACITY',heads.c.protocol==VERSION).limit(1)).first() is not None


def page(connection,current,generation,*,after=0,limit=MAX_PAGE,lease_id=None):
    """Private final windows only; no live fallback, sorting or source scan."""
    from app import console_read_models as rm
    if type(after) is not int or not 0<=after<2**63 or type(limit) is not int or not 1<=limit<=MAX_PAGE:
        raise ValueError('Invalid final lane page')
    job=_get(connection,current,generation,retirement_lease=lease_id)
    if job['state']!='DONE':raise rm.ProjectionUnavailable('Lane ainda não publicada integralmente.')
    if after>job['cursor']['merged']:raise ValueError('Final lane cursor exceeds EOF')
    rows=list(connection.execute(select(intervals.c.entity_id,func.substr(intervals.c.payload_json,1,MAX_STATE+1),
            intervals.c.protocol,intervals.c.source_id,intervals.c.started_at,intervals.c.completed_at)
        .where(*_key(intervals,current,generation),intervals.c.kind=='MERGED',intervals.c.entity_id>after)
        .order_by(intervals.c.entity_id).limit(limit+1)))
    if [r[0] for r in rows]!=list(range(after+1,after+len(rows)+1)) or len(rows)<limit+1 and after+len(rows)!=job['cursor']['merged']:
        raise rm.ProjectionUnavailable('Publicação da lane incompleta; nenhum prefixo foi devolvido como completo.')
    values=[]
    for _identity,raw,protocol,source,start,end in rows:
        value=windows._interval(_load(raw,MAX_STATE))
        if (protocol!=VERSION or value['source_id']!=source or timestamp(value['start_at'])!=timestamp(start)
                or timestamp(value['end_at'])!=timestamp(end)):raise rm.ProjectionUnavailable('Publicação da lane incompatível.')
        values.append(value)
    return dict(items=values[:limit],next=rows[limit-1][0] if len(rows)>limit else None,
        sampled_at=timestamp(job['sampled_at']),source_version=job['source_version'])
