"""Budgeted Root indexes over normalized immutable recovery fragments.

Private staging only: no public report registration or implicit legacy copy.
Each parser journal, checksum prefix, completed node and queue checkpoint share
the admitted Root transaction. One wave's three evidence fields publish together.
"""

from datetime import timedelta
import json
import time

from sqlalchemy import (BigInteger, Boolean, CheckConstraint, Column, DateTime, Index, Integer,
    MetaData, String, Table, Text, delete, func, select, text, update)

from app import console_archive_json as parser, console_recovery_fragments as source

VERSION = 1
TYPE = 'wave_recovery_snapshots'
metadata = MetaData()
nodes = Table('console_archive_nodes', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('artifact_id', String(32), primary_key=True),
    Column('node_id', BigInteger, primary_key=True), Column('parent_id', BigInteger), Column('key_json', Text),
    Column('member_index', BigInteger), Column('kind', String(16), nullable=False),
    Column('start', BigInteger, nullable=False), Column('end', BigInteger, nullable=False),
    Column('items', BigInteger), Column('chars', BigInteger),
    Index('ix_console_archive_children', 'tenant_id', 'artifact_id', 'parent_id', 'member_index', 'node_id'),
    Index('ix_console_archive_fields', 'tenant_id', 'artifact_id', 'parent_id', 'key_json', 'node_id'),
    CheckConstraint('key_json IS NULL OR length(key_json)<=1538', name='ck_console_archive_key_size'))
heads = Table('console_archive_heads', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('wave_id', BigInteger, primary_key=True),
    Column('generation', String(32), nullable=False), Column('source_version', BigInteger, nullable=False),
    Column('protocol', Integer, nullable=False), Column('bundle_json', Text, nullable=False),
    Column('computed_at', DateTime(timezone=True), nullable=False),
    CheckConstraint('length(bundle_json)<=4096', name='ck_console_archive_head_bundle'))
jobs = Table('console_archive_jobs', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('wave_id', BigInteger, primary_key=True),
    Column('requested_version', BigInteger, nullable=False), Column('processing_version', BigInteger, nullable=False),
    Column('bundle_json', Text), Column('field_index', Integer, nullable=False), Column('parser_json', Text, nullable=False),
    Column('verified_parts', BigInteger, nullable=False), Column('verified_bytes', BigInteger, nullable=False),
    Column('checksum', String(64), nullable=False), Column('part_checksum', String(64)),
    Column('last_served_version', BigInteger, nullable=False), Column('queued_at', DateTime(timezone=True), nullable=False),
    Column('failures', Integer, nullable=False), Column('retry_at', DateTime(timezone=True)), Column('error_code', String(80)),
    Index('ix_console_archive_ready', 'tenant_id', 'last_served_version', 'queued_at', 'wave_id',
        postgresql_where=text('failures=0'), sqlite_where=text('failures=0')),
    Index('ix_console_archive_retry', 'tenant_id', 'retry_at', 'last_served_version', 'queued_at', 'wave_id',
        postgresql_where=text('failures>0'), sqlite_where=text('failures>0')),
    Index('ix_console_archive_catalog', 'tenant_id', 'queued_at', 'wave_id'),
    CheckConstraint('bundle_json IS NULL OR length(bundle_json)<=4096', name='ck_console_archive_job_bundle'),
    CheckConstraint(f'length(parser_json)<={parser.MAX_CHECKPOINT}', name='ck_console_archive_job_parser'))
bootstrap = Table('console_archive_bootstrap', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('protocol', Integer, nullable=False),
    Column('tracking', String(32), nullable=False), Column('cursor_id', BigInteger, nullable=False),
    Column('done', Boolean, nullable=False),Column('failures',Integer,nullable=False,server_default=text('0')),
    Column('retry_at',DateTime(timezone=True)),Column('error_code',String(80)))
retired = Table('console_archive_retired', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('artifact_id', String(32), primary_key=True),
    Column('wave_id', BigInteger, nullable=False), Column('cursor_id', BigInteger, nullable=False),
    Column('queued_at', DateTime(timezone=True), nullable=False))


def _seed(connection, current):
    return connection.execute(select(bootstrap).where(bootstrap.c.tenant_id == current['tenant_id'])).mappings().first()


def _tracking(connection):
    return connection.scalar(select(source.control.c.tracking).where(source.control.c.id == 1))


def _eligible(connection, current):
    from app import console_read_models as rm
    return (current['state'] == 'SHADOW' and current['capture_enabled'] and current['baseline_complete']
        and rm.facts.ready(connection, current['tenant_id']) and source.ready(connection))


def _job_query(current, at, *, retry=False):
    base = select(jobs).where(jobs.c.tenant_id == current['tenant_id'])
    if retry:
        return base.where(jobs.c.failures > 0, jobs.c.retry_at <= at).order_by(jobs.c.retry_at,
            jobs.c.last_served_version, jobs.c.queued_at, jobs.c.wave_id).limit(1)
    return base.where(jobs.c.failures == 0).order_by(jobs.c.last_served_version, jobs.c.queued_at, jobs.c.wave_id).limit(1)


def _next(connection, current, at):
    first = int(current['version'])//32 % 2 == 1
    for retry in (first, not first):
        identity = connection.scalar(_job_query(current, at, retry=retry).with_only_columns(jobs.c.wave_id))
        if identity is not None:
            columns = [func.substr(column, 1, 4097).label(column.name) if column.name == 'bundle_json'
                else func.substr(column, 1, parser.MAX_CHECKPOINT+1).label(column.name)
                if column.name == 'parser_json' else column for column in jobs.c]
            return connection.execute(select(*columns).where(jobs.c.tenant_id == current['tenant_id'], jobs.c.wave_id == identity)
                .with_for_update()).mappings().first()
    return None


def work_pending(connection, current, at):
    from app import console_read_models as rm
    if not _eligible(connection, current): return False
    seed = _seed(connection, current)
    if seed is not None and seed['protocol'] != VERSION: return False
    if seed is not None and seed['retry_at'] and rm.facts.timestamp(seed['retry_at'])>rm.facts.timestamp(at):return False
    if seed is None:
        return connection.execute(select(rm.ledger.c.entity_id).where(rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == TYPE).limit(1)).first() is not None
    return (not seed['done'] or seed['tracking'] != _tracking(connection)
        or connection.execute(select(retired.c.artifact_id).where(retired.c.tenant_id == current['tenant_id']).limit(1)).first() is not None
        or any(connection.execute(_job_query(current, at, retry=value).with_only_columns(jobs.c.wave_id)).first() is not None
            for value in (False, True)))


def request(connection, current, wave, at):
    from app import console_read_models as rm
    if type(wave) is not int or not 0 < wave < 2**63: raise ValueError('Invalid archive wave')
    if connection.dialect.name == 'postgresql':
        from sqlalchemy.dialects.postgresql import insert
    else:
        from sqlalchemy.dialects.sqlite import insert
    version = connection.scalar(select(heads.c.source_version).where(heads.c.tenant_id == current['tenant_id'], heads.c.wave_id == wave)) or 0
    statement = insert(jobs).values(tenant_id=current['tenant_id'], wave_id=wave, requested_version=1, processing_version=0,
        bundle_json=None, field_index=0, parser_json=parser.checkpoint(parser.initial()), verified_parts=0, verified_bytes=0,
        checksum=source.INITIAL_CHAIN, part_checksum=None, last_served_version=version, queued_at=at, failures=0, retry_at=None)
    connection.execute(statement.on_conflict_do_update(index_elements=['tenant_id','wave_id'],
        set_=dict(requested_version=jobs.c.requested_version+1)))


def observe(connection, current, changes, previous, at):
    from app import console_read_models as rm
    for (kind, identity), payload in changes.items():
        if kind == TYPE:
            request(connection, current, identity, at)
        elif kind == 'waves':
            raw = previous.get((kind, identity))
            old = json.loads(raw) if raw else None
            if old and old.get('s') != (payload or {}).get('s'):
                rm.enqueue(connection, current, TYPE, identity)


def _ids(bundle):
    return {value['artifact_id'] for value in bundle['fields'].values()} if bundle else set()


def _small(raw, limit=4096):
    if not isinstance(raw, str) or len(raw) > limit: raise ValueError('Invalid bounded archive metadata')
    value = json.loads(raw)
    if not isinstance(value, dict): raise ValueError('Invalid archive bundle')
    return value


def _retire(connection, current, wave, identities, at):
    from app import console_read_models as rm
    if identities:
        rm._upsert(connection, retired, [dict(tenant_id=current['tenant_id'], artifact_id=identity,
            wave_id=wave, cursor_id=0, queued_at=at) for identity in sorted(identities)],
            ('tenant_id','artifact_id'), ('wave_id',), bulk_parameters=True)


def _wake_panel(connection, current, wave, at):
    from app import console_read_models as rm, main
    owner = connection.scalar(select(main.Wave.source_id).where(main.Wave.id == wave))
    if owner is None or not rm.scopes.source_allowed(connection, owner):
        return
    rm._upsert(connection, rm.facts.panel_jobs, dict(tenant_id=current['tenant_id'], family='waves',
        scope_id=owner, queued_at=at, due_at=at, attempts=0, error_code=None,
        requested_version=int(current['version'])+1), ('tenant_id','family','scope_id'),
        ('due_at','attempts','error_code','requested_version'))


def _bundle(connection, current, wave):
    from app import console_read_models as rm, main
    # The generic input already exists. Resolve only applied owner/PK packets;
    # pending canonical/current inbox identities must settle before indexing.
    for tenant in rm.capture_namespace.for_tenant(connection, current['tenant_id']):
        for kind in (TYPE, 'waves'):
            if connection.execute(select(rm.changes.c.entity_id).where(rm.changes.c.tenant_id == tenant,
                    rm.changes.c.entity_type == kind, rm.changes.c.entity_id == wave).limit(1)).first():
                raise rm.ProjectionUnavailable('Histórico aguardando aplicação de metadados.')
    raw = connection.scalar(select(func.substr(rm.ledger.c.payload_json, 1, 4097)).where(
        rm.ledger.c.tenant_id == current['tenant_id'], rm.ledger.c.entity_type == TYPE, rm.ledger.c.entity_id == wave))
    if raw is None: return None
    packet = _small(raw)
    owner = connection.scalar(select(main.Wave.source_id).where(main.Wave.id == wave))
    if packet.get('w') != wave or packet.get('s') != owner or not rm.scopes.source_allowed(connection, owner):
        raise rm.ProjectionUnavailable('Histórico sem dono aplicado compatível com o cohort.')
    return source.bundle(connection, wave)


def _start_job(connection, current, job, bundle, at):
    from app import console_read_models as rm
    old = _small(job['bundle_json']) if job['bundle_json'] else None
    if old != bundle:
        public = connection.scalar(select(func.substr(heads.c.bundle_json,1,4097)).where(heads.c.tenant_id == current['tenant_id'], heads.c.wave_id == job['wave_id']))
        keep = _ids(_small(public)) if public else set()
        _retire(connection, current, job['wave_id'], _ids(old)-_ids(bundle)-keep, at)
        job.update(bundle_json=rm.dumps(bundle), field_index=0, parser_json=parser.checkpoint(parser.initial()),
            verified_parts=0, verified_bytes=0, checksum=source.INITIAL_CHAIN, part_checksum=None)
    job['processing_version'] = job['requested_version']


def _gc(connection, current, limit):
    row = connection.execute(select(retired).where(retired.c.tenant_id == current['tenant_id'])
        .order_by(retired.c.artifact_id).limit(1).with_for_update()).mappings().first()
    if row is None: return 0
    key = (retired.c.tenant_id == current['tenant_id'], retired.c.artifact_id == row['artifact_id'])
    public = connection.scalar(select(func.substr(heads.c.bundle_json,1,4097)).where(heads.c.tenant_id == current['tenant_id'], heads.c.wave_id == row['wave_id']))
    pending = connection.scalar(select(func.substr(jobs.c.bundle_json,1,4097)).where(jobs.c.tenant_id == current['tenant_id'], jobs.c.wave_id == row['wave_id']))
    if row['artifact_id'] in (_ids(_small(public)) if public else set()) | (_ids(_small(pending)) if pending else set()):
        connection.execute(delete(retired).where(*key)); return 1
    ids = list(connection.scalars(select(nodes.c.node_id).where(nodes.c.tenant_id == current['tenant_id'],
        nodes.c.artifact_id == row['artifact_id'], nodes.c.node_id > row['cursor_id']).order_by(nodes.c.node_id).limit(limit)))
    if ids:
        connection.execute(delete(nodes).where(nodes.c.tenant_id == current['tenant_id'], nodes.c.artifact_id == row['artifact_id'], nodes.c.node_id.in_(ids)))
    if len(ids) < limit:
        connection.execute(delete(retired).where(*key))
    else:
        connection.execute(update(retired).where(*key).values(cursor_id=ids[-1]))
    return max(1, len(ids))


def _step(connection, current, job, at, limit, deadline):
    from app import console_read_models as rm
    protocol = connection.scalar(select(heads.c.protocol).where(
        heads.c.tenant_id == current['tenant_id'], heads.c.wave_id == job['wave_id']))
    if protocol is not None and protocol != VERSION:
        raise rm.ProjectionUnavailable('Publicação histórica pertence a um protocolo incompatível.')
    bundle = _bundle(connection, current, job['wave_id'])
    if bundle is None:
        old = connection.scalar(select(func.substr(heads.c.bundle_json,1,4097)).where(heads.c.tenant_id == current['tenant_id'], heads.c.wave_id == job['wave_id']))
        _retire(connection, current, job['wave_id'], _ids(_small(old)) if old else set(), at)
        if job['bundle_json']: _retire(connection,current,job['wave_id'],_ids(_small(job['bundle_json'])),at)
        connection.execute(delete(heads).where(heads.c.tenant_id == current['tenant_id'], heads.c.wave_id == job['wave_id']))
        _wake_panel(connection,current,job['wave_id'],at)
        return 1, True
    _start_job(connection, current, job, bundle, at)
    field = source.FIELDS[job['field_index']]
    doc = bundle['fields'][field]
    state = parser.restore(job['parser_json'])
    ordinal = state['offset']//source.PART_CHARS if field != 'manifest_csv' else job['verified_parts']
    body = ''
    if ordinal < doc['parts']:
        body, digest = source.part(connection, doc, ordinal)
        if ordinal == job['verified_parts']:
            job['checksum'] = source.chain(job['checksum'], ordinal, body, digest)
            job['verified_parts'] += 1
            job['verified_bytes'] += len(body.encode('utf-8'))
            job['part_checksum'] = digest
        elif ordinal != job['verified_parts']-1 or digest != job['part_checksum']:
            raise rm.ProjectionUnavailable('Revisão do fragmento alterada durante indexação.')
    elif ordinal > doc['parts']:
        raise ValueError('Archive fragment cursor exceeds source')
    used = 1
    if field == 'manifest_csv':
        complete = job['verified_parts'] == doc['parts']
    else:
        local = state['offset'] % source.PART_CHARS
        step = parser.advance(state, body[local:], max_nodes=min(limit, parser.MAX_NODES),
            eof=ordinal*source.PART_CHARS+len(body) == doc['chars'], deadline=deadline)
        if not step['consumed'] and not step['nodes'] and not step['complete']:
            return 1, False  # Source verification/initialization was real work.
        if step['nodes']:
            rows = [dict(tenant_id=current['tenant_id'], artifact_id=doc['artifact_id'], node_id=value['id'],
                parent_id=value['parent'], key_json=json.dumps(value['key'],ensure_ascii=True) if value['key'] is not None else None,
                member_index=value['index'], kind=value['kind'], start=value['start'], end=value['end'],
                items=value['items'], chars=value['chars']) for value in step['nodes']]
            rm._upsert(connection,nodes,rows,('tenant_id','artifact_id','node_id'),
                ('parent_id','key_json','member_index','kind','start','end','items','chars'),bulk_parameters=True)
        used = max(1,len(step['nodes']))
        job['parser_json'] = parser.checkpoint(step['state'])
        complete = step['complete']
        if complete:
            root = connection.execute(select(nodes.c.kind,nodes.c['items']).where(nodes.c.tenant_id==current['tenant_id'],
                nodes.c.artifact_id==doc['artifact_id'],nodes.c.node_id==1)).first()
            if root is None or root.kind != ('object' if field=='report_json' else 'array'):
                raise ValueError('Incompatible archived report/object-list format')
    if complete:
        if job['verified_parts']!=doc['parts'] or job['verified_bytes']!=doc['bytes'] or job['checksum']!=doc['checksum']:
            raise rm.ProjectionUnavailable('Checksum ou cobertura do arquivo histórico incompatível.')
        job.update(field_index=job['field_index']+1, parser_json=parser.checkpoint(parser.initial()), verified_parts=0,
            verified_bytes=0, checksum=source.INITIAL_CHAIN,part_checksum=None)
        if job['field_index']==len(source.FIELDS):
            if _bundle(connection,current,job['wave_id'])!=bundle:
                raise rm.ProjectionUnavailable('Captura histórica mudou antes da publicação.')
            old=connection.scalar(select(func.substr(heads.c.bundle_json,1,4097)).where(heads.c.tenant_id==current['tenant_id'],heads.c.wave_id==job['wave_id']))
            rm._upsert(connection,heads,dict(tenant_id=current['tenant_id'],wave_id=job['wave_id'],generation=current['generation'],
                source_version=int(current['version'])+1,protocol=VERSION,bundle_json=rm.dumps(bundle),computed_at=at),
                ('tenant_id','wave_id'),('generation','source_version','protocol','bundle_json','computed_at'))
            from app import console_wave_report_publication as publication
            publication.publish_saved(connection,current,job['wave_id'])
            _retire(connection,current,job['wave_id'],(_ids(_small(old)) if old else set())-_ids(bundle),at)
            _wake_panel(connection,current,job['wave_id'],at)
            return used,True
    return used,False


def _seed_page(connection,current,seed,at,limit,deadline):
    from app import console_read_models as rm
    page=list(connection.scalars(select(rm.ledger.c.entity_id).where(rm.ledger.c.tenant_id==current['tenant_id'],
        rm.ledger.c.entity_type==TYPE,rm.ledger.c.entity_id>seed['cursor_id']).order_by(rm.ledger.c.entity_id).limit(min(limit,50))))
    done=[]
    for wave in page:
        if time.monotonic()>=deadline:break
        request(connection,current,wave,at);done.append(wave)
    if page and not done:return 0
    connection.execute(update(bootstrap).where(bootstrap.c.tenant_id==current['tenant_id']).values(
        cursor_id=done[-1]if done else seed['cursor_id'],done=len(done)==len(page)and len(page)<min(limit,50)))
    return max(1,len(done))


def advance(connection,current,at,limit,*,deadline):
    from app import console_read_models as rm
    if type(limit)is not int or not 0<=limit<=512:raise ValueError('Invalid archive work budget')
    if not limit or time.monotonic()>=deadline or not _eligible(connection,current):return 0
    seed=_seed(connection,current)
    if seed is not None and seed['protocol']!=VERSION:return 0
    if seed is not None and seed['retry_at'] and rm.facts.timestamp(seed['retry_at'])>rm.facts.timestamp(at):return 0
    if seed is None or seed['tracking']!=_tracking(connection):
        rm._upsert(connection,bootstrap,dict(tenant_id=current['tenant_id'],protocol=VERSION,tracking=_tracking(connection),
            cursor_id=0,done=False,failures=0,retry_at=None,error_code=None),('tenant_id',),
            ('protocol','tracking','cursor_id','done','failures','retry_at','error_code'));return 1
    if not seed['done'] and (int(current['version'])+int(current['version'])//16)%2==0:
        return _seed_page(connection,current,seed,at,limit,deadline)
    if (int(current['version'])//32)%2 and time.monotonic()<deadline:
        used=_gc(connection,current,limit)
        if used:return used
    job=_next(connection,current,at)
    if job is None:
        used=_gc(connection,current,limit)if time.monotonic()<deadline else 0
        if used:return used
        # Preference is not an eligibility gate. With no other work the Root
        # revision cannot advance, so waiting for a different turn deadlocks
        # late enrollment/repair in an otherwise idle installation.
        return _seed_page(connection,current,seed,at,limit,deadline)if not seed['done']and time.monotonic()<deadline else 0
    job=dict(job)
    key=(jobs.c.tenant_id==current['tenant_id'],jobs.c.wave_id==job['wave_id'])
    try:
        with connection.begin_nested():
            used,finished=_step(connection,current,job,at,limit,deadline)
            if not used:return 0
    except Exception as error:
        connection.execute(update(jobs).where(*key).values(failures=min(job['failures']+1,2**31-1),
            error_code=type(error).__name__[:80],retry_at=at+timedelta(seconds=15),last_served_version=int(current['version'])+1))
        return 1
    if finished:
        connection.execute(delete(jobs).where(*key))
    else:
        connection.execute(update(jobs).where(*key).values(**{name:job[name]for name in ('processing_version','bundle_json',
            'field_index','parser_json','verified_parts','verified_bytes','checksum','part_checksum')},
            failures=0,retry_at=None,error_code=None,last_served_version=int(current['version'])+1))
    return used


def guarded_advance(connection,current,at,limit,*,deadline):
    """A corrupt private journal/GC must not roll back unrelated Root inputs."""
    from app import console_read_models as rm
    if type(limit)is not int or not 0<=limit<=512:raise ValueError('Invalid archive work budget')
    try:
        with connection.begin_nested():
            used=advance(connection,current,at,limit,deadline=deadline)
    except Exception as error:
        seed=_seed(connection,current)
        if seed is None or seed['protocol']!=VERSION:raise
        connection.execute(update(bootstrap).where(bootstrap.c.tenant_id==current['tenant_id']).values(
            failures=min(seed['failures']+1,2**31-1),retry_at=at+timedelta(seconds=15),error_code=type(error).__name__[:80]))
        return 1
    if used:
        connection.execute(update(bootstrap).where(bootstrap.c.tenant_id==current['tenant_id']).values(failures=0,retry_at=None,error_code=None))
    return used


def pending(connection,current):
    from app import console_read_models as rm
    seed=_seed(connection,current)
    if seed and (not seed['done'] or seed['tracking']!=_tracking(connection)):return True
    return (connection.execute(select(jobs.c.wave_id).where(jobs.c.tenant_id==current['tenant_id']).limit(1)).first()is not None
        or connection.execute(select(retired.c.artifact_id).where(retired.c.tenant_id==current['tenant_id']).limit(1)).first()is not None
        or seed is None and connection.execute(select(rm.ledger.c.entity_id).where(rm.ledger.c.tenant_id==current['tenant_id'],
            rm.ledger.c.entity_type==TYPE).limit(1)).first()is not None)


def diagnostics(connection,current):
    columns=[jobs.c[name]for name in ('wave_id','field_index','requested_version','processing_version','failures',
        'retry_at','error_code','queued_at','last_served_version')]
    rows=list(connection.execute(select(*columns).where(jobs.c.tenant_id==current['tenant_id']).order_by(
        jobs.c.queued_at,jobs.c.wave_id).limit(21)).mappings())
    seed=_seed(connection,current)
    return dict(checkpoint=dict(seed)if seed else None,tracking_ready=source.ready(connection),
        jobs=[dict(row)for row in rows[:20]],more=len(rows)>20,publication_ready=False)
