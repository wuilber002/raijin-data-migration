"""Admitted Root jobs for complete immutable source points, never GET work.

An explicit source request continues in bounded Root turns. Missing sampled
texts are prepared with byte/time admission, acknowledged by exact ledger
receipts, then a NEW point is captured. No old context is repaired. These are
private artifacts: latest-reader publication/invalidation has its own gates.
"""
import json
from datetime import timedelta

from sqlalchemy import (BigInteger, Boolean, CheckConstraint, Column, DateTime,case,
    Index, Integer, MetaData, String, Table, Text, func, select, text, update)
from sqlalchemy.exc import OperationalError

from app import console_source_completion_builds as builds, console_source_completion_document as document
from app import console_completion_texts as texts, console_completion_windows as windows
from app import console_source_completion_retention as retention
from app import console_source_completion_watch as watch
from app import console_source_completion_reference as reference

VERSION = 1
MAX_CONTROL = 20000
PHASES = {'QUEUED','BUILDING','TEXT_SCAN','TEXT_NORMALIZE','TEXT_RECEIPTS','RESTART','COMPLETE','CANCELLED'}
metadata = MetaData()
jobs = Table('console_source_completion_jobs', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('source_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False), Column('root_generation', String(32), nullable=False),
    Column('state', String(16), nullable=False), Column('phase', String(32), nullable=False),
    Column('request_version', BigInteger, nullable=False), Column('started_version', BigInteger),
    Column('generation', String(32)), Column('last_generation', String(32)),
    Column('last_served', BigInteger, nullable=False), Column('requested_at', DateTime(timezone=True), nullable=False),
    Column('retry_at', DateTime(timezone=True)), Column('failures', Integer, nullable=False), Column('error_code', String(80)),
    Column('max_text_bytes', BigInteger, nullable=False), Column('texts_checked', Boolean, nullable=False),
    Column('scan_seen', BigInteger, nullable=False), Column('scan_at', DateTime(timezone=True)), Column('scan_id', BigInteger),
    Column('pending_json', Text, nullable=False), Column('waiting_json', Text, nullable=False),
    Column('normalize_cursor', Integer, nullable=False), Column('receipt_cursor', Integer, nullable=False),
    CheckConstraint(f'length(pending_json)<={MAX_CONTROL} AND length(waiting_json)<={MAX_CONTROL}', name='ck_source_completion_job_control'),
    Index('ix_source_completion_job_due','tenant_id','root_generation','protocol','state','last_served','source_id','retry_at'))
receipts = Table('console_source_completion_text_receipts', metadata,
    Column('tenant_id',String(64),primary_key=True),Column('batch_id',BigInteger,primary_key=True),
    Column('protocol',Integer,nullable=False),Column('root_generation',String(32),nullable=False),
    Column('applied_version',BigInteger,nullable=False))
# Keep installation/isolated driver fixtures empty and complete. Production
# upgrade still has its own explicit expand-only revision, never a job backfill.
for _table in reference.metadata.tables.values(): _table.to_metadata(metadata)


def _key(current, source):
    return jobs.c.tenant_id == current['tenant_id'], jobs.c.source_id == source


def _row(connection, current, source):
    return connection.execute(select(*(func.substr(column,1,MAX_CONTROL+1).label(column.name)
        if column.name in {'pending_json','waiting_json'} else column for column in jobs.c))
        .where(*_key(current,source))).mappings().first()


def _decode(row, current):
    from app import console_read_models as rm
    try:
        if (not row or row['protocol'] != VERSION or row['root_generation'] != current['generation']
                or row['state'] not in {'WORKING','RELEASING','BLOCKED','IDLE','CANCELLED'} or row['phase'] not in PHASES
                or type(row['source_id']) is not int or not 0 < row['source_id'] < 2**63
                or any(type(row[name]) is not int or not 0 <= row[name] < 2**63
                    for name in ('request_version','last_served','scan_seen','failures'))
                or row['request_version'] < 1 or row['started_version'] is not None and (
                    type(row['started_version']) is not int or not 1 <= row['started_version'] <= row['request_version'])
                or type(row['max_text_bytes']) is not int or not 1 <= row['max_text_bytes'] <= texts.MAX_BYTES
                or type(row['texts_checked']) is not bool):
            raise ValueError('Invalid source completion job identity')
        arrays=[]
        for name in ('pending_json','waiting_json'):
            if not isinstance(row[name],str) or len(row[name]) > MAX_CONTROL: raise ValueError('Oversized source control')
            value=json.loads(row[name])
            if not isinstance(value,list) or len(value) > builds.curve.MAX_POINTS: raise ValueError('Invalid source receipts')
            arrays.append(value)
        pending,waiting=arrays
        if (any(type(identity) is not int or not 0 < identity < 2**63 for identity in pending)
                or len(set(pending)) != len(pending) or any(not isinstance(item,dict) or set(item) != {'id','artifact','after_version'}
                    or type(item['id']) is not int or item['id'] not in pending
                    or type(item['after_version']) is not int or not 0 < item['after_version'] < 2**63
                    or item['artifact'] is not None and not texts._hex(item['artifact']) for item in waiting)
                or [item['id'] for item in waiting] != pending[:len(waiting)]
                or any(type(row[name]) is not int for name in ('normalize_cursor','receipt_cursor'))
                or not 0 <= row['receipt_cursor'] <= len(waiting) == row['normalize_cursor'] <= len(pending)
                or (row['scan_at'] is None) != (row['scan_id'] is None)
                or row['scan_id'] is not None and (type(row['scan_id']) is not int or not 0 < row['scan_id'] < 2**63)):
            raise ValueError('Invalid source completion job cursor')
        for name in ('generation','last_generation'):
            if row[name] is not None and not texts._hex(row[name]): raise ValueError('Invalid source point')
        if (row['phase'] == 'QUEUED' and row['generation'] is not None
                or row['phase'] not in {'QUEUED','COMPLETE','CANCELLED'} and row['generation'] is None
                or row['phase'] == 'CANCELLED' and (row['state'] != 'CANCELLED' or row['generation'] is not None)
                or row['phase'] == 'COMPLETE' and (row['state'] != 'IDLE' or row['generation'] is not None
                    or row['last_generation'] is None)):
            raise ValueError('Invalid source completion phase')
        return dict(row,pending=pending,waiting=waiting)
    except (ValueError,KeyError,TypeError,RecursionError) as error:
        raise rm.ProjectionUnavailable('Trabalho de conclusão incompatível; checkpoint preservado.') from error


def _save(connection,current,job,**values):
    connection.execute(update(jobs).where(*_key(current,job['source_id'])).values(**values))


def _empty():
    return dict(texts_checked=False,scan_seen=0,scan_at=None,scan_id=None,pending_json='[]',waiting_json='[]',
        normalize_cursor=0,receipt_cursor=0)


def _eligible(connection,current):
    from app import console_read_models as rm
    return bool(current['state'] == 'SHADOW' and current['capture_enabled'] and current['baseline_complete']
        and rm.scopes.configuration(connection)['source_ids'] is None)


def _admit(connection,current,source_id):
    from app import console_read_models as rm
    if not _eligible(connection,current) or not rm.scopes.source_allowed(connection,source_id):
        raise rm.ProjectionUnavailable('Trabalho exige baseline/captura e cobertura global preparadas.')
    if (not builds.queue_links.ready(connection,current) or not builds.completion_events.ready(connection,current)
            or not builds.contexts.membership.ready(connection,current)
            or not all(builds.frames.geometry.ready(connection,current,kind) for kind in builds.frames.KINDS)):
        raise rm.ProjectionUnavailable('Prepare cobertura de geometria, pertencimento, fila e eventos antes do trabalho.')
    if connection.scalar(select(rm.ledger.c.entity_id).where(rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == 'sources',rm.ledger.c.entity_id == source_id)) is None:
        raise rm.ProjectionUnavailable('Source sem metadados aplicados.')


def _request(connection,current,source_id,max_text_bytes):
    """Caller already holds admission/Root lock; no nested engine transaction."""
    from app import console_read_models as rm
    _admit(connection,current,source_id)
    previous=_row(connection,current,source_id)
    if previous:
        job=_decode(previous,current)
        if job['request_version'] == windows.MAX_COUNT:raise rm.ProjectionUnavailable('Sequência de trabalho esgotada; checkpoint preservado.')
        _save(connection,current,job,request_version=job['request_version']+1,max_text_bytes=max_text_bytes,
            state='WORKING',phase='QUEUED' if job['state'] in {'IDLE','CANCELLED'} else job['phase'],
            retry_at=None,error_code=None,failures=0,requested_at=rm.now())
    else:
        connection.execute(jobs.insert().values(tenant_id=current['tenant_id'],source_id=source_id,protocol=VERSION,
            root_generation=current['generation'],state='WORKING',phase='QUEUED',request_version=1,started_version=None,
            generation=None,last_generation=None,last_served=0,requested_at=rm.now(),failures=0,
            max_text_bytes=max_text_bytes,**_empty()))


def request(engine,source_id,*,max_text_bytes=texts.DEFAULT_MAX_BYTES):
    """Explicit administration; enqueue only, no body I/O or reader promotion."""
    import time
    from app import console_read_models as rm,console_generation_admin as admin
    rm.generation_context.require_active()
    if type(source_id) is not int or not 0 < source_id < 2**63 or type(max_text_bytes) is not int or not 1 <= max_text_bytes <= texts.MAX_BYTES:
        raise ValueError('Invalid source/text admission')
    with admin.admitted(engine),rm.projection_transaction(engine) as connection:
        if not rm._lock(connection): raise rm.ProjectionUnavailable('Aguarde o checkpoint Root.')
        rm.generation_rebuild.require_idle(connection)
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
        current=rm.state(connection)
        _request(connection,current,source_id,max_text_bytes)
        return status(connection,current,source_id)


def cancel(engine,source_id):
    import time
    from app import console_read_models as rm,console_generation_admin as admin
    rm.generation_context.require_active()
    if type(source_id) is not int or not 0 < source_id < 2**63:raise ValueError('Invalid cancellation source')
    with admin.admitted(engine),rm.projection_transaction(engine) as connection:
        if not rm._lock(connection):raise rm.ProjectionUnavailable('Aguarde o checkpoint Root.')
        rm.generation_rebuild.require_idle(connection)
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
        current=rm.state(connection);row=_row(connection,current,source_id)
        if row is None:
            watch.held(connection,current,source_id,'MANUAL_CANCELLATION')
            return status(connection,current,source_id)
        try:job=_decode(row,current)
        except rm.ProjectionUnavailable:
            # Explicit cancellation can discard known damaged control, but
            # cannot reinterpret a future protocol/namespace/point identity.
            if (row['protocol'] != VERSION or row['root_generation'] != current['generation']
                    or row['source_id'] != source_id or any(row[name] is not None and not texts._hex(row[name])
                        for name in ('generation','last_generation'))):raise
            job=dict(row)
        _abort_generation(connection,current,job)
        if job['generation'] and job['generation'] != job['last_generation']:
            retention.retire(connection,current,job['generation'],source_id)
        _save(connection,current,job,state='CANCELLED',phase='CANCELLED',generation=None,retry_at=None,error_code=None,**_empty())
        watch.held(connection,current,source_id,'MANUAL_CANCELLATION')
        return status(connection,current,source_id)


def _abort_generation(connection,current,job):
    from app import console_read_models as rm
    if not job['generation']:return
    context=builds.contexts._get(connection,current,job['generation'])
    parent=connection.execute(select(builds.jobs.c.protocol,builds.jobs.c.root_generation,
        builds.jobs.c.source_id,builds.jobs.c.state).where(*builds._key(builds.jobs,current,job['generation']))).mappings().first()
    if (not parent or context['source_id'] != job['source_id'] or parent['source_id'] != job['source_id']
            or parent['root_generation'] != current['generation'] or parent['protocol'] not in {1,2,3,4,builds.JOB_VERSION}):
        raise rm.ProjectionUnavailable('Ponto futuro/incompatível preservado; cancelamento recusado.')
    if parent['state'] != 'DONE':builds.abort(connection,current,job['generation'])


def _capturing(connection,current,job):
    return bool(texts._hex(job['generation']) and any(head and head['capturing_generation'] == job['generation']
        for head in (builds.contexts._head(connection,current),builds.frames._head(connection,current))))


def diagnostics(connection,current):
    selected=list(connection.execute(select(jobs.c.source_id,jobs.c.protocol,jobs.c.state,jobs.c.phase,
        jobs.c.retry_at,jobs.c.error_code,jobs.c.generation,jobs.c.last_generation).where(
            jobs.c.tenant_id == current['tenant_id']).order_by(jobs.c.source_id).limit(11)).mappings())
    return dict(readers_enabled=False,automatic_enrollment=False,jobs=[dict(row) for row in selected[:10]],more=len(selected)>10,
        retention=retention.diagnostics(connection,current),subscriptions=watch.diagnostics(connection,current),
        references=reference.diagnostics(connection,current))


def status(connection,current,source_id):
    row=_row(connection,current,source_id)
    if row is None:return dict(source_id=source_id,state='NOT_REQUESTED',readers_enabled=False,subscription=watch.status(connection,current,source_id))
    job=_decode(row,current)
    return dict({name:job[name] for name in ('source_id','state','phase','request_version','started_version','generation',
        'last_generation','retry_at','failures','error_code','max_text_bytes','scan_seen','normalize_cursor','receipt_cursor')},
        selected_missing_texts=len(job['pending']),waiting_receipts=len(job['waiting']),readers_enabled=False,
        subscription=watch.status(connection,current,source_id))


def _next(connection,current):
    if current['state'] != 'SHADOW' or not current['capture_enabled'] or not current['baseline_complete']:return None
    identity=connection.scalar(_next_query(current))
    return identity if identity is not None and _eligible(connection,current) else None


def _next_query(current):
    from app import console_read_models as rm
    return (select(jobs.c.source_id).where(jobs.c.tenant_id == current['tenant_id'],
        jobs.c.root_generation == current['generation'],jobs.c.protocol == VERSION,jobs.c.state.in_(('WORKING','RELEASING')),
        (jobs.c.retry_at.is_(None)) | (jobs.c.retry_at <= rm.now()))
        .order_by(case((jobs.c.state == 'RELEASING',0),else_=1),jobs.c.last_served,jobs.c.source_id).limit(1))


def work_pending(connection,current):
    from app import console_generation_context as context
    if context.slot()!=1:return False  # Candidate history is owned by generation comparison.
    return (_next(connection,current) is not None or retention.next_due(connection,current) is not None
        or watch.next_due(connection,current) is not None or reference.next_due(connection,current) is not None)


def _scan(connection,current,job,limit):
    from app import console_read_models as rm
    parent=builds._get(connection,current,job['generation'])
    total=parent['summary']['batch_stats']['batches'];stride=max(1,(total+119)//120)
    after=(job['scan_at'],job['scan_id']) if job['scan_id'] is not None else None
    page=builds.frames.page(connection,current,job['generation'],builds.curve.KIND,after=after,limit=limit)
    frozen=builds.contexts.lookup(connection,current,job['generation'],builds.curve.KIND,[item['entity_id'] for item in page['items']])
    pending=list(job['pending']);seen=job['scan_seen']
    for item in page['items']:
        identity=item['entity_id'];packet=frozen[identity]
        value=builds.inputs.packet(builds.curve.KIND,packet)
        if value['source_id'] != job['source_id'] or seen >= total:raise rm.ProjectionUnavailable('Ponto de preparação divergiu.')
        if seen%stride == 0 or seen == total-1:
            if packet.get('completion_text_version') not in (None,texts.VERSION):
                raise rm.ProjectionUnavailable('Texto usa protocolo futuro; preparação preservada.')
            if packet.get('completion_text_ref') is None:pending.append(identity)
            else:builds.curve._reference(packet,value,identity)
        seen+=1
    values=dict(scan_seen=seen,pending_json=rm.dumps(pending))
    if page['items']:values.update(scan_at=page['items'][-1]['started_at'],scan_id=page['items'][-1]['entity_id'])
    if page['next_after'] is None:
        if seen != total:raise rm.ProjectionUnavailable('Preparação não alcançou o teto congelado.')
        values.update(texts_checked=True,phase='TEXT_NORMALIZE' if pending else 'BUILDING')
    _save(connection,current,job,**values)
    return max(1,len(page['items']))


def _normalize(connection,current,job):
    from app import console_read_models as rm
    if job['normalize_cursor'] == len(job['pending']):
        _save(connection,current,job,phase='TEXT_RECEIPTS');return 1
    identity=job['pending'][job['normalize_cursor']]
    previous=connection.execute(select(receipts).where(receipts.c.tenant_id == current['tenant_id'],receipts.c.batch_id == identity)).mappings().first()
    if previous and (previous['protocol'] != VERSION or previous['root_generation'] != current['generation']
            or type(previous['applied_version']) is not int or not 0 <= previous['applied_version'] <= current['version']+1):
        raise rm.ProjectionUnavailable('Recibo futuro/incompatível preservado.')
    if connection.dialect.name == 'postgresql' and not connection.scalar(
            text('SELECT pg_try_advisory_xact_lock(:key)'),dict(key=texts.LOCK_ID)):
        _save(connection,current,job,retry_at=rm.now()+timedelta(seconds=1));return 1
    def check():builds.frames._check(connection,current)
    check();before=texts.stamp(connection,identity)
    artifact=None
    if before is not None and before['source_id'] == job['source_id']:
        result=texts._normalize(connection,identity,job['max_text_bytes'],check)
        if result['state'] != 'NORMALIZED':raise _AdmissionRequired()
        artifact=result['artifact_id']
    # Existing canonical artifacts also need an applied metadata receipt.
    # Deletes/moves are refreshed too, never normalized as another source.
    at=rm.now()
    if previous is None:
        connection.execute(receipts.insert().values(tenant_id=current['tenant_id'],batch_id=identity,
            protocol=VERSION,root_generation=current['generation'],applied_version=0))
    rm._upsert(connection,rm.changes,dict(tenant_id=current['capture_tenant_id'],entity_type=builds.curve.KIND,
        entity_id=identity,bootstrap=False,queued_at=at,changed_at=at),
        ('tenant_id','entity_type','entity_id'),('changed_at',))
    waiting=[*job['waiting'],dict(id=identity,artifact=artifact,after_version=current['version']+1)]
    _save(connection,current,job,waiting_json=rm.dumps(waiting),normalize_cursor=job['normalize_cursor']+1)
    check();return 1


def _receipts(connection,current,job,limit):
    from app import console_read_models as rm
    selected=job['waiting'][job['receipt_cursor']:job['receipt_cursor']+limit]
    found={row['batch_id']:row for row in connection.execute(select(receipts).where(receipts.c.tenant_id == current['tenant_id'],
        receipts.c.batch_id.in_([item['id'] for item in selected]))).mappings()} if selected else {}
    cursor=job['receipt_cursor']
    for item in selected:
        row=found.get(item['id'])
        if (row is None or row['protocol'] != VERSION or row['root_generation'] != current['generation']
                or type(row['applied_version']) is not int or not 0 <= row['applied_version'] <= current['version']+1):
            raise rm.ProjectionUnavailable('Recibo aplicado ausente/futuro; não será inventado.')
        # Single Root commit order, not original Event IDs or inbox emptiness.
        # A later application can legitimately carry a newer pending epoch.
        ack=row['applied_version'] > item['after_version']
        if not ack:break
        cursor+=1
    done=cursor == len(job['waiting'])
    _save(connection,current,job,receipt_cursor=cursor,phase='RESTART' if done else 'TEXT_RECEIPTS',
        retry_at=None if done or cursor>job['receipt_cursor'] else rm.now()+timedelta(seconds=1))
    return max(1,len(selected))


def record_applied(connection,current,changes):
    """Only requested IDs; same Root transaction as replacement/deletion."""
    selected=[identity for kind,identity in changes if kind == builds.curve.KIND]
    if selected:
        connection.execute(update(receipts).where(receipts.c.tenant_id == current['tenant_id'],
            receipts.c.batch_id.in_(selected),receipts.c.protocol == VERSION,receipts.c.root_generation == current['generation'],
            receipts.c.applied_version >= 0,receipts.c.applied_version <= current['version']+1)
            .values(applied_version=current['version']+1))


class _AdmissionRequired(Exception):pass


def advance(connection,current,*,limit=100):
    """One paid page; known auxiliary faults preserve other Root families."""
    from app import console_read_models as rm
    if rm.generation_context.slot()!=1:return 0
    builds.frames._check(connection,current,limit)
    identity=_next(connection,current)
    original=_row(connection,current,identity) if identity is not None else None
    cleanup=retention.next_due(connection,current)
    subscription=watch.next_due(connection,current)
    original_reference=reference.next_due(connection,current)
    peers=[row for row in (original,cleanup,subscription[1] if subscription else None) if row is not None]
    if original_reference and (not peers or type(original_reference['last_served']) is int and all(
            type(row['last_served']) is int and original_reference['last_served'] <= row['last_served'] for row in peers)):
        return reference.advance(connection,current,limit=limit)
    if subscription and (identity is None or type(original['last_served']) is int
            and type(subscription[1]['last_served']) is int and subscription[1]['last_served'] <= original['last_served']) and (
                cleanup is None or type(cleanup['last_served']) is int and type(subscription[1]['last_served']) is int
                and subscription[1]['last_served'] <= cleanup['last_served']):
        return watch.advance(connection,current,limit=limit)
    # Malformed known metadata is quarantined by its own paid unit, never
    # allowed to fail comparison here and roll back unrelated Root work.
    if cleanup and (identity is None or type(cleanup['last_served']) is not int
            or type(original['last_served']) is int and cleanup['last_served'] <= original['last_served']):
        return retention.advance(connection,current,limit=limit)
    if identity is None:return 0
    try:
        with connection.begin_nested():
            if original['state'] == 'RELEASING':
                _abort_generation(connection,current,original)
                builds.frames._check(connection,current,limit)
                _save(connection,current,original,state='BLOCKED',retry_at=None,last_served=current['version']+1)
                watch.held(connection,current,identity,'DRIVER_REQUIRES_ACTION')
                return 1
            job=_decode(original,current)
            used=_advance(connection,current,job,limit)
            builds.frames._check(connection,current,limit)
            _save(connection,current,job,last_served=current['version']+1,failures=0,error_code=None)
            return used
    except (rm.ProjectionUnavailable,ValueError,KeyError,TypeError,OverflowError,RecursionError,OperationalError,_AdmissionRequired) as error:
        if isinstance(error,OperationalError) and error.connection_invalidated:raise
        if original['state'] == 'RELEASING':
            _save(connection,current,original,state='BLOCKED',error_code='RELEASE_INCOMPATIBLE',retry_at=None)
            watch.held(connection,current,identity,'DRIVER_REQUIRES_ACTION')
            return 1
        # Unknown protocols are never selected. Known damaged controls retain
        # their payload, but enter quarantine instead of repeatedly spinning.
        try:job=_decode(original,current)
        except rm.ProjectionUnavailable:
            connection.execute(update(jobs).where(*_key(current,identity),jobs.c.protocol == VERSION,
                jobs.c.root_generation == current['generation']).values(
                    state='RELEASING' if _capturing(connection,current,original) else 'BLOCKED',
                    retry_at=None,error_code='CONTROL_INCOMPATIBLE'))
            watch.held(connection,current,identity,'DRIVER_REQUIRES_ACTION')
            return 1  # Preserve the corrupt/future payload, but do not spin.
        failures=job['failures']+1
        blocked=failures>=3 or isinstance(error,_AdmissionRequired)
        if blocked: watch.held(connection,current,job['source_id'],'DRIVER_REQUIRES_ACTION')
        _save(connection,current,job,failures=failures,state=('RELEASING' if _capturing(connection,current,job) else 'BLOCKED') if blocked else 'WORKING',
            retry_at=None if failures>=3 or isinstance(error,_AdmissionRequired) else rm.now()+timedelta(seconds=30),
            error_code='TEXT_ADMISSION_REQUIRED' if isinstance(error,_AdmissionRequired) else 'INPUT_OR_BUDGET_UNAVAILABLE',
            last_served=current['version']+1)
        return 1


def _advance(connection,current,job,limit):
    from app import console_read_models as rm
    generation=job['generation']
    if job['phase'] == 'QUEUED':
        if not watch.before_begin(connection,current,job): return 1
        if any(head and head['capturing_generation'] for head in (
                builds.contexts._head(connection,current),builds.frames._head(connection,current))):
            _save(connection,current,job,retry_at=rm.now()+timedelta(seconds=1));return 1
        point=builds.begin(connection,current,job['source_id'])
        watch.bind(connection,current,job['source_id'],point['generation'])
        _save(connection,current,job,phase='BUILDING',generation=point['generation'],
            started_version=job['request_version'],retry_at=None,**_empty());return 1
    parent=builds._get(connection,current,generation)
    if parent['source_id'] != job['source_id']:raise ValueError('Job has another source context')
    if parent['state'] == 'ABORTED':
        retention.retire(connection,current,generation,job['source_id'])
        _save(connection,current,job,generation=None,phase='QUEUED',retry_at=None,**_empty());return 1
    if job['phase'] == 'BUILDING':
        if parent['phase'] == 'AUTOSCALE_CURVE' and not job['texts_checked']:
            _save(connection,current,job,phase='TEXT_SCAN');return 1
        if parent['state'] == 'DONE':
            complete_document=document.result(connection,current,generation)
            watch.finished(connection,current,job['source_id'],generation,available=complete_document['statistics']['available'])
            from app import console_source_completion_publication as publication
            publication.publish(connection,current,complete_document)
            queued=job['request_version'] != job['started_version']
            if (job['last_generation'] and job['last_generation'] != generation
                    and not watch.protects_last(connection,current,job['source_id'],job['last_generation'])):
                retention.retire(connection,current,job['last_generation'],job['source_id'])
            _save(connection,current,job,last_generation=generation,generation=None,
                phase='QUEUED' if queued else 'COMPLETE',state='WORKING' if queued else 'IDLE',retry_at=None,**_empty())
            return 1
        return max(1,builds.advance(connection,current,generation,limit=limit))
    if parent['state'] != 'BUILDING' or parent['phase'] != 'AUTOSCALE_CURVE':raise ValueError('Invalid text preparation parent')
    if job['phase'] == 'TEXT_SCAN':return _scan(connection,current,job,limit)
    if job['phase'] == 'TEXT_NORMALIZE':return _normalize(connection,current,job)
    if job['phase'] == 'TEXT_RECEIPTS':return _receipts(connection,current,job,limit)
    if job['phase'] == 'RESTART':
        builds.abort(connection,current,generation)
        retention.retire(connection,current,generation,job['source_id'])
        _save(connection,current,job,generation=None,phase='QUEUED',retry_at=None,**_empty());return 1
    raise ValueError('Invalid source completion job phase')
