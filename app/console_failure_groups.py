"""Root-owned, restartable groups over a pinned sample of complete evidence.

The sample has its own point/version: it is NOT a license to combine old groups
with a newer report header. The full report publisher must bind that point.
Nothing here is invoked by a public reader or registers the report family.
"""

from datetime import timedelta
import hashlib
import json
import time
import uuid

from sqlalchemy import (BigInteger, Boolean, CheckConstraint, Column, DateTime,
    Index, Integer, MetaData, String, Table, Text, delete, func, select, text, update)

from app import console_failure_artifacts as source
from app.console_read_facts import timestamp

VERSION = 1
SAMPLE_SIZE = 1000
MAX_MANIFEST = 262144
PAGE_SIZE = 10
metadata = MetaData()
bootstrap = Table('console_failure_group_bootstrap', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('protocol', Integer, nullable=False),
    Column('tracking', String(32), nullable=False), Column('cursor_id', BigInteger, nullable=False),
    Column('done', Boolean, nullable=False), Column('failures', Integer, nullable=False, server_default=text('0')),
    Column('retry_at', DateTime(timezone=True)), Column('error_code', String(80)))
jobs = Table('console_failure_group_jobs', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('wave_id', BigInteger, primary_key=True),
    Column('requested_version', BigInteger, nullable=False), Column('processing_version', BigInteger, nullable=False),
    Column('generation', String(32)), Column('manifest_json', Text),
    Column('manifest_hash', String(64)),
    Column('cursor_id', Integer, nullable=False), Column('source_id', BigInteger),
    Column('source_version', BigInteger), Column('sampled_at', DateTime(timezone=True)),
    Column('last_served_version', BigInteger, nullable=False), Column('queued_at', DateTime(timezone=True), nullable=False),
    Column('failures', Integer, nullable=False), Column('retry_at', DateTime(timezone=True)),
    Column('error_code', String(80)), Column('blocked_item_id', BigInteger),
    CheckConstraint(f'manifest_json IS NULL OR length(manifest_json)<={MAX_MANIFEST}', name='ck_console_failure_manifest'),
    Index('ix_console_failure_group_due', 'tenant_id', 'retry_at', 'last_served_version', 'queued_at', 'wave_id'))
groups = Table('console_failure_groups', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('signature', String(64), primary_key=True), Column('first_id', BigInteger, nullable=False),
    Column('artifact_id', String(32), nullable=False), Column('objects', Integer, nullable=False),
    Column('sample_json', String(128), nullable=False),
    Index('ix_console_failure_group_page', 'tenant_id', 'generation', 'first_id', 'signature'))
heads = Table('console_failure_group_heads', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('wave_id', BigInteger, primary_key=True),
    Column('generation', String(32), nullable=False), Column('root_generation', String(32), nullable=False),
    Column('protocol', Integer, nullable=False), Column('source_id', BigInteger, nullable=False),
    Column('source_version', BigInteger, nullable=False), Column('request_version', BigInteger, nullable=False),
    Column('sample_size', Integer, nullable=False), Column('group_count', Integer, nullable=False),
    Column('sampled_at', DateTime(timezone=True), nullable=False), Column('published_at', DateTime(timezone=True), nullable=False))
retired = Table('console_failure_group_retired', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True))


def _key(table, current, wave):
    return table.c.tenant_id == current['tenant_id'], table.c.wave_id == wave


def _owned(connection, current):
    from app import console_read_models as rm
    actual = rm.state(connection)
    if (actual['tenant_id'], actual['generation']) != (current['tenant_id'], current['generation']):
        raise ValueError('Failure groups belong to another Root namespace')


def _eligible(connection, current):
    from app import console_read_models as rm
    _owned(connection, current)
    intent = rm.report_vectors.head(connection, current['tenant_id'])
    return bool(intent and intent['enabled'] and current['state'] == 'SHADOW'
        and current['capture_enabled'] and current['baseline_complete']
        and rm.facts.ready(connection, current['tenant_id']) and source.ready(connection))


def _seed(connection, current):
    return connection.execute(select(bootstrap).where(bootstrap.c.tenant_id == current['tenant_id'])).mappings().first()


def reenroll(connection, current):
    """An explicit re-enable must cover changes ignored while intent was OFF."""
    connection.execute(update(bootstrap).where(bootstrap.c.tenant_id == current['tenant_id'],
        bootstrap.c.protocol == VERSION).values(cursor_id=0, done=False, failures=0, retry_at=None, error_code=None))


def request(connection, current, wave, at):
    if type(wave) is not int or not 0 < wave < 2**63:
        raise ValueError('Invalid failure-group wave')
    if connection.dialect.name == 'postgresql':
        from sqlalchemy.dialects.postgresql import insert
    else:
        from sqlalchemy.dialects.sqlite import insert
    statement = insert(jobs).values(tenant_id=current['tenant_id'], wave_id=wave,
        requested_version=1, processing_version=0, generation=None, manifest_json=None,
        cursor_id=0, last_served_version=0, queued_at=at, failures=0)
    connection.execute(statement.on_conflict_do_update(index_elements=['tenant_id', 'wave_id'],
        set_=dict(requested_version=jobs.c.requested_version+1)))


def observe(connection, current, changes, previous, at):
    """Even a numeric-equal FAILED payload may have different error Texts."""
    from app import console_report_vectors
    intent = console_report_vectors.head(connection, current['tenant_id'])
    if not intent or not intent['enabled']:
        return
    waves = set()
    for (kind, identity), payload in changes.items():
        old = json.loads(previous[(kind, identity)]) if previous.get((kind, identity)) else None
        if kind == 'transfer_queue_items':
            if old and payload and all(old.get(name) == payload.get(name)
                    for name in ('s', 'w', 't', 'failure_revision')):
                continue
            for value in (old, payload):
                if value and value.get('t') == 'FAILED' and value.get('w'):
                    waves.add(value['w'])
        elif kind == 'waves':
            if not old or not payload or old.get('s') != payload.get('s'):
                waves.add(identity)
    for wave in sorted(waves):
        request(connection, current, wave, at)


def _next(connection, current, at):
    # Two indexed ranges avoid scanning all future retry rows before finding
    # a ready job. Alternation prevents permanently starving repaired inputs.
    for retry in (bool(int(current['version'])//32 % 2), not bool(int(current['version'])//32 % 2)):
        query = select(jobs.c.wave_id).where(jobs.c.tenant_id == current['tenant_id'])
        query = (query.where(jobs.c.retry_at <= at).order_by(jobs.c.retry_at, jobs.c.last_served_version,
            jobs.c.queued_at, jobs.c.wave_id) if retry else query.where(jobs.c.retry_at.is_(None))
            .order_by(jobs.c.last_served_version, jobs.c.queued_at, jobs.c.wave_id))
        identity = connection.scalar(query.limit(1))
        if identity is not None:
            columns = [func.substr(column, 1, MAX_MANIFEST+1).label(column.name)
                if column.name == 'manifest_json' else column for column in jobs.c]
            return connection.execute(select(*columns).where(*_key(jobs, current, identity))
                .with_for_update()).mappings().one()
    return None


def work_pending(connection, current, at):
    from app import console_read_models as rm
    if not _eligible(connection, current):
        return False
    seed = _seed(connection, current)
    if seed and seed['protocol'] != VERSION:
        return False
    if seed and seed['retry_at'] and timestamp(seed['retry_at']) > timestamp(at):
        return False
    if seed is None or not seed['done'] or seed['tracking'] != connection.scalar(
            select(source.control.c.tracking).where(source.control.c.id == 1)):
        return True
    return (rm.wave_report_frames.reenrollment_pending(connection, current)
        or _next(connection, current, at) is not None or connection.scalar(select(retired.c.generation)
        .where(retired.c.tenant_id == current['tenant_id']).limit(1)) is not None)


def pending(connection, current):
    """Readiness includes failed/backed-off work, not just runnable work."""
    from app import console_read_models as rm
    intent = rm.report_vectors.head(connection, current['tenant_id'])
    if not intent or not intent['enabled']:
        return False
    if not source.ready(connection):
        return True
    seed = _seed(connection, current)
    tracking = connection.scalar(select(source.control.c.tracking).where(source.control.c.id == 1))
    return bool(seed is None or seed['protocol'] != VERSION or not seed['done'] or seed['tracking'] != tracking
        or rm.wave_report_frames.reenrollment_pending(connection, current)
        or connection.scalar(select(jobs.c.wave_id).where(jobs.c.tenant_id == current['tenant_id']).limit(1)) is not None)


def _sample(connection, current, wave):
    from app import main, console_read_models as rm
    fact, queue = rm.facts.facts, main.TransferQueueItem.__table__
    identities = list(connection.scalars(select(fact.c.entity_id).where(fact.c.tenant_id == current['tenant_id'],
        fact.c.entity_type == 'transfer_queue_items', fact.c.wave_id == wave, fact.c.state == 'FAILED')
        .order_by(fact.c.entity_id.desc()).limit(SAMPLE_SIZE)))
    live = list(connection.scalars(select(queue.c.id).where(queue.c.wave_id == wave, queue.c.state == 'FAILED')
        .order_by(queue.c.id.desc()).limit(SAMPLE_SIZE)))
    if identities != live:
        raise rm.ProjectionUnavailable('Amostra aguarda aplicação dos eventos de falha.')
    return identities


def _pending(connection, current, identities):
    from app import console_read_models as rm
    # Point probes only. Traffic in other waves/sources cannot stop this job.
    for start in range(0, len(identities), 250):
        if connection.scalar(select(rm.changes.c.entity_id).where(
                rm.changes.c.tenant_id.in_(_input_tenants(current)),
                rm.changes.c.entity_type == 'transfer_queue_items',
                rm.changes.c.entity_id.in_(identities[start:start+250])).limit(1)) is not None:
            return True
    return False


def _input_tenants(current):
    # This is a consistency probe, not candidate consumption. Before mirroring,
    # an error-only change may exist ONLY in the stable canonical inbox.
    return tuple(dict.fromkeys((current.get('capture_tenant_id') or current['tenant_id'], current['tenant_id'])))


def _freeze(connection, current, job, at, check):
    from app import main, console_read_models as rm
    wave = job['wave_id']
    owner = connection.scalar(select(main.Wave.source_id).where(main.Wave.id == wave))
    if owner is None or not rm.scopes.source_allowed(connection, owner):
        # Only discard this namespace's derived data. No original deletion.
        return 'DELETED', None
    if not rm.scopes.covers_reader(connection, 'wave', wave):
        raise rm.ProjectionUnavailable('Wave fora da cobertura física do Root.')
    fact = rm.facts.facts
    applied_owner = connection.scalar(select(fact.c.source_id).where(fact.c.tenant_id == current['tenant_id'],
        fact.c.entity_type == 'waves', fact.c.entity_id == wave))
    if applied_owner != owner or connection.scalar(select(rm.changes.c.entity_id).where(
            rm.changes.c.tenant_id.in_(_input_tenants(current)),
            rm.changes.c.entity_type == 'waves', rm.changes.c.entity_id == wave).limit(1)) is not None:
        raise rm.ProjectionUnavailable('Pertencimento da wave aguarda aplicação no Root.')
    identities = _sample(connection, current, wave)
    if _pending(connection, current, identities):
        raise rm.ProjectionUnavailable('Eventos da amostra de falhas ainda pendentes.')
    queue = main.TransferQueueItem.__table__
    # Fixed maximum 1,000 metadata records; no preview/provider body is selected.
    rows = list(connection.execute(select(queue.c.id, queue.c.source_id,
        source.epochs.c.revision, source.heads.c.artifact_id, source.documents.c.signature,
        func.substr(source.documents.c.stamp_json, 1, 1025), source.documents.c.protocol,
        source.documents.c.chars, source.documents.c.parts, source.documents.c.checksum, source.documents.c.preview_checksum)
        .select_from(queue.outerjoin(source.epochs, source.epochs.c.item_id == queue.c.id)
            .outerjoin(source.heads, source.heads.c.item_id == queue.c.id)
            .outerjoin(source.documents, source.documents.c.artifact_id == source.heads.c.artifact_id))
        .where(queue.c.id.in_(identities)).order_by(queue.c.id.desc()))) if identities else []
    check()
    tracking = connection.scalar(select(source.control.c.tracking).where(source.control.c.id == 1))
    manifest, missing = [], []
    for identity, source_id, revision, artifact, signature, raw_stamp, protocol, chars, parts, checksum, preview_checksum in rows:
        check()
        if source_id != owner:
            raise rm.ProjectionUnavailable('Item FAILED possui pertencimento divergente da wave.')
        expected = dict(v=source.VERSION, item_id=identity, source_id=source_id,
            wave_id=wave, tracking=tracking, revision=revision or source.ZERO)
        try:
            valid = (source_id == owner and protocol == source.VERSION and source._hex(artifact)
                and source._hex(signature, 64) and isinstance(raw_stamp, str) and len(raw_stamp) <= 1024
                and type(chars) is int and chars > 0 and type(parts) is int
                and parts == (chars+source.PART_CHARS-1)//source.PART_CHARS
                and source._hex(checksum, 64) and source._hex(preview_checksum, 64)
                and json.loads(raw_stamp) == expected)
        except (ValueError, TypeError, RecursionError):
            valid = False
        if not valid:
            missing.append(identity)
        else:
            manifest.append([identity, artifact, signature])
    if len(rows) != len(identities) or _sample(connection, current, wave) != identities or _pending(connection, current, identities):
        raise rm.ProjectionUnavailable('Amostra mudou antes do congelamento.')
    if missing:
        return 'CAPTURE', missing
    raw = rm.dumps(manifest)
    if len(raw) > MAX_MANIFEST:
        raise rm.ProjectionUnavailable('Manifesto da amostra excede o contrato.')
    job.update(generation=uuid.uuid4().hex, manifest_json=raw,
        manifest_hash=hashlib.sha256(raw.encode('ascii')).hexdigest(), cursor_id=0, source_id=owner,
        source_version=int(current['version'])+1, sampled_at=at, processing_version=job['requested_version'])
    rm.wave_report_frames.capture(connection, current, job)
    check()
    if _pending(connection, current, identities):
        raise rm.ProjectionUnavailable('Amostra mudou durante o congelamento do relatório.')
    return 'FROZEN', None


def _manifest(raw, expected_hash=None):
    if not isinstance(raw, str) or len(raw) > MAX_MANIFEST:
        raise ValueError('Invalid failure manifest size')
    if expected_hash is not None and (not raw.isascii() or not source._hex(expected_hash, 64)
            or hashlib.sha256(raw.encode('ascii')).hexdigest() != expected_hash):
        raise ValueError('Failure manifest checksum changed')
    value = json.loads(raw)
    if (not isinstance(value, list) or len(value) > SAMPLE_SIZE or any(not isinstance(row, list) or len(row) != 3
            or type(row[0]) is not int or not 0 < row[0] < 2**63 or not source._hex(row[1])
            or not source._hex(row[2], 64) for row in value)
            or any(left[0] <= right[0] for left, right in zip(value, value[1:]))):
        raise ValueError('Invalid failure manifest')
    return value


def _add(connection, current, job, item):
    from app import console_read_models as rm
    identity, artifact, signature = item
    key = (groups.c.tenant_id == current['tenant_id'], groups.c.generation == job['generation'],
        groups.c.signature == signature)
    existing = connection.execute(select(groups.c.objects, groups.c.sample_json).where(*key)).first()
    if existing is None:
        connection.execute(groups.insert().values(tenant_id=current['tenant_id'], generation=job['generation'],
            signature=signature, first_id=identity, artifact_id=artifact, objects=1, sample_json=rm.dumps([identity])))
    else:
        sample = json.loads(existing.sample_json)
        if len(sample) < 5:
            sample.append(identity)
        connection.execute(update(groups).where(*key).values(objects=existing.objects+1, sample_json=rm.dumps(sample)))


def _retire(connection, current, generation):
    from app import console_read_models as rm
    if generation and not rm.wave_report_frames.referenced(connection, current, generation):
        rm._upsert(connection, retired, dict(tenant_id=current['tenant_id'], generation=generation),
            ('tenant_id', 'generation'), ('generation',))


def _publish(connection, current, job, manifest, at):
    from app import console_read_models as rm
    # A frozen point remains valid when newer failures arrive: those requests
    # are processed next, not used to restart an already pinned generation.
    count, objects = connection.execute(select(func.count(), func.coalesce(func.sum(groups.c.objects), 0)).where(
        groups.c.tenant_id == current['tenant_id'], groups.c.generation == job['generation'])).one()
    if objects != len(manifest) or count != len({row[2] for row in manifest}):
        raise rm.ProjectionUnavailable('Cobertura dos grupos diverge da amostra congelada.')
    old = connection.scalar(select(heads.c.generation).where(*_key(heads, current, job['wave_id'])))
    value = dict(tenant_id=current['tenant_id'], wave_id=job['wave_id'], generation=job['generation'],
        root_generation=current['generation'], protocol=VERSION, source_id=job['source_id'],
        source_version=job['source_version'], request_version=job['processing_version'],
        sample_size=len(manifest), group_count=count, sampled_at=job['sampled_at'], published_at=at)
    rm._upsert(connection, heads, value, ('tenant_id', 'wave_id'),
        tuple(name for name in value if name not in ('tenant_id', 'wave_id')))
    rm.wave_report_frames.complete(connection, current, job)
    _retire(connection, current, old)
    if job['requested_version'] == job['processing_version']:
        connection.execute(delete(jobs).where(*_key(jobs, current, job['wave_id'])))
    else:
        job.update(generation=None, manifest_json=None, cursor_id=0, failures=0, retry_at=None, error_code=None)
        _save(connection, current, job)


def _save(connection, current, job):
    connection.execute(update(jobs).where(*_key(jobs, current, job['wave_id'])).values(
        **{name: job[name] for name in job if name not in ('tenant_id', 'wave_id', 'requested_version')}))


def _gc(connection, current, limit):
    generation = connection.scalar(select(retired.c.generation).where(retired.c.tenant_id == current['tenant_id'])
        .order_by(retired.c.generation).limit(1))
    if generation is None:
        return 0
    signatures = list(connection.scalars(select(groups.c.signature).where(groups.c.tenant_id == current['tenant_id'],
        groups.c.generation == generation).order_by(groups.c.signature).limit(limit)))
    if signatures:
        connection.execute(delete(groups).where(groups.c.tenant_id == current['tenant_id'],
            groups.c.generation == generation, groups.c.signature.in_(signatures)))
    if len(signatures) < limit:
        from app import console_read_models as rm
        rm.wave_report_frames.discard_generation(connection, current, generation)
        connection.execute(delete(retired).where(retired.c.tenant_id == current['tenant_id'], retired.c.generation == generation))
    return max(1, len(signatures))


def _capture(connection, current, job, identities, at, limit, check, deadline):
    """One bounded metadata selection can prepare multiple admitted items.

    Each canonical item has its own savepoint: a later large/busy item must
    not discard complete earlier captures and repeat them forever.
    """
    from app import console_read_models as rm
    used = 0
    for identity in identities[:limit]:
        if used and time.monotonic() >= deadline:
            break
        error_code = None
        try:
            with connection.begin_nested():
                check()
                if rm.generation_context.slot() != 1:
                    raise rm.ProjectionUnavailable('Candidata aguarda evidência canônica da geração ativa.')
                result = source.capture_small(connection, identity)
                if result['state'] != 'NORMALIZED':
                    error_code = result['state']
                    raise rm.ProjectionUnavailable('Normalização requer admissão explícita ou normalizador disponível.')
        except Exception as error:
            job.update(blocked_item_id=identity, failures=min(job['failures']+1, 2**31-1),
                error_code=error_code or type(error).__name__[:80], retry_at=at+timedelta(seconds=15),
                last_served_version=int(current['version'])+1)
            _save(connection, current, job)
            return used+1
        used += 1
    job.update(blocked_item_id=None, failures=0, retry_at=None, error_code=None,
        last_served_version=int(current['version'])+1)
    _save(connection, current, job)
    return max(1, used)


def _discard_obsolete_point(connection, current, job):
    """Ownership/deletion cannot make a frozen job block its successor forever."""
    from app import main, console_read_models as rm
    if type(job['source_id']) is not int or job['source_id'] < 1:
        raise ValueError('Invalid frozen failure owner')
    owner = connection.scalar(select(main.Wave.source_id).where(main.Wave.id == job['wave_id']))
    allowed = owner is not None and rm.scopes.source_allowed(connection, owner)
    if owner == job['source_id'] and allowed:
        return False
    old = connection.scalar(select(heads.c.generation).where(*_key(heads, current, job['wave_id'])))
    rm.wave_report_frames.discard_wave(connection, current, job['wave_id'])
    _retire(connection, current, old)
    _retire(connection, current, job['generation'])
    connection.execute(delete(heads).where(*_key(heads, current, job['wave_id'])))
    if allowed:
        job.update(generation=None, manifest_json=None, manifest_hash=None, cursor_id=0,
            source_id=None, source_version=None, sampled_at=None, processing_version=0,
            failures=0, retry_at=None, error_code=None, blocked_item_id=None,
            last_served_version=int(current['version'])+1)
        _save(connection, current, job)
    else:
        connection.execute(delete(jobs).where(*_key(jobs, current, job['wave_id'])))
    return True


def advance(connection, current, at, limit, *, deadline):
    from app import console_read_models as rm
    if type(limit) is not int or not 0 <= limit <= 512:
        raise ValueError('Invalid failure-group budget')
    if not limit or time.monotonic() >= deadline or not _eligible(connection, current):
        return 0
    inherited = connection.info.get('console_projection_budget')
    if not inherited or inherited[0] is not connection.get_transaction() or deadline > inherited[1]:
        raise RuntimeError('Failure groups require the admitted Root transaction/deadline')
    def check():
        if time.monotonic() >= deadline:
            raise rm.ProjectionUnavailable('Orçamento do agrupamento encerrado; última publicação preservada.')
    seed = _seed(connection, current)
    tracking = connection.scalar(select(source.control.c.tracking).where(source.control.c.id == 1))
    if seed and seed['protocol'] != VERSION:
        return 0
    if seed and seed['retry_at'] and timestamp(seed['retry_at']) > timestamp(at):
        return 0
    if seed is None or seed['tracking'] != tracking:
        rm._upsert(connection, bootstrap, dict(tenant_id=current['tenant_id'], protocol=VERSION,
            tracking=tracking, cursor_id=0, done=False, failures=0, retry_at=None, error_code=None), ('tenant_id',),
            ('protocol', 'tracking', 'cursor_id', 'done', 'failures', 'retry_at', 'error_code'))
        return 1
    if rm.wave_report_frames.advance_reenrollment(connection, current, seed):
        return 1
    # Alternate enrollment/jobs, and periodically reclaim derived generations.
    if int(current['version']) % 8 == 6:
        used = _gc(connection, current, limit)
        if used:
            return used
    job = _next(connection, current, at)
    if not seed['done'] and (job is None or int(current['version']) % 2 == 0):
        fact = rm.facts.facts
        cap, identities = min(limit, 50), set()
        # At most three indexed pages, then a bounded merge. Old heads/jobs
        # include waves deleted while intent was OFF; current facts alone
        # would never enqueue their tombstones after re-enable.
        for table, identity, extra in ((fact, fact.c.entity_id, (fact.c.entity_type == 'waves',)),
                (heads, heads.c.wave_id, ()), (jobs, jobs.c.wave_id, ())):
            identities.update(connection.scalars(select(identity).where(table.c.tenant_id == current['tenant_id'],
                identity > seed['cursor_id'], *extra).order_by(identity).limit(cap)))
        waves = sorted(identities)[:cap]
        done = []
        for wave in waves:
            if time.monotonic() >= deadline:
                break
            request(connection, current, wave, at); done.append(wave)
        connection.execute(update(bootstrap).where(bootstrap.c.tenant_id == current['tenant_id']).values(
            cursor_id=done[-1] if done else seed['cursor_id'], done=len(done) == len(waves) and len(waves) < cap))
        return max(1, len(done))
    if job is None:
        return _gc(connection, current, limit)
    job = dict(job)
    try:
        with connection.begin_nested():
            if job['manifest_json'] is None:
                state, missing = _freeze(connection, current, job, at, check)
                if state == 'DELETED':
                    old = connection.scalar(select(heads.c.generation).where(*_key(heads, current, job['wave_id'])))
                    rm.wave_report_frames.discard_wave(connection, current, job['wave_id'])
                    _retire(connection, current, old)
                    connection.execute(delete(heads).where(*_key(heads, current, job['wave_id'])))
                    connection.execute(delete(jobs).where(*_key(jobs, current, job['wave_id'])))
                    return 1
                if state == 'CAPTURE':
                    return _capture(connection, current, job, missing, at, limit, check, deadline)
                job['blocked_item_id'] = None
                job.update(last_served_version=int(current['version'])+1, failures=0, retry_at=None, error_code=None)
                _save(connection, current, job)
                return 1
            if _discard_obsolete_point(connection, current, job):
                return 1
            if not source._hex(job['manifest_hash'], 64):
                raise ValueError('Missing failure manifest checksum')
            manifest = _manifest(job['manifest_json'], job['manifest_hash'])
            if type(job['cursor_id']) is not int or not 0 <= job['cursor_id'] <= len(manifest):
                raise ValueError('Invalid failure group cursor')
            used = 0
            while job['cursor_id'] < len(manifest) and used < limit:
                check(); _add(connection, current, job, manifest[job['cursor_id']])
                job['cursor_id'] += 1; used += 1
            check()
            job.update(last_served_version=int(current['version'])+1, failures=0, retry_at=None, error_code=None)
            if job['cursor_id'] == len(manifest):
                _publish(connection, current, job, manifest, at)
            else:
                _save(connection, current, job)
            return max(1, used)
    except Exception as error:
        connection.execute(update(jobs).where(*_key(jobs, current, job['wave_id'])).values(
            failures=min(job['failures']+1, 2**31-1), error_code=type(error).__name__[:80],
            retry_at=at+timedelta(seconds=15), last_served_version=int(current['version'])+1,
            blocked_item_id=job.get('blocked_item_id')))
        return 1


def guarded_advance(connection, current, at, limit, *, deadline):
    """A private group/GC journal must not roll back unrelated applied work."""
    if type(limit) is not int or not 0 <= limit <= 512:
        raise ValueError('Invalid failure-group budget')
    try:
        with connection.begin_nested():
            used = advance(connection, current, at, limit, deadline=deadline)
    except Exception as error:
        seed = _seed(connection, current)
        if seed is None or seed['protocol'] != VERSION:
            raise
        connection.execute(update(bootstrap).where(bootstrap.c.tenant_id == current['tenant_id']).values(
            failures=min(seed['failures']+1, 2**31-1), retry_at=at+timedelta(seconds=15),
            error_code=type(error).__name__[:80]))
        return 1
    if used:
        connection.execute(update(bootstrap).where(bootstrap.c.tenant_id == current['tenant_id']).values(
            failures=0, retry_at=None, error_code=None))
    return used


def page(connection, current, wave, *, generation=None, before=None, limit=PAGE_SIZE):
    """Private read-only keyset page. Never reads original Queue Text columns."""
    from app import main, console_read_models as rm
    _owned(connection, current)
    if type(wave) is not int or not 0 < wave < 2**63 or type(limit) is not int or not 1 <= limit <= PAGE_SIZE:
        raise ValueError('Invalid failure group page')
    head = connection.execute(select(heads).where(*_key(heads, current, wave))).mappings().first()
    intent = rm.report_vectors.head(connection, current['tenant_id'])
    if (head is None or head['protocol'] != VERSION or head['root_generation'] != current['generation']
            or not intent or not intent['enabled']
            or not current['capture_enabled'] or not current['baseline_complete']
            or generation is not None and generation != head['generation']
            or not rm.scopes.covers_reader(connection, 'wave', wave)
            or connection.scalar(select(main.Wave.source_id).where(main.Wave.id == wave)) != head['source_id']):
        raise rm.ProjectionUnavailable('Agrupamento não disponível neste ponto/escopo; reabra o relatório.')
    return _page_at(connection, current, wave, head, before=before, limit=limit)


def _page_at(connection, current, wave, head, *, before=None, limit=PAGE_SIZE):
    """Bounded rows for an already-authorized parent, possibly its pinned old generation.

    Not an authorization boundary. Public callers must prove the signed parent
    and ownership before/after this read; they cannot supply a naked descriptor.
    """
    if type(limit) is not int or not 1 <= limit <= PAGE_SIZE:
        raise ValueError('Invalid failure page size')
    query = select(groups).where(groups.c.tenant_id == current['tenant_id'], groups.c.generation == head['generation'])
    if before is not None:
        if type(before) is not int or not 0 < before < 2**63:
            raise ValueError('Invalid failure group continuation')
        query = query.where(groups.c.first_id < before)
    rows = list(connection.execute(query.order_by(groups.c.first_id.desc()).limit(limit+1)).mappings())
    result = []
    for row in rows[:limit]:
        doc = source.pinned_document(connection, row['artifact_id'], row['first_id'], row['signature'],
            wave_id=wave, source_id=head['source_id'])
        packet = source.preview(connection, doc)
        result.append(dict(evidence=packet['evidence'], objects=row['objects'],
            sample_queue_item_ids=json.loads(row['sample_json']), artifact_id=row['artifact_id'],
            signature=row['signature'], complete=packet['complete'], details=packet['details'],
            additional_details=packet['additional_details'], representative_id=row['first_id'],
            evidence_size_bytes=str(doc['chars'])))
    return dict(generation=head['generation'], source_version=head['source_version'], sampled_at=head['sampled_at'],
        sample_size=head['sample_size'], group_count=head['group_count'], items=result,
        next_before=rows[limit-1]['first_id'] if len(rows) > limit else None)


def diagnostics(connection, current):
    row = _seed(connection, current)
    sampled_jobs = connection.execute(select(jobs.c.wave_id, jobs.c.cursor_id, jobs.c.failures, jobs.c.error_code, jobs.c.blocked_item_id)
        .where(jobs.c.tenant_id == current['tenant_id']).order_by(jobs.c.wave_id).limit(20)).mappings()
    return dict(protocol=VERSION, enrolled=bool(row and row['done']),
        pending=pending(connection, current),
        sample_limit=SAMPLE_SIZE, page_limit=PAGE_SIZE, root_capture_max_bytes=65536,
        producer_requires_report_vectors=True, jobs=[dict(value) for value in sampled_jobs])
