"""Permanent opt-in scope. Each discovery will own a separate bounded batch."""
import json
from datetime import datetime, timedelta
from typing import Literal
from urllib.parse import quote

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from sqlalchemy import (BigInteger, Column, DateTime, ForeignKey, Integer, MetaData,
                        String, Table, Text, UniqueConstraint, func, select)

from app import express_priority, pipeline_prefixes, wave_configurations
from app.express_preparation import (DestinationConflict, destination_conflict,
                                     destination_route_conflict, source_etag)

MODE = 'incremental'
WAITING = 'WAITING_FOR_FILES'
JOB_MODE = 'INCREMENTAL_PREFIX'
CHILD_MODE = 'incremental-batch'
RECONCILE_LIMIT = 500
LISTING_CONFLICT = 'INCREMENTAL_LISTING_CONFLICT'
PREPARATION_HELD = 'EXPRESS_PREPARATION_HELD'
DESTINATION_CONFLICT = 'EXPRESS_DESTINATION_CONFLICT'


class ListingConflict(ValueError):
    """A listing cannot establish one stable identity for a staged key."""


metadata = MetaData()
batch_runs = Table('incremental_batch_runs', metadata,
    Column('run_id', BigInteger, primary_key=True, autoincrement=False),
    Column('job_id', BigInteger, nullable=False, index=True),
    Column('priority', Integer, nullable=False))
run_owners = Table('incremental_run_owners', metadata,
    Column('run_id', BigInteger, primary_key=True, autoincrement=False),
    Column('configuration_id', BigInteger, nullable=False, index=True))
batches = Table('incremental_discovery_batches', metadata,
    Column('job_id', BigInteger, primary_key=True, autoincrement=False),
    Column('configuration_id', BigInteger, nullable=False),
    Column('revision', Integer, nullable=False),
    Column('request_id', String(64), nullable=False),
    Column('state', String(32), nullable=False),
    # LISTING: opaque S3 continuation token. LISTED: last reconciled key.
    Column('cursor', Text),
    Column('excluded_count', BigInteger, nullable=False, default=0),
    Column('created_at', DateTime(timezone=True), nullable=False),
    Column('listed_at', DateTime(timezone=True)),
    UniqueConstraint('configuration_id', 'request_id'))
items = Table('incremental_discovery_items', metadata,
    Column('job_id', ForeignKey(batches.c.job_id), primary_key=True),
    Column('object_key', String(1024), primary_key=True),
    Column('etag', String(256), nullable=False),
    Column('last_modified', DateTime(timezone=True), nullable=False),
    Column('size_bytes', BigInteger, nullable=False),
    Column('storage_class', String(64), nullable=False),
    Column('state', String(32), nullable=False))


summaries = Table('incremental_pipeline_summaries', metadata,
    Column('configuration_id', BigInteger, primary_key=True, autoincrement=False),
    Column('job_id', BigInteger, nullable=False, unique=True),
    Column('historical_objects', BigInteger, nullable=False, default=0),
    Column('historical_bytes', BigInteger, nullable=False, default=0),
    Column('preview_job_id', BigInteger),
    Column('choice', String(16)),
    Column('admitted_objects', BigInteger, nullable=False, default=0),
    Column('admitted_bytes', BigInteger, nullable=False, default=0))


class PreviewChoice(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    job_id: int = Field(ge=1)
    revision: int = Field(ge=1)
    choice: Literal['NEW_ONLY', 'INCLUDE_LISTED']


class DiscoveryRequest(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    request_id: str = Field(pattern=r'^[a-zA-Z0-9_-]{8,64}$')
    revision: int = Field(ge=1)


class Configuration(wave_configurations.DescribedWaveConfiguration):
    model_config = ConfigDict(extra='forbid', strict=True)
    incremental: Literal[True]
    prefix_uri: str | None = Field(default=None, min_length=1, max_length=3200)
    preparation_revision: int | None = Field(default=None, gt=0, lt=2**63)
    storage_class: Literal['STANDARD']
    pipeline_priority: int = Field(ge=0, le=20)
    max_bytes: int = Field(ge=1, le=10 * 1024**4)
    size_unit: Literal['MB', 'GB', 'TB']
    destination_bucket: str = Field(min_length=1, max_length=255)
    destination_prefix: str = Field(max_length=1024)

    @model_validator(mode='after')
    def require_one_selector(self):
        if (self.prefix_uri is None) == (self.preparation_revision is None):
            raise ValueError('Invalid incremental selection')
        return self

    @field_validator('incremental', mode='before')
    @classmethod
    def require_explicit_opt_in(cls, value):
        if value is not True:
            raise ValueError('Confirme explicitamente o modo incremental.')
        return value


def validate_route(session, source, payload, *, exact_key=None):
    from app import main as m
    m.active_source_or_409(session, source.id)
    m.require_source_region_alignment(source)
    m.require_non_overlapping_source_scope(session, source)
    if not source.migration_project or source.migration_project.status == 'PAUSED':
        raise HTTPException(409, 'Selecione uma origem de um projeto ativo.')
    if m.aws_auth_blocker.is_blocked(session, source):
        raise HTTPException(409, 'A conexão AWS da origem está bloqueada.')
    if (not source.destination_bucket or source.destination_bucket != payload.destination_bucket
            or source.destination_prefix != payload.destination_prefix
            or destination_route_conflict(session, source)):
        raise HTTPException(409, 'Destino OCI alterado ou em conflito. Revise a rota.')
    try:
        prefix = pipeline_prefixes.parse(payload.prefix_uri or '', source.s3_bucket)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    exact_root = prefix == exact_key and '/' not in prefix and bool(prefix.strip())
    if (not prefix.strip('/') or prefix.startswith(('/', pipeline_prefixes.MARKER))
            or not (prefix.endswith('/') or exact_root) or not m.source_key_in_scope(source, prefix)):
        raise HTTPException(422, 'Informe um prefixo da origem terminado em /, sem usar a raiz.')
    return prefix


def _authorized_scope(session, source):
    """Fence each mutation through commit. A missing grant is never unrestricted."""
    scope = express_priority.preparation_scope(session, lock=True)
    if scope is not None and scope.matches_source(source):
        return scope
    if not express_priority.incremental_discovery_enabled():
        raise HTTPException(409, 'O piloto incremental não está habilitado.')


def configure(session, source_id, payload):
    from app import main as m
    if not express_priority.incremental_discovery_enabled() and express_priority.preparation_scope(session) is None:
        raise HTTPException(409, 'O piloto incremental não está habilitado.')
    source = wave_configurations.lock_source(session, source_id, nowait=True)
    params = parameters(session, source, payload)
    if payload.description:
        params['description'] = payload.description
    if (params.get('selection') == 'EXACT_KEY' and express_priority.operational_build()
            and payload.preparation_revision is None):
        raise HTTPException(409, 'EXPRESS_REFRESH_REQUIRED')
    prefix = params['approved_prefix']
    config = m.WaveCreationConfiguration
    for row in session.scalars(select(config).where(config.source_id == source_id, config.mode == MODE)):
        stored = json.loads(row.parameters_json)
        prior = stored['approved_prefix']
        if (stored.get('selection') == params.get('selection')
                and all(stored.get(key) == value for key, value in params.items())):
            return row
        if prefix.startswith(prior) or prior.startswith(prefix):
            raise HTTPException(409, 'Este prefixo já pertence a uma configuração incremental.')
    row = wave_configurations.record(session, source, MODE, params)
    m.record_event(session, 'INCREMENTAL_CONFIGURED',
                   f'Pipeline incremental #{row.id} aguardando discovery manual.', source_id=source_id)
    return row


def parameters(session, source, payload):
    scope = _authorized_scope(session, source)
    if payload.preparation_revision is not None:
        # The scoped grant is locked above. Never accept an old form for a replacement grant.
        from app.express_authorization import grants
        if (scope is None or scope.selection != 'EXACT_KEY'
                or not express_priority.operational_build()
                or session.scalar(select(grants.c.revision).where(grants.c.id == 1)) != payload.preparation_revision):
            raise HTTPException(409, 'EXPRESS_REFRESH_REQUIRED')
        payload = payload.model_copy(update={'prefix_uri': f's3://{scope.bucket}/{quote(scope.prefix)}'})
    exact_key = scope.key if scope is not None and scope.selection == 'EXACT_KEY' else None
    prefix = validate_route(session, source, payload, exact_key=exact_key)
    params = dict(payload.model_dump(exclude={'preparation_revision', 'description'}), approved_prefix=prefix, approved_bucket=source.s3_bucket,
                  approved_destination=source.destination_bucket, approved_route=source.destination_prefix,
                  approved_project=source.migration_project_id, approved_connection=source.aws_connection_id,
                  approved_region=source.aws_connection_region_id, transfer_strategy='AS_OBJECTS_AVAILABLE')
    if scope is not None and scope.selection == 'EXACT_KEY':
        params['selection'] = scope.selection
    if scope is not None and not scope.matches_configuration(source, params):
        raise HTTPException(409, 'O escopo incremental mudou. Revise a configuração.')
    return params


def approved(session, source, configuration_id, revision):
    from app import main as m
    config = session.get(m.WaveCreationConfiguration, configuration_id, populate_existing=True)
    if not config or config.source_id != source.id or config.mode != MODE:
        raise HTTPException(404, 'Configuração incremental não encontrada.')
    stored = json.loads(config.parameters_json)
    payload = Configuration(**{key: stored[key] for key in Configuration.model_fields
                               if key not in ('preparation_revision', 'description')})
    current = parameters(session, source, payload)
    if (config.revision != revision or stored.get('selection') != current.get('selection')
            or any(stored.get(key) != value for key, value in current.items())):
        raise HTTPException(409, 'O escopo incremental mudou. Revise a configuração.')
    return current['approved_prefix']


def enqueue(session, source_id, configuration_id, payload):
    from app import main as m
    source = wave_configurations.lock_source(session, source_id, nowait=True)
    prefix = approved(session, source, configuration_id, payload.revision)
    scope = _authorized_scope(session, source)
    request_id = scope.request_id if scope is not None else payload.request_id
    prior = session.execute(select(batches).where(batches.c.configuration_id == configuration_id,
                            batches.c.request_id == request_id)).first()
    if prior:
        return dict(job_id=prior.job_id, state=prior.state)
    summary = session.execute(select(summaries).where(summaries.c.configuration_id == configuration_id)).first()
    if scope is not None and summary:
        raise HTTPException(409, 'O escopo incremental mudou. Revise a configuração.')
    if summary and summary.preview_job_id and not summary.choice:
        raise HTTPException(409, 'Conclua a prévia inicial antes de iniciar outra listagem.')
    if source.status in ('DISCOVERING', 'DISCOVERY_QUEUED') or session.scalar(select(m.DiscoveryJob.id).where(
            m.DiscoveryJob.source_id == source_id, m.DiscoveryJob.state.in_(('READY', 'RUNNING'))).limit(1)):
        raise HTTPException(409, 'Já existe um discovery ativo nesta origem.')
    job = m.DiscoveryJob(source_id=source_id, mode=JOB_MODE, checkpoint_prefix=prefix)
    session.add(job)
    session.flush()
    if not summary:
        session.execute(summaries.insert().values(configuration_id=configuration_id, job_id=job.id))
    else:
        session.execute(summaries.update().where(summaries.c.configuration_id == configuration_id).values(
            job_id=job.id, historical_objects=0, historical_bytes=0, admitted_objects=0, admitted_bytes=0))
    session.execute(batches.insert().values(job_id=job.id, configuration_id=configuration_id,
        request_id=request_id, revision=payload.revision, state='LISTING', created_at=m.utcnow()))
    m.record_event(session, 'INCREMENTAL_DISCOVERY_QUEUED',
                   f'Discovery incremental #{job.id}, configuração #{configuration_id}.', source_id=source_id)
    return dict(job_id=job.id, state='LISTING')


def summaries_for_page(session, configurations, *, scope):
    """One indexed lookup per configuration page; never scan objects or staged keys."""
    from app import main as m
    ids = [config.id for config in configurations if config.mode == MODE]
    if not ids:
        return {}
    job = m.DiscoveryJob
    run = m.DynamicPipelineRun
    owners = run_owners.c
    # One indexed join for the whole page, including prior batches whose
    # last listing has since been replaced. Missing runs need investigation.
    pending = select(owners.configuration_id,
        func.count().label('open_runs'),
        func.count().filter(run.status.in_(('FAILED', 'NEEDS_ATTENTION', 'PAUSED', 'HISTORICAL'))
            | run.id.is_(None)).label('blocked_runs')).select_from(run_owners).outerjoin(
            run, run.id == owners.run_id).where(owners.configuration_id.in_(ids),
            run.status.is_distinct_from('COMPLETED')).group_by(owners.configuration_id).subquery()
    query = select(summaries, batches.c.state, batches.c.excluded_count,
        func.coalesce(pending.c.open_runs, 0).label('open_runs'),
        func.coalesce(pending.c.blocked_runs, 0).label('blocked_runs'),
        job.checkpoint_objects_observed.label('observed_objects'),
        job.checkpoint_bytes_observed.label('observed_bytes'),
        (job.error == LISTING_CONFLICT).label('listing_conflict'),
        (job.error == DESTINATION_CONFLICT).label('destination_conflict'),
        (job.error == PREPARATION_HELD).label('preparation_held')).select_from(summaries).join(
            batches, batches.c.job_id == summaries.c.job_id).join(job, job.id == summaries.c.job_id
        ).outerjoin(pending, pending.c.configuration_id == summaries.c.configuration_id
        ).where(summaries.c.configuration_id.in_(ids))
    if scope is not None:
        # Do not expose the candidate fingerprint or read staged keys.
        query = query.add_columns((batches.c.request_id == scope.request_id).label('current_preparation'))
    return {row['configuration_id']: dict(row) for row in session.execute(query).mappings()}


def lifecycle(summary):
    if not summary:
        return WAITING
    state = summary['state']
    if state not in ('EMPTY', 'NO_NEW_FILES', 'ADMITTED'):
        return state
    if summary['blocked_runs']:
        return 'NEEDS_ATTENTION'
    if summary['open_runs']:
        return 'IN_PROGRESS'
    return state if summary.get('current_preparation') else WAITING


def choose_scope(session, source_id, configuration_id, payload):
    from app import main as m
    if express_priority.ui_build() and payload.choice != 'INCLUDE_LISTED':
        raise HTTPException(409, 'EXPRESS_INVENTORY_REQUIRED')
    source = wave_configurations.lock_source(session, source_id, nowait=True)
    approved(session, source, configuration_id, payload.revision)
    scope = _authorized_scope(session, source)
    if scope is not None and not session.scalar(select(batches.c.job_id).where(
            batches.c.job_id == payload.job_id, batches.c.configuration_id == configuration_id,
            batches.c.request_id == scope.request_id)):
        raise HTTPException(409, 'Prévia expirada ou já decidida. Atualize a lista.')
    current = session.execute(select(summaries).where(summaries.c.configuration_id == configuration_id,
        summaries.c.preview_job_id == payload.job_id, summaries.c.job_id == payload.job_id)).first()
    if not current or (current.choice and current.choice != payload.choice):
        raise HTTPException(409, 'Prévia expirada ou já decidida. Atualize a lista.')
    result = dict(job_id=payload.job_id, choice=payload.choice)
    if current.choice:
        return result
    job = session.get(m.DiscoveryJob, payload.job_id, with_for_update=True, populate_existing=True)
    if (not job or job.source_id != source_id or job.mode != JOB_MODE or job.state != 'PAUSED'
            or session.scalar(select(m.DiscoveryJob.id).where(m.DiscoveryJob.source_id == source_id,
                m.DiscoveryJob.state.in_(('READY', 'RUNNING'))).limit(1))):
        raise HTTPException(409, 'Discovery indisponível. Atualize a lista.')
    session.execute(summaries.update().where(summaries.c.job_id == job.id).values(choice=payload.choice))
    session.execute(batches.update().where(batches.c.job_id == job.id).values(state='LISTED'))
    job.state, job.available_at = 'READY', m.utcnow()
    m.record_event(session, 'INCREMENTAL_SCOPE_SELECTED',
        f'Configuração #{configuration_id}, prévia #{job.id}: {payload.choice}.', source_id=source_id)
    return result


def _preview(session, batch, rows, token):
    from app import main as m
    config = session.get(m.WaveCreationConfiguration, batch.configuration_id)
    summary = session.execute(select(summaries).where(summaries.c.job_id == batch.job_id)).one()
    historical = [row for row in rows if row['state'] == 'PENDING'
                  and m.utc_timestamp(row['last_modified']) <= m.utc_timestamp(config.created_at)]
    count = summary.historical_objects + len(historical)
    values = dict(historical_objects=count,
                  historical_bytes=summary.historical_bytes + sum(row['size_bytes'] for row in historical))
    if not token and not summary.choice:
        values['preview_job_id'] = batch.job_id
        if not count:
            values['choice'] = 'NEW_ONLY'
    session.execute(summaries.update().where(summaries.c.job_id == batch.job_id).values(**values))
    return not token and not summary.choice and count > 0


def cancel(session, job_id):
    session.execute(batches.update().where(batches.c.job_id == job_id).values(state='CANCELLED'))


def _owned(session, identity, lock=False):
    from app import main as m, real_worker as worker
    job_id, attempt, owner, lease = identity
    query = select(m.DiscoveryJob).where(m.DiscoveryJob.id == job_id,
        m.DiscoveryJob.mode == JOB_MODE, m.DiscoveryJob.state == 'RUNNING',
        m.DiscoveryJob.worker_id == owner, m.DiscoveryJob.attempts == attempt,
        m.DiscoveryJob.lease_expires_at == lease, m.DiscoveryJob.lease_expires_at > m.utcnow())
    job = session.scalar((query.with_for_update() if lock else query).execution_options(populate_existing=True))
    if job is None or owner != worker.WORKER_ID:
        raise worker.DiscoveryJobCancelled('Incremental discovery claim superseded')
    return job


def _verify_first_page(page, request):
    """A single-file grant requires positive evidence of an unfiltered first page."""
    if (page.get('Name') != request['Bucket'] or page.get('Prefix') != request['Prefix']
            or type(page.get('MaxKeys')) is not int or page['MaxKeys'] != request['MaxKeys']
            or page.get('IsTruncated') is not False or page.get('CommonPrefixes')
            or any(key in page for key in ('ContinuationToken', 'NextContinuationToken', 'StartAfter', 'Delimiter'))
            or type(page.get('KeyCount')) is not int or page['KeyCount'] != 1
            or not isinstance(page.get('Contents'), list) or len(page['Contents']) != 1):
        raise ValueError('First batch listing does not match its request')


def _exact_observation(head, job_id, scope):
    """Stage only the approved current key. Never fall back to a prefix listing."""
    from app.real_worker import _standard_source_read
    modified = head.get('LastModified')
    if (head.get('ResponseMetadata', {}).get('HTTPStatusCode') != 200
            or head.get('DeleteMarker') or 'RestoreStatus' in head
            or not _standard_source_read(head) or head.get('Key', scope.key) != scope.key
            or type(head.get('ContentLength')) is not int
            or not isinstance(modified, datetime) or modified.utcoffset() is None):
        raise ValueError('Invalid S3 head observation')
    return dict(job_id=job_id, object_key=scope.key, size_bytes=head['ContentLength'],
                storage_class='STANDARD', etag=source_etag(head.get('ETag')),
                last_modified=modified, state='PENDING')


def _page(page, job_id, prefix, cursor):
    contents = page.get('Contents', [])
    token = page.get('NextContinuationToken')
    if (type(page.get('IsTruncated')) is not bool or page['IsTruncated'] != bool(token)
            or (token and (token == cursor or not isinstance(token, str)))
            or page.get('KeyCount') != len(contents) or len(contents) > 1000):
        raise ValueError('Invalid S3 page')
    rows = []
    for entry in contents:
        key, size, storage = entry['Key'], entry['Size'], entry['StorageClass']
        etag = source_etag(entry['ETag'])
        if (not key.startswith(prefix) or len(key.encode()) > 1024 or not storage or not etag
                or (storage == 'STANDARD' and 'RestoreStatus' in entry)
                or type(size) is not int or size < 0 or not isinstance(entry['LastModified'], datetime)):
            raise ValueError('Invalid S3 observation')
        state = 'PENDING' if storage == 'STANDARD' else 'EXCLUDED_CLASS'
        if size == 0 and key.endswith('/'):
            state = 'FOLDER_MARKER'
        rows.append(dict(job_id=job_id, object_key=key, size_bytes=size, storage_class=storage,
                         etag=etag, last_modified=entry['LastModified'], state=state))
    return rows, token


def _unseen_page_rows(session, job_id, rows):
    """Allow identical overlaps without changing the staged object identity."""
    from app import main as m

    def identity(row):
        return (row['etag'], row['size_bytes'], row['storage_class'],
                m.utc_timestamp(row['last_modified']))

    unique = {}
    for row in rows:
        key = row['object_key']
        if key in unique and identity(unique[key]) != identity(row):
            raise ListingConflict('Conflicting observations in incremental page')
        unique[key] = row
    # Keep binds bounded even on SQLite builds with conservative limits.
    keys = list(unique)
    for start in range(0, len(keys), RECONCILE_LIMIT):
        existing = session.execute(select(items).where(
            items.c.job_id == job_id, items.c.object_key.in_(keys[start:start+RECONCILE_LIMIT]))).mappings()
        for staged in existing:
            if identity(staged) != identity(unique[staged['object_key']]):
                raise ListingConflict('Conflicting observations across incremental pages')
            del unique[staged['object_key']]
    return list(unique.values())


def prior_copy_evidence(obj):
    """Reject a fresh start if the object still carries execution evidence.

    Source checksums and planned duration can come from inventory and
    planning alone. Queue ownership and normalized parts are checked in bulk.
    """
    return bool(obj.restored_at or obj.transferred_at or obj.transfer_started_at
                or obj.transfer_progress_bytes or obj.transfer_progress_at or obj.transfer_elapsed_seconds
                or obj.transfer_rate_mbps or obj.multipart_upload_marker is not None
                or obj.multipart_upload_id is not None or obj.multipart_part_size is not None
                or obj.multipart_parts_json != '{}' or obj.multipart_updated_at
                or obj.delivery_integrity_status or obj.delivery_integrity_verified_at
                or obj.delivery_integrity_algorithm or obj.delivery_integrity_checksum
                or obj.destination_checksum or obj.integrity_error or obj.integrity_verified_at)


def _classify(m, source, row, obj, reserved, checkpointed):
    if obj is None:
        return 'NEW'
    if (not obj.is_current_revision or not obj.etag or not obj.last_modified
            or not row.etag or source_etag(obj.etag) != row.etag or obj.size_bytes != row.size_bytes
            or m.utc_timestamp(obj.last_modified) != m.utc_timestamp(row.last_modified)
            or obj.storage_class != 'STANDARD' or obj.archive_status is not None
            or obj.destination_object_key != m.resolve_destination_object_key(source, row.object_key)):
        return 'REVIEW_REVISION'
    # A failed audit preserves the original OCI receipt for the history.
    # It is not evidence that the current destination is still valid.
    if obj.state == 'FAILED' or obj.integrity_error:
        return 'REVIEW_FAILURE'
    if obj.delivery_integrity_verified_at and obj.delivery_integrity_status in ('OCI_ACCEPTED', 'OCI_PREEXISTING'):
        return 'DELIVERED'
    if obj.wave_id or obj.id in reserved:
        return 'RESERVED'
    # A fresh admission must not inherit an earlier upload or an unresolved
    # creation. Only the original queue owner may resume a checkpoint.
    if (obj.state != 'DISCOVERED' or prior_copy_evidence(obj)
            or obj.restore_requested_at or obj.restore_expires_at or obj.restore_attempt_id is not None
            or obj.id in checkpointed):
        return 'REVIEW_STATE'
    return 'AVAILABLE'


def _prior_work(session, ids):
    from app import main as m
    if not ids:
        return set(), set()
    model = m.ObjectRecord
    queued = select(m.TransferQueueItem.object_id).where(m.TransferQueueItem.object_id.in_(ids))
    imported = select(m.ImportPipelineItem.object_id).join(m.DynamicPipelineRun).where(
        m.ImportPipelineItem.object_id.in_(ids), m.DynamicPipelineRun.status.not_in(wave_configurations.TERMINAL))
    held = select(model.id).where(model.id.in_(ids), m.import_discovery.blocked(model, m.utcnow()))
    reserved = set(session.scalars(queued.union_all(imported, held)))
    # Probe the part PK per candidate, not one result per uploaded part.
    has_part = select(m.MultipartCheckpointPart.object_id).where(
        m.MultipartCheckpointPart.object_id == model.id).exists()
    return reserved, set(session.scalars(select(model.id).where(model.id.in_(ids), has_part)))


def _reserve(session, source, batch, rows):
    from app import main as m
    config = session.get(m.WaveCreationConfiguration, batch.configuration_id)
    summary = session.execute(select(summaries).where(summaries.c.job_id == batch.job_id)).one()
    if not summary.choice:
        raise ValueError('Missing initial scope')
    historical = {row.object_key for row in rows if m.utc_timestamp(row.last_modified) <= m.utc_timestamp(config.created_at)}
    review_keys = set()
    if historical and summary.choice == 'INCLUDE_LISTED':
        # A listed key with a different revision requires review. It is
        # neither an approved historical file nor an unseen, excluded key.
        original = items.alias('original')
        same_revision = ((original.c.size_bytes == items.c.size_bytes)
                         & (original.c.etag == items.c.etag)
                         & (original.c.last_modified == items.c.last_modified))
        compared = select(items.c.object_key, same_revision).join(
            original, original.c.object_key == items.c.object_key).where(
                original.c.job_id == summary.preview_job_id, original.c.storage_class == 'STANDARD',
                original.c.state != 'FOLDER_MARKER', original.c.last_modified <= config.created_at,
                items.c.job_id == batch.job_id, items.c.object_key.in_(historical))
        for key, matches in session.execute(compared):
            historical.discard(key)
            if not matches:
                review_keys.add(key)
    keys = [row.object_key for row in rows]
    model = m.ObjectRecord
    known = {}
    for obj in session.scalars(select(model).where(model.source_id == source.id,
            model.object_key.in_(keys)).order_by(model.id).with_for_update()):
        if obj.object_key in known:
            review_keys.add(obj.object_key)
        known[obj.object_key] = obj
    ids = [obj.id for obj in known.values()]
    reserved, checkpointed = _prior_work(session, ids)
    selected, states = [], {}
    for row in rows:
        if row.object_key in historical:
            states.setdefault('HISTORICAL_EXCLUDED', []).append(row.object_key)
            continue
        obj = known.get(row.object_key)
        state = ('REVIEW_REVISION' if row.object_key in review_keys else
                 _classify(m, source, row, obj, reserved, checkpointed))
        if state == 'NEW':
            obj = model(source_id=source.id, object_key=row.object_key,
                        destination_object_key=m.resolve_destination_object_key(source, row.object_key),
                        size_bytes=row.size_bytes, storage_class='STANDARD', etag=row.etag,
                        last_modified=row.last_modified, state=m.ObjectState.DISCOVERED)
            session.add(obj)
            m.import_discovery.cache_insert(source, obj)
        if state in ('NEW', 'AVAILABLE'):
            selected.append(obj)
        states.setdefault(state, []).append(row.object_key)
    for state, group in states.items():
        session.execute(items.update().where(items.c.job_id == batch.job_id,
            items.c.object_key.in_(group)).values(state=state))
    if 'NEW' in states:
        m.discovery_statistics.invalidate(session, source.id)
    session.flush()
    return selected, len(states.get('NEW', ()))


def _start(session, source, batch, selected, prefix):
    from app import main as m
    parent = session.get(m.WaveCreationConfiguration, batch.configuration_id)
    params = json.loads(parent.parameters_json)
    settings = m.runtime_settings(session)
    # Use the existing import horizon and scheduling clock. The mandatory legacy
    # restore fields never authorize a Batch request for this mode.
    pipeline = m.DynamicPipelineRun(source_id=source.id, planner_version=m.IMPORT_PIPELINE_PLANNER_VERSION,
        status='SCHEDULED', target_max_bytes=params['max_bytes'], max_objects=m.DYNAMIC_PLATFORM_MAX_OBJECTS,
        target_transfer_seconds=m.automatic_dynamic_duration_limit(3)[0],
        restore_safety_seconds=settings.dynamic_restore_safety_seconds,
        restore_horizon_waves=m.CONTINUOUS_PIPELINE_WAVE_HORIZON,
        restore_days=3, restore_tier='BULK', transfer_strategy='AS_OBJECTS_AVAILABLE',
        scheduled_restores=True, selection_prefix=prefix, selection_storage_class='STANDARD',
        discovery_generation=source.discovery_generation or 0)
    session.add(pipeline)
    session.flush()
    params.update(incremental_job_id=batch.job_id, parent_configuration_id=parent.id,
                  parent_revision=batch.revision)
    session.execute(run_owners.insert().values(run_id=pipeline.id, configuration_id=parent.id))
    session.execute(batch_runs.insert().values(run_id=pipeline.id, job_id=batch.job_id,
                                               priority=params['pipeline_priority']))
    wave_configurations.record(session, source, CHILD_MODE, params, run=pipeline, imported=len(selected),
        total_objects=len(selected), total_size_bytes=sum(obj.size_bytes for obj in selected))
    wave_configurations.data_totals.invalidate_open_normal_selections(session, source.id)
    session.add_all(m.ImportPipelineItem(pipeline_run_id=pipeline.id, object_id=obj.id, sequence=index)
                    for index, obj in enumerate(selected, 1))
    session.flush()
    if _authorized_scope(session, source) is not None:
        m.materialize_import_pipeline_horizon(session, settings, pipeline, preparation_job_id=batch.job_id)
    else:
        m.materialize_dynamic_pipeline_horizon(session, settings, pipeline)
    m.record_event(session, 'INCREMENTAL_RESERVED',
        f'Discovery #{batch.job_id}: {len(selected)} objetos no pipeline #{pipeline.id}.', source_id=source.id)


def _hold_first_file(session, source, identity, scope):
    """Keep the approved listing or preview intact if source availability changed."""
    from app import main as m, real_worker as worker
    from app.express_preparation import source_hold

    if not source_hold(session, source, own_job_id=identity[0]):
        destination = m.resolve_destination_object_key(source, scope.key)
        if session.scalar(select(destination_conflict(source.id, scope.key, destination))):
            raise DestinationConflict()
        return False
    job = _owned(session, identity, lock=True)
    job.state, job.worker_id, job.lease_expires_at = 'READY', None, None
    job.attempts = max(0, job.attempts - 1)
    job.available_at = m.utcnow() + timedelta(seconds=worker.DISCOVERY_RESOURCE_RETRY_SECONDS)
    job.error = PREPARATION_HELD
    session.commit()
    return True


def _reconcile(session, source_id, identity):
    from app import main as m, real_worker as worker
    source = wave_configurations.lock_source(session, source_id)
    job = _owned(session, identity, lock=True)
    worker.ensure_discovery_job_active(session, job, lock=True)
    batch = session.execute(select(batches).where(batches.c.job_id == job.id,
                            batches.c.state == 'LISTED').with_for_update()).one()
    prefix = approved(session, source, batch.configuration_id, batch.revision)
    # LISTED freezes the set of keys. Seek on the same PK and collation as
    # ORDER BY; a pre-upgrade batch without a cursor still filters by state.
    query = select(items).where(items.c.job_id == job.id, items.c.state == 'PENDING')
    if batch.cursor is not None:
        query = query.where(items.c.object_key > batch.cursor)
    scope = _authorized_scope(session, source)
    if scope is not None:
        if batch.cursor is not None or batch.request_id != scope.request_id or job.checkpoint_pages_completed != 1:
            raise ValueError('First-batch scope changed')
        rows = session.execute(select(items).where(items.c.job_id == job.id).limit(2).with_for_update()).all()
        scope.verify_observation([row._mapping for row in rows])
        if _hold_first_file(session, source, identity, scope):
            return
        job.error = None
    else:
        rows = session.execute(query.order_by(items.c.object_key).limit(RECONCILE_LIMIT + 1)).all()
    if any(not row.object_key.startswith(prefix) or row.storage_class != 'STANDARD' for row in rows):
        raise ValueError('Invalid staged scope')
    selected, added = _reserve(session, source, batch, rows[:RECONCILE_LIMIT])
    if selected:
        _start(session, source, batch, selected, prefix)
        session.execute(summaries.update().where(summaries.c.job_id == job.id).values(
            admitted_objects=summaries.c.admitted_objects + len(selected),
            admitted_bytes=summaries.c.admitted_bytes + sum(obj.size_bytes for obj in selected)))
    job.objects_new += added
    job.worker_id = job.lease_expires_at = None
    if len(rows) > RECONCILE_LIMIT:
        session.execute(batches.update().where(batches.c.job_id == job.id).values(
            cursor=rows[RECONCILE_LIMIT - 1].object_key))
        job.state, job.available_at = 'READY', m.utcnow()
    else:
        # One final pass per listing, not per block. Never complete a batch
        # if an inconsistent cursor skipped work.
        state_col = items.c.state
        pending, review, admitted = session.execute(select(
            func.count().filter(state_col == 'PENDING'),
            func.count().filter(state_col.in_(('REVIEW_REVISION', 'REVIEW_FAILURE',
                                              'REVIEW_STATE', 'EXCLUDED_CLASS'))),
            func.count().filter(state_col.in_(('NEW', 'AVAILABLE')))
        ).where(items.c.job_id == job.id)).one()
        if pending:
            raise ValueError('Incomplete incremental reconciliation')
        state = 'REVIEW' if review else 'ADMITTED' if admitted else 'NO_NEW_FILES'
        job.state, job.completed_at = 'SUCCEEDED', m.utcnow()
        session.execute(batches.update().where(batches.c.job_id == job.id).values(state=state, cursor=None))
        if scope is not None and state == 'ADMITTED':
            from app.express_dispatch_control import freeze_file
            fingerprint = scope.verify_materialization(session, job.id)
            freeze_file(session, scope, job.id, fingerprint)
    session.commit()


def _park_if_disabled(session, identity):
    """Keep the last committed cursor; never release a replacement claim."""
    if express_priority.incremental_discovery_enabled():
        return False
    scope = express_priority.preparation_scope(session)
    if scope is not None:
        from app.main import DiscoveryJob
        if session.scalar(select(DiscoveryJob.id).where(
                DiscoveryJob.id == identity[0], scope.job_filter(DiscoveryJob))):
            return False
    session.rollback()
    job = _owned(session, identity, lock=True)
    job.state = 'READY'
    job.worker_id = job.lease_expires_at = None
    session.commit()
    return True


def run(session, source, settings, job):
    """One S3 page per turn. Commit cursor, staged observations and counts together."""
    from app import main as m, real_worker as worker
    identity = getattr(job, '_incremental_claim', None) or (
        job.id, job.attempts, job.worker_id, job.lease_expires_at)
    source_id = job.source_id
    try:
        if _park_if_disabled(session, identity):
            return
        job = _owned(session, identity)
        worker.ensure_discovery_job_active(session, job)
        batch = session.execute(select(batches).where(batches.c.job_id == job.id,
                                batches.c.state.in_(('LISTING', 'LISTED')))).one()
        if batch.state == 'LISTED':
            return _reconcile(session, source_id, identity)
        scope = _authorized_scope(session, source)
        if scope is not None:
            if (source.id != source_id or batch.cursor is not None or job.checkpoint_pages_completed
                    or batch.request_id != scope.request_id):
                raise ValueError('First batch must start with a fresh listing')
            session.refresh(source)
        prefix = approved(session, source, batch.configuration_id, batch.revision)
        if job.checkpoint_prefix != prefix or source.id != source_id:
            raise ValueError('Incremental scope mismatch')
        if scope is not None and _hold_first_file(session, source, identity, scope):
            return
        exact = scope is not None and scope.selection == 'EXACT_KEY'
        if exact:
            request = dict(Bucket=scope.bucket, Key=scope.key, IfMatch=f'"{scope.etag}"')
        else:
            request = dict(Bucket=source.s3_bucket, Prefix=prefix, MaxKeys=2 if scope else worker.DISCOVERY_MAX_KEYS)
            if batch.cursor:
                request['ContinuationToken'] = batch.cursor
        region = source.aws_region
        # Load connection details before releasing locks. No DB transaction during HEAD or LIST.
        s3, _, _ = worker.aws_clients(settings, region, source)
        session.rollback()
        response = s3.head_object(**request) if exact else s3.list_objects_v2(**request)
        if _park_if_disabled(session, identity):
            return
        if exact:
            rows, token = [_exact_observation(response, identity[0], scope)], None
        else:
            if scope is not None:
                _verify_first_page(response, request)
            rows, token = _page(response, identity[0], prefix, batch.cursor)
        if scope is not None:
            scope.verify_observation(rows)
        source = wave_configurations.lock_source(session, source_id)
        job = _owned(session, identity, lock=True)
        worker.ensure_discovery_job_active(session, job, lock=True)
        if approved(session, source, batch.configuration_id, batch.revision) != prefix:
            raise ValueError('Incremental scope changed')
        rows = _unseen_page_rows(session, job.id, rows)
        if rows:
            session.execute(items.insert(), rows)
        now = m.utcnow()
        job.checkpoint_pages_completed += 1
        job.checkpoint_objects_observed += len(rows)
        job.checkpoint_bytes_observed += sum(row['size_bytes'] for row in rows)
        job.checkpoint_recorded_at = now
        job.worker_id = job.lease_expires_at = None
        job.state = 'READY' if token or job.checkpoint_objects_observed else 'SUCCEEDED'
        job.available_at = now + timedelta(seconds=1)
        job.completed_at = now if job.state == 'SUCCEEDED' else None
        job.error = None
        state = 'LISTING' if token else ('LISTED' if job.checkpoint_objects_observed else 'EMPTY')
        if _preview(session, batch, rows, token):
            state, job.state = 'PREVIEW', 'PAUSED'
        session.execute(batches.update().where(batches.c.job_id == job.id).values(
            state=state, cursor=token or None, listed_at=None if token else now,
            excluded_count=batch.excluded_count + sum(row['state'] != 'PENDING' for row in rows)))
        if not token:
            m.record_event(session, 'INCREMENTAL_LISTED',
                           f'Discovery #{job.id}: {job.checkpoint_objects_observed} observações.', source_id=source_id)
        session.commit()
    except (worker.DiscoveryMaintenancePause, worker.DiscoveryJobCancelled):
        session.rollback()
    except worker.GracefulWorkerShutdown:
        session.rollback()
        worker.release_discovery_for_maintenance(session, _owned(session, identity))
        raise
    except Exception as exc:
        session.rollback()
        try:
            if _park_if_disabled(session, identity):
                return
            job = _owned(session, identity, lock=True)
        except worker.DiscoveryJobCancelled:
            session.rollback()
            return
        if source and (m.aws_auth_blocker.record_failure(session, source, exc)
                       or m.aws_auth_blocker.is_blocked(session, source)):
            worker.hold_discovery_for_aws_auth(session, source, job, is_tiering_enrichment=False)
            return
        job.state, job.completed_at, job.lease_expires_at = 'FAILED', m.utcnow(), None
        job.error = (DESTINATION_CONFLICT if isinstance(exc, DestinationConflict) else
                     LISTING_CONFLICT if isinstance(exc, ListingConflict) else
                     f'Discovery incremental interrompido ({type(exc).__name__}). Revise o escopo e repita.')
        session.execute(batches.update().where(batches.c.job_id == job.id).values(state='FAILED'))
        m.record_event(session, 'INCREMENTAL_LIST_FAILED', job.error, source_id=source_id)
        session.commit()
