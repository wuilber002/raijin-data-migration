"""Permanent opt-in scope. Each discovery will own a separate bounded batch."""
import json
from datetime import datetime, timedelta
from typing import Literal

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import (BigInteger, Column, DateTime, ForeignKey, Integer, MetaData,
                        String, Table, Text, UniqueConstraint, select)

from app import express_priority, pipeline_prefixes, wave_configurations

MODE = 'incremental'
WAITING = 'WAITING_FOR_FILES'
JOB_MODE = 'INCREMENTAL_PREFIX'
metadata = MetaData()
batches = Table('incremental_discovery_batches', metadata,
    Column('job_id', BigInteger, primary_key=True, autoincrement=False),
    Column('configuration_id', BigInteger, nullable=False),
    Column('revision', Integer, nullable=False),
    Column('request_id', String(64), nullable=False),
    Column('state', String(32), nullable=False),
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


class DiscoveryRequest(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    request_id: str = Field(pattern=r'^[a-zA-Z0-9_-]{8,64}$')
    revision: int = Field(ge=1)


class Configuration(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    incremental: Literal[True]
    prefix_uri: str = Field(min_length=1, max_length=3200)
    storage_class: Literal['STANDARD']
    pipeline_priority: int = Field(ge=0, le=20)
    max_bytes: int = Field(ge=1, le=10 * 1024**4)
    size_unit: Literal['MB', 'GB', 'TB']
    destination_bucket: str = Field(min_length=1, max_length=255)
    destination_prefix: str = Field(max_length=1024)

    @field_validator('incremental', mode='before')
    @classmethod
    def require_explicit_opt_in(cls, value):
        if value is not True:
            raise ValueError('Confirme explicitamente o modo incremental.')
        return value


def validate_route(session, source, payload):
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
            or m.project_destination_route_conflicts(session, source.migration_project_id,
                source.destination_bucket, source.destination_prefix, exclude_source_id=source.id)):
        raise HTTPException(409, 'Destino OCI alterado ou em conflito. Revise a rota.')
    try:
        prefix = pipeline_prefixes.parse(payload.prefix_uri, source.s3_bucket)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    if (not prefix.strip('/') or prefix.startswith(('/', pipeline_prefixes.MARKER))
            or not prefix.endswith('/') or not m.source_key_in_scope(source, prefix)):
        raise HTTPException(422, 'Informe um prefixo da origem terminado em /, sem usar a raiz.')
    return prefix


def configure(session, source_id, payload):
    from app import main as m
    if not express_priority.PILOT_ENABLED:
        raise HTTPException(409, 'O piloto incremental não está habilitado.')
    source = wave_configurations.lock_source(session, source_id, nowait=True)
    params = parameters(session, source, payload)
    prefix = params['approved_prefix']
    config = m.WaveCreationConfiguration
    for row in session.scalars(select(config).where(config.source_id == source_id, config.mode == MODE)):
        stored = json.loads(row.parameters_json)
        prior = stored['approved_prefix']
        if all(stored.get(key) == value for key, value in params.items()):
            return row
        if prefix.startswith(prior) or prior.startswith(prefix):
            raise HTTPException(409, 'Este prefixo já pertence a uma configuração incremental.')
    row = wave_configurations.record(session, source, MODE, params)
    m.record_event(session, 'INCREMENTAL_CONFIGURED',
                   f'Pipeline incremental #{row.id} aguardando discovery manual.', source_id=source_id)
    return row


def parameters(session, source, payload):
    prefix = validate_route(session, source, payload)
    return dict(payload.model_dump(), approved_prefix=prefix, approved_bucket=source.s3_bucket,
                  approved_destination=source.destination_bucket, approved_route=source.destination_prefix,
                  approved_project=source.migration_project_id, approved_connection=source.aws_connection_id,
                  approved_region=source.aws_connection_region_id, transfer_strategy='AS_OBJECTS_AVAILABLE')


def approved(session, source, configuration_id, revision):
    from app import main as m
    if not express_priority.PILOT_ENABLED:
        raise HTTPException(409, 'O piloto incremental não está habilitado.')
    config = session.get(m.WaveCreationConfiguration, configuration_id, populate_existing=True)
    if not config or config.source_id != source.id or config.mode != MODE:
        raise HTTPException(404, 'Configuração incremental não encontrada.')
    stored = json.loads(config.parameters_json)
    payload = Configuration(**{key: stored[key] for key in Configuration.model_fields})
    current = parameters(session, source, payload)
    if config.revision != revision or any(stored[key] != value for key, value in current.items()):
        raise HTTPException(409, 'O escopo incremental mudou. Revise a configuração.')
    return current['approved_prefix']


def enqueue(session, source_id, configuration_id, payload):
    from app import main as m
    source = wave_configurations.lock_source(session, source_id, nowait=True)
    prefix = approved(session, source, configuration_id, payload.revision)
    prior = session.execute(select(batches).where(batches.c.configuration_id == configuration_id,
                            batches.c.request_id == payload.request_id)).first()
    if prior:
        return dict(job_id=prior.job_id, state=prior.state)
    if source.status in ('DISCOVERING', 'DISCOVERY_QUEUED') or session.scalar(select(m.DiscoveryJob.id).where(
            m.DiscoveryJob.source_id == source_id, m.DiscoveryJob.state.in_(('READY', 'RUNNING'))).limit(1)):
        raise HTTPException(409, 'Já existe um discovery ativo nesta origem.')
    job = m.DiscoveryJob(source_id=source_id, mode=JOB_MODE, checkpoint_prefix=prefix)
    session.add(job)
    session.flush()
    session.execute(batches.insert().values(job_id=job.id, configuration_id=configuration_id,
        request_id=payload.request_id, revision=payload.revision, state='LISTING', created_at=m.utcnow()))
    m.record_event(session, 'INCREMENTAL_DISCOVERY_QUEUED',
                   f'Discovery incremental #{job.id}, configuração #{configuration_id}.', source_id=source_id)
    return dict(job_id=job.id, state='LISTING')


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
        etag = entry['ETag'].strip('"')
        if (not key.startswith(prefix) or len(key.encode()) > 1024 or not storage or not etag
                or type(size) is not int or size < 0 or not isinstance(entry['LastModified'], datetime)):
            raise ValueError('Invalid S3 observation')
        state = 'PENDING' if storage == 'STANDARD' else 'EXCLUDED_CLASS'
        if size == 0 and key.endswith('/'):
            state = 'FOLDER_MARKER'
        rows.append(dict(job_id=job_id, object_key=key, size_bytes=size, storage_class=storage,
                         etag=etag, last_modified=entry['LastModified'], state=state))
    return rows, token


def run(session, source, settings, job):
    """One S3 page per turn. Commit cursor, staged observations and counts together."""
    from app import main as m, real_worker as worker
    identity = job.id, job.attempts, job.worker_id, job.lease_expires_at
    source_id = job.source_id
    try:
        job = _owned(session, identity)
        worker.ensure_discovery_job_active(session, job)
        batch = session.execute(select(batches).where(batches.c.job_id == job.id,
                                batches.c.state == 'LISTING')).one()
        prefix = approved(session, source, batch.configuration_id, batch.revision)
        if job.checkpoint_prefix != prefix or source.id != source_id:
            raise ValueError('Incremental scope mismatch')
        request = dict(Bucket=source.s3_bucket, Prefix=prefix, MaxKeys=worker.DISCOVERY_MAX_KEYS)
        if batch.cursor:
            request['ContinuationToken'] = batch.cursor
        region = source.aws_region
        # Load connection details before releasing locks. No DB transaction during LIST.
        s3, _, _ = worker.aws_clients(settings, region, source)
        session.rollback()
        page = s3.list_objects_v2(**request)
        rows, token = _page(page, identity[0], prefix, batch.cursor)
        source = wave_configurations.lock_source(session, source_id)
        job = _owned(session, identity, lock=True)
        worker.ensure_discovery_job_active(session, job, lock=True)
        if approved(session, source, batch.configuration_id, batch.revision) != prefix:
            raise ValueError('Incremental scope changed')
        if rows:
            session.execute(items.insert(), rows)
        now = m.utcnow()
        job.checkpoint_pages_completed += 1
        job.checkpoint_objects_observed += len(rows)
        job.checkpoint_bytes_observed += sum(row['size_bytes'] for row in rows)
        job.checkpoint_recorded_at = now
        job.worker_id = job.lease_expires_at = None
        job.state = 'READY' if token else 'SUCCEEDED'
        job.available_at = now + timedelta(seconds=1)
        job.completed_at = None if token else now
        job.error = None
        state = 'LISTING' if token else ('LISTED' if job.checkpoint_objects_observed else 'EMPTY')
        session.execute(batches.update().where(batches.c.job_id == job.id).values(
            state=state, cursor=token, listed_at=job.completed_at,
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
            job = _owned(session, identity, lock=True)
        except worker.DiscoveryJobCancelled:
            session.rollback()
            return
        if source and (m.aws_auth_blocker.record_failure(session, source, exc)
                       or m.aws_auth_blocker.is_blocked(session, source)):
            worker.hold_discovery_for_aws_auth(session, source, job, is_tiering_enrichment=False)
            return
        job.state, job.completed_at, job.lease_expires_at = 'FAILED', m.utcnow(), None
        job.error = f'Discovery incremental interrompido ({type(exc).__name__}). Revise o escopo e repita.'
        session.execute(batches.update().where(batches.c.job_id == job.id).values(state='FAILED'))
        m.record_event(session, 'INCREMENTAL_LIST_FAILED', job.error, source_id=source_id)
        session.commit()
