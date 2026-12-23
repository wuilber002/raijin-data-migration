"""Permanent opt-in scope. Each discovery will own a separate bounded batch."""
import json
from typing import Literal

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import select

from app import express_priority, pipeline_prefixes, wave_configurations

MODE = 'incremental'
WAITING = 'WAITING_FOR_FILES'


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
    prefix = validate_route(session, source, payload)
    params = dict(payload.model_dump(), approved_prefix=prefix, approved_bucket=source.s3_bucket,
                  approved_destination=source.destination_bucket, approved_route=source.destination_prefix,
                  approved_project=source.migration_project_id, approved_connection=source.aws_connection_id,
                  approved_region=source.aws_connection_region_id, transfer_strategy='AS_OBJECTS_AVAILABLE')
    config = m.WaveCreationConfiguration
    for row in session.scalars(select(config).where(config.source_id == source_id, config.mode == MODE)):
        stored = json.loads(row.parameters_json)
        prior = stored['approved_prefix']
        if all(stored.get(key) == value for key, value in params.items()):
            return row
        if prefix.startswith(prior) or prior.startswith(prefix):
            raise HTTPException(409, 'Este prefixo já pertence a uma configuração incremental.')
    # The parent intentionally has no DynamicPipelineRun: ordinary materialization
    # must never sweep the existing inventory or occupy a FIFO/restore slot.
    row = wave_configurations.record(session, source, MODE, params)
    m.record_event(session, 'INCREMENTAL_CONFIGURED',
                   f'Pipeline incremental #{row.id} aguardando discovery manual.', source_id=source_id)
    return row
