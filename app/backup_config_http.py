"""Administrator configuration for OCI logical backups; no backup starts here."""
from __future__ import annotations

import json

from fastapi import APIRouter, Request
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import func, select
from sqlalchemy.exc import DBAPIError
from starlette.responses import JSONResponse

from app import backup_config, backup_execution, backup_oci_identity
from app import executive_automation_http as shared, executive_exports as transactions
from app.executive_cron import Schedule


class BackupRoute(shared.AutomationRoute):
    body_limit = 8192


router = APIRouter(prefix='/api/admin/postgres-backup', route_class=BackupRoute)


class BackupDraft(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    revision: int = Field(ge=0, le=2**63 - 1)
    region: str = Field(min_length=1, max_length=64)
    bucket: str = Field(min_length=1, max_length=256)
    automatic_prefix: str = Field(min_length=1, max_length=512)
    update_prefix: str = Field(min_length=1, max_length=512)
    restore_prefix: str = Field(min_length=1, max_length=512)
    automatic_enabled: bool
    cron: str = Field(min_length=1, max_length=160)
    timezone: str = Field(min_length=1, max_length=80)


class AccessDraft(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    region: str = Field(min_length=1, max_length=64)
    bucket: str = Field(min_length=1, max_length=256)


class ManualRequest(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    request_id: str = Field(pattern='^[0-9a-f]{32}$')


def _error(code, status, message):
    return JSONResponse(status_code=status, content={'code': code, 'detail': message})


def _public(row):
    if row is None:
        return {'configured': False}
    fields = ('revision', 'namespace', 'region', 'bucket', 'automatic_prefix', 'update_prefix', 'restore_prefix',
              'automatic_enabled', 'cron', 'timezone', 'next_due_at', 'updated_at')
    result = {name: row[name] for name in fields}
    result['configured'] = True
    result['manual_pending'] = bool(row['manual_request_id'])
    result['schedule_description'] = Schedule(row['cron'], row['timezone']).description()
    return result


def _audit(connection, request, event, detail):
    from app import main
    principal = main.console_principal(request) if main.web_auth_settings.enabled else {}
    connection.execute(main.ConsoleAuthAuditEvent.__table__.insert().values(
        actor_user_id=principal.get('id'), actor_username=principal.get('username'),
        event_type='POSTGRES_BACKUP_' + event, target='postgres-backup',
        result='SUCCEEDED', detail_json=json.dumps(detail, separators=(',', ':'))))


def _available_bucket(connection, name):
    from app import main
    cached = connection.execute(select(main.OciBucketCache.id).where(
        main.OciBucketCache.name == name, func.lower(func.trim(main.OciBucketCache.lifecycle_state)) == 'active').limit(1)).first()
    used = connection.execute(select(main.Source.id).where(main.Source.destination_bucket == name).limit(1)).first()
    return bool(cached and not used)


@router.get('/buckets')
def buckets():
    from app import main
    try:
        with transactions.transaction(shared.engine(), readonly=True) as connection:
            cache = connection.execute(select(main.OciBucketCache.name, main.OciBucketCache.lifecycle_state,
                main.OciBucketCache.refreshed_at).order_by(main.OciBucketCache.name)).mappings().all()
            rows = connection.execute(select(main.Source.destination_bucket, main.MigrationProject.name.label('project'))
                .select_from(main.Source.__table__.outerjoin(main.MigrationProject.__table__,
                    main.Source.migration_project_id == main.MigrationProject.id))).mappings().all()
            usage = {}
            for row in rows:
                usage.setdefault(row['destination_bucket'], set()).add(row['project'] or 'Sem projeto')
            return {'buckets': [{'name': row['name'], 'lifecycle_state': row['lifecycle_state'],
                'projects': sorted(usage.get(row['name'], set())), 'refreshed_at': row['refreshed_at']}
                for row in cache]}
    except DBAPIError:
        return _error('BACKUP_BUCKETS_UNAVAILABLE', 503, 'Não foi possível consultar o inventário de buckets.')


@router.get('/configuration')
def configuration():
    try:
        with transactions.transaction(shared.engine(), readonly=True) as connection:
            result = _public(backup_config.get(connection))
            last = {}
            for kind in ('daily', 'update', 'restore'):
                row = connection.execute(select(backup_config.executions).where(
                    backup_config.executions.c.kind == kind).order_by(
                    backup_config.executions.c.started_at.desc(), backup_config.executions.c.id.desc()).limit(1)).mappings().first()
                if row:
                    last[kind] = {key: row[key] for key in ('id', 'kind', 'state', 'started_at',
                        'finished_at', 'size_bytes', 'object_name', 'error_code',
                        'provider_code', 'provider_status', 'provider_request_id')}
            result['last_executions'] = last
            result['recent_executions'] = [
                {key: row[key] for key in ('id', 'kind', 'state', 'started_at', 'finished_at',
                                             'size_bytes', 'object_name', 'error_code')}
                for row in connection.execute(select(backup_config.executions).order_by(
                    backup_config.executions.c.started_at.desc(), backup_config.executions.c.id.desc()).limit(20)).mappings()
            ]
            return result
    except DBAPIError:
        return _error('BACKUP_CONFIG_UNAVAILABLE', 503, 'Não foi possível consultar a configuração de backup.')


@router.post('/test-access')
def test_access(draft: AccessDraft):
    try:
        backup_config.validate({'region': draft.region, 'bucket': draft.bucket,
            'automatic_prefix': 'automatic', 'update_prefix': 'update', 'restore_prefix': 'restore', 'automatic_enabled': False,
            'cron': '0 2 * * *', 'timezone': 'UTC'}, discovered_namespace='pending', discovered_tenancy='pending')
    except backup_config.InvalidConfiguration:
        return _error('BACKUP_DESTINATION_INVALID', 422, 'Confira a região e o nome do bucket.')
    try:
        result = backup_oci_identity.discover_and_check_bucket(draft.region, draft.bucket)
        return {'namespace': result['namespace'], 'bucket': result['bucket'], 'region': result['region'],
                'read_checked': True, 'write_checked': False}
    except Exception:
        return _error('BACKUP_DESTINATION_UNAVAILABLE', 502,
                      'Não foi possível consultar o namespace ou o bucket com a identidade da instância.')


@router.post('/configuration')
def save_configuration(draft: BackupDraft, request: Request):
    payload = draft.model_dump(exclude={'revision'})
    try:
        # Reject invalid user fields before making any OCI call.
        backup_config.validate(payload, discovered_namespace='pending', discovered_tenancy='pending')
    except backup_config.InvalidConfiguration:
        return _error('BACKUP_CONFIG_INVALID', 422, 'Confira a região, o bucket, os prefixos e o agendamento.')
    try:
        with transactions.transaction(shared.engine(), readonly=True) as connection:
            if not _available_bucket(connection, draft.bucket):
                return _error('BACKUP_BUCKET_UNAVAILABLE', 409, 'Selecione um bucket ativo do inventário que não esteja associado a uma source.')
    except DBAPIError:
        return _error('BACKUP_CONFIG_UNAVAILABLE', 503, 'Não foi possível consultar o inventário de buckets.')
    try:
        identity = backup_oci_identity.discover_and_check_bucket(draft.region, draft.bucket)
    except Exception:
        return _error('BACKUP_DESTINATION_UNAVAILABLE', 502,
                      'Não foi possível consultar o namespace ou o bucket com a identidade da instância.')
    try:
        values = backup_config.validate(payload, discovered_namespace=identity['namespace'],
                                        discovered_tenancy=identity['tenancy_id'])
        with transactions.transaction(shared.engine()) as connection:
            if not _available_bucket(connection, draft.bucket):
                return _error('BACKUP_BUCKET_UNAVAILABLE', 409, 'O bucket não está disponível ou passou a ser usado por uma source.')
            saved = backup_config.save(connection, values, expected_revision=draft.revision,
                                       actor_id=shared.actor(request))
            _audit(connection, request, 'CONFIGURATION_SAVED', {'revision': saved['revision']})
            return _public(saved)
    except backup_config.ConfigurationConflict as error:
        if str(error) in {'backup in progress', 'backup requested'}:
            return _error('BACKUP_BUSY', 409, 'Aguarde o backup solicitado ou em andamento terminar antes de alterar a configuração.')
        return _error('BACKUP_CONFIG_CHANGED', 409, 'A configuração mudou. Atualize a tela antes de salvar.')
    except backup_config.InvalidConfiguration:
        return _error('BACKUP_CONFIG_INVALID', 422, 'Confira os dados da configuração.')
    except DBAPIError:
        return _error('BACKUP_CONFIG_UNAVAILABLE', 503, 'Não foi possível salvar a configuração de backup.')


@router.post('/run', status_code=202)
def request_backup(draft: ManualRequest, request: Request):
    try:
        with transactions.transaction(shared.engine()) as connection:
            result = backup_execution.request_manual(connection, draft.request_id)
            _audit(connection, request, 'MANUAL_REQUESTED', {'request_id': draft.request_id})
            return result
    except backup_execution.Unavailable:
        return _error('BACKUP_REQUEST_UNAVAILABLE', 409,
                      'Configure o backup e aguarde outras execuções ou a manutenção terminarem.')
    except DBAPIError:
        return _error('BACKUP_CONFIG_UNAVAILABLE', 503, 'Não foi possível solicitar o backup.')
