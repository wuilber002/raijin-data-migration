"""Explicit, owner-bound generated exports; no request builds or cloud calls.

The summary uses the Root; five detailed CSVs use the explicitly deployed
read-only snapshot service. Migrated CSV GETs redirect without admission.
Pagination, status and cancellation read/write
small metadata, not domain inventory, parts, or raw input. Public JSON is an
allowlist, never a serialized internal job/lease/signature/configuration.
"""
import base64
from contextlib import contextmanager
from datetime import datetime
from functools import wraps
import json
import os
from pathlib import Path

from anyio import CancelScope, fail_after
from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select, text, tuple_
from sqlalchemy.exc import DBAPIError
from starlette.concurrency import run_in_threadpool
from starlette.responses import JSONResponse, RedirectResponse, Response, StreamingResponse

from app import (console_export_jobs as jobs, console_export_resources as resources,
    console_export_runtime as runtime, console_export_lifecycle as lifecycle,
    console_export_store as files, console_read_models as rm, console_read_scope as scope)
from app.maintenance_routes import MaintenanceRoute
from app import console_export_pg_attempts as native_attempts, console_export_pg_point as native_point
from app.update_readiness import NATIVE_EXPORT_COMPONENT, heartbeat_ready


class ExportRoute(MaintenanceRoute):
    """Bound metadata bodies before JSON parsing, admission, or SQL."""
    body_limit = 2048
    def get_route_handler(self):
        handler = super().get_route_handler()
        async def bounded(request):
            if request.method in {'POST', 'DELETE'}:
                try:
                    length = request.headers.get('content-length')
                    if length is not None and (not length.isdecimal() or len(length)>10):
                        return _error('EXPORT_BODY_INVALID', 400)
                    if length is not None and int(length)>self.body_limit:
                        return _error('EXPORT_BODY_TOO_LARGE', 413)
                    body = bytearray()
                    with fail_after(5):
                        async for chunk in request.stream():
                            if len(body)+len(chunk)>self.body_limit:
                                return _error('EXPORT_BODY_TOO_LARGE', 413)
                            body.extend(chunk)
                    if body and request.headers.get('content-type', '').split(';',1)[0].strip().lower() != 'application/json':
                        return _error('EXPORT_JSON_REQUIRED', 415)
                    request._body = bytes(body)
                except TimeoutError:
                    return _error('EXPORT_BODY_TIMEOUT', 408)
            return await handler(request)
        return bounded


router = APIRouter(prefix='/api/console-exports', route_class=ExportRoute)


class ExportRequest(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    kind: str = Field(min_length=1, max_length=32)
    scope_id: int = Field(ge=0, le=2**63-1)
    request_key: str = Field(pattern='^[0-9a-f]{32}$')


def _owner(request):
    from app import main
    if not main.web_auth_settings.enabled:
        return 0  # Existing explicitly unauthenticated local console is shared.
    value = main.console_principal(request).get('id')
    if not jobs._int(value, 1):
        raise HTTPException(401, detail='Authentication required')
    return value


@contextmanager
def transaction(*, read_only=False):
    from app import main
    with main.engine.begin() as connection:
        if connection.dialect.name == 'postgresql':
            if read_only:
                connection.exec_driver_sql('SET TRANSACTION READ ONLY')
            connection.exec_driver_sql("SET LOCAL statement_timeout='2000ms'")
            connection.exec_driver_sql("SET LOCAL lock_timeout='250ms'")
        yield connection


class ApiFailure(Exception):
    def __init__(self, code, status):
        self.code, self.status = code, status


def _failure(code, status=409):
    raise ApiFailure(code, status)


def _error(code, status=409):
    return JSONResponse(status_code=status, content=dict(code=code,
        detail='A exportação não está disponível nesse estado. Atualize a lista e confira a configuração.'))


def safe(function):
    @wraps(function)
    def invoke(*args, **kwargs):
        try:
            return function(*args, **kwargs)
        except ApiFailure as error:
            return _error(error.code, error.status)
        except DBAPIError:
            return _error('EXPORT_TEMPORARILY_UNAVAILABLE', 503)
        except (jobs.Unavailable, files.Unavailable) as error:
            # Never expose SQL, provider details, key material or local paths.
            admitted = {'EXPORT_AGGREGATE_QUOTA_EXCEEDED', 'EXPORT_RESOURCES_DISABLED',
                'EXPORT_DOWNLOAD_SLOTS_EXHAUSTED', 'EXPORT_READY_MANIFEST_UNAVAILABLE',
                'EXPORT_JOB_READERS_BUSY', 'EXPORT_STORE_MISSING', 'EXPORT_PART_INTEGRITY'}
            return _error(str(error) if str(error) in admitted else 'EXPORT_UNAVAILABLE')
    return invoke


@safe
def legacy_source_report_redirect(session, identity):
    """A migrated CSV GET is navigation, never admission or a heavy fallback.

    Default-OFF preserves the old download. Once the source reader is promoted
    OR artifact paths are configured, an absent/broken/disabled producer must
    not revive synchronous serialization. Explicit reference comparisons are
    internal callers, not a user-selectable query/body escape hatch.
    """
    from app import console_read_panels as panels
    if panels.current(session) is not None or session.info.get('console_projection_validation'):
        return None
    if not jobs._int(identity, 1):
        _failure('EXPORT_SCOPE_INVALID', 422)
    opted=_native_opt_in()
    try:
        opted = runtime.configured() is not None or opted
    except jobs.Unavailable:
        opted = True  # Broken opt-in configuration is not permission to scan.
    connection = session.connection()
    if not opted and connection.dialect.has_table(connection, rm.control.name):
        opted = rm.route_enabled(connection, 'source-report', identity, fallback_global=True)
    if not opted:
        return None
    if connection.execute(text('SELECT id FROM sources WHERE id=:id'), dict(id=identity)).first() is None:
        _failure('EXPORT_SCOPE_NOT_FOUND', 404)
    # Only a validated signed-int ID crosses into the same-origin landing URL.
    return RedirectResponse(f'/?export=source-report&scope_id={identity}', status_code=303,
        headers={'Cache-Control': 'no-store'})


def _native_opt_in():
    value=os.getenv('RAIJIN_CONSOLE_EXPORT_NATIVE_REQUIRED','0')
    if value not in ('0','1'):
        _failure('EXPORT_NATIVE_CONFIGURATION_INVALID',503)
    return value=='1'


def export_login_path(query):
    """Carry only a typed export landing through login, never arbitrary next."""
    if set(query)!={'export','scope_id'} or any(len(query.getlist(key))!=1 for key in query):
        return None
    kind,raw=query['export'],query['scope_id']
    if (not 1<=len(raw)<=19 or not raw.isascii() or not raw.isdecimal()
            or len(raw)>1 and raw[0]=='0' or not jobs._scope(kind,int(raw))):
        return None
    return f'/login?export={kind}&scope_id={raw}'


def _metadata_scope(connection, kind, identity):
    if kind not in native_point.KINDS or not jobs._scope(kind,identity):
        _failure('EXPORT_SCOPE_INVALID',422)
    table={'source-inventory':'sources','project-inventory':'migration_projects','wave-manifest':'waves'}.get(kind)
    if table and connection.execute(text(f'SELECT id FROM {table} WHERE id=:id'),{'id':identity}).first() is None:
        _failure('EXPORT_SCOPE_NOT_FOUND',404)


@safe
def legacy_detailed_redirect(session, kind, identity):
    """Only navigation; no job, count, inventory, recovery Text or file read.

    Once artifact storage/native service or the corresponding parent reader
    is enabled, loss of its producer must never revive a heavy CSV GET.
    """
    from app import console_read_panels as panels
    if panels.current(session) is not None or session.info.get('console_projection_validation'):
        return None
    if kind not in native_point.KINDS or not jobs._scope(kind,identity):
        _failure('EXPORT_SCOPE_INVALID',422)
    opted=_native_opt_in()
    try:opted=runtime.configured() is not None or opted
    except jobs.Unavailable:opted=True
    connection=session.connection()
    if not opted and connection.dialect.has_table(connection,rm.control.name):
        family={'source-inventory':'source-summary','project-inventory':'project-summary',
            'wave-manifest':'wave-report','tasks':'operations','events':'operations'}[kind]
        opted=rm.route_enabled(connection,family,identity,fallback_global=True)
    if not opted:return None
    _metadata_scope(connection,kind,identity)
    return RedirectResponse(f'/?export={kind}&scope_id={identity}',status_code=303,
        headers={'Cache-Control':'no-store'})


def _native_ready(connection):
    from app import main
    if not _native_opt_in():
        _failure('EXPORT_ADAPTER_NOT_READY')
    if (connection.dialect.name!='postgresql' or connection.dialect.driver!='psycopg'
            or not native_attempts.deployment_ready(connection)):
        _failure('EXPORT_NATIVE_SCHEMA_UNAVAILABLE',503)
    root=Path(os.getenv('RAIJIN_COMPONENT_HEARTBEAT_DIR','/run/platform-status'))
    if not jobs._hex(main.RAIJIN_BUILD_REVISION,40) or not heartbeat_ready(
            root/(NATIVE_EXPORT_COMPONENT+'.json'),NATIVE_EXPORT_COMPONENT,main.RAIJIN_BUILD_REVISION):
        _failure('EXPORT_NATIVE_SERVICE_UNAVAILABLE',503)


def _context(connection):
    config = runtime.configured()
    if config is None or config.storage_identity is None:
        _failure('EXPORT_NOT_CONFIGURED', 503)
    control = resources.state(connection)
    if control is None or control['binding'] != config.binding:
        _failure('EXPORT_NOT_CONFIGURED', 503)
    return config, control


def _root(connection):
    value = connection.execute(select(rm.control).where(rm.control.c.id == 1)).mappings().first()
    return value if value and value['state'] == 'SHADOW' and value['capture_enabled'] and value['baseline_complete'] else None


def _scope(connection, current, kind, identity):
    if kind not in runtime.ADAPTERS:
        _failure('EXPORT_ADAPTER_NOT_READY')
    if not jobs._scope(kind, identity):
        _failure('EXPORT_SCOPE_INVALID', 422)
    # One small metadata PK, not an ORM object or domain inventory/count.
    if connection.execute(text('SELECT id FROM sources WHERE id=:id'), dict(id=identity)).first() is None:
        _failure('EXPORT_SCOPE_NOT_FOUND', 404)
    cohort = connection.scalar(select(scope.activation.c.kind).where(scope.activation.c.tenant_id == current['tenant_id']))
    if cohort not in {None, 'ALL', 'SOURCE', 'PROJECT'}:
        _failure('EXPORT_SCOPE_UNAVAILABLE')
    if cohort not in {None, 'ALL'} and connection.execute(select(scope.members.c.source_id).where(
            scope.members.c.tenant_id == current['tenant_id'], scope.members.c.source_id == identity).limit(1)).first() is None:
        _failure('EXPORT_SCOPE_UNAVAILABLE')


def _owned(connection, control, identity, owner):
    if not jobs._hex(identity):
        _failure('EXPORT_NOT_FOUND', 404)
    value = jobs.get(connection, identity, tenant=control['tenant_id'], owner=owner)
    if value is None:
        _failure('EXPORT_NOT_FOUND', 404)
    return value


def _allocation(connection, row):
    value = resources.reservation(connection, row['job_id'])
    if value is None or (value['tenant_id'], value['owner_id'], value['output_bytes']) != (
            row['tenant_id'], row['owner_id'], row['byte_limit']):
        _failure('EXPORT_RESERVATION_UNAVAILABLE')
    return value


def _view(row):
    state = 'EXPIRED' if jobs._time(row['expires_at']) <= jobs.now() else row['state']
    point = row['point']
    return dict(job_id=row['job_id'], kind=row['kind'], scope_id=str(row['scope_id']), state=state,
        revision=str(row['revision']), requested_at=jobs._time(row['requested_at']).isoformat(),
        expires_at=jobs._time(row['expires_at']).isoformat(),
        completed_at=jobs._time(row['completed_at']).isoformat() if row['completed_at'] else None,
        size_bytes=str(row['size_bytes']), error_code=row['error_code'],
        data_as_of=point['sampled_at'] if point else None,
        data_version=str(point['root_version']) if point and point['protocol'] == 1 else None,
        data_origin=('POSTGRESQL_SNAPSHOT' if point['protocol'] == 2 else 'PERSISTED_ROOT') if point else None,
        download_url=f"/api/console-exports/{row['job_id']}/download"
            if state == 'READY' and (row['kind'] in runtime.ADAPTERS
                or row['kind'] in native_point.KINDS and point and point['protocol']==2) else None)


def _cursor(value):
    if value is None:
        return None
    try:
        if len(value) > 256:
            raise ValueError()
        raw = base64.b64decode(value+'='*((-len(value))%4), altchars=b'-_', validate=True)
        stamp, identity = json.loads(raw)
        if type(stamp) is not str or not jobs._hex(identity):
            raise ValueError()
        return jobs._time(datetime.fromisoformat(stamp)), identity
    except (ValueError, TypeError, UnicodeError):
        _failure('EXPORT_CURSOR_INVALID', 422)


def _next(row):
    return base64.urlsafe_b64encode(json.dumps([jobs._time(row['requested_at']).isoformat(), row['job_id']],
        separators=(',', ':')).encode()).decode().rstrip('=')


@router.get('/capabilities')
@safe
def capabilities(request: Request, managed_read: bool = False):
    owner = _owner(request)
    ownership = 'USER' if owner else 'SHARED_LOCAL'
    # Default-OFF does not query even the resource journals.
    native=_native_opt_in()
    config = runtime.configured()
    if config is None or config.storage_identity is None:
        result=dict(protocol=1, configured=False, accepting=False, kinds=[], ownership_mode=ownership)
        if native:result['async_required']=True
        return result
    with transaction(read_only=True) as connection:
        from app import console_read_admission
        if managed_read and not console_read_admission.try_admit(connection,'export-capabilities',owner):
            return console_read_admission.pending()
        _, control = _context(connection)
        kinds=set(runtime.ADAPTERS) if control['enabled'] and _root(connection) is not None else set()
        native_error=None
        if kinds:
            try:native_attempts.preflight(connection,mandatory=native_attempts.required(connection))
            except jobs.Unavailable:
                kinds.clear();native_error='EXPORT_NATIVE_SCHEMA_UNAVAILABLE'
        if native and control['enabled']:
            try:_native_ready(connection)
            except ApiFailure as error:native_error=error.code
            except jobs.Unavailable:
                # An unknown native partition also fences the Root selector.
                # Keep metadata/download UI usable, without admitting work.
                native_error='EXPORT_NATIVE_SCHEMA_UNAVAILABLE';kinds.clear()
            else:kinds.update(native_point.KINDS)
        return dict(protocol=1, configured=True, accepting=bool(kinds), ownership_mode=ownership,
            kinds=sorted(kinds),retention_seconds=min(86400,control['policy'].max_retention_seconds),
            native_error=native_error,native_max_output_bytes=str(max(1,control['policy'].owner_output_bytes//control['policy'].owner_jobs)))


@router.post('', status_code=202)
@safe
def create(payload: ExportRequest, request: Request):
    owner = _owner(request)
    with transaction() as connection:
        config, control = _context(connection)
        # Retry of an already committed request is stable across policy/root
        # changes, including expiry. It never silently starts a new export.
        identity = connection.scalar(select(jobs.jobs.c.job_id).where(jobs.jobs.c.tenant_id == control['tenant_id'],
            jobs.jobs.c.owner_id == owner, jobs.jobs.c.request_key == payload.request_key))
        if identity is not None:
            previous = _owned(connection, control, identity, owner)
            _allocation(connection, previous)
            if (previous['kind'], previous['scope_id']) != (payload.kind, payload.scope_id):
                _failure('EXPORT_REQUEST_CONFLICT')
            return _view(previous)
        policy = control['policy']
        native=payload.kind in native_point.KINDS
        if native:
            _native_ready(connection)
            _metadata_scope(connection,payload.kind,payload.scope_id)
        else:
            current = _root(connection)
            if current is None:
                _failure('EXPORT_ROOT_NOT_READY')
            _scope(connection,current,payload.kind,payload.scope_id)
            # The Root cannot safely select work with an unknown native
            # partition either. Refuse before reserving another orphan job.
            native_attempts.preflight(connection,mandatory=native_attempts.required(connection))
        row = resources.request(connection, binding=config.binding, owner=owner, kind=payload.kind,
            scope=payload.scope_id, request_key=payload.request_key,
            byte_limit=max(1,policy.owner_output_bytes//policy.owner_jobs) if native else max(1,min(1024**3,policy.owner_output_bytes//policy.owner_jobs)),
            input_limit=native_attempts.META_BYTES if native else max(1,min(64*1024**2,policy.owner_input_bytes//policy.owner_jobs)),
            retention_seconds=min(86400, policy.max_retention_seconds))
        if native:native_attempts.enroll(connection,row['job_id'],config)
        return _view(row)


@router.get('')
@safe
def listing(request: Request, limit: int = Query(default=20, ge=1, le=20), after: str | None = Query(default=None, max_length=256), managed_read: bool = False):
    owner, position = _owner(request), _cursor(after)
    with transaction(read_only=True) as connection:
        from app import console_read_admission
        if managed_read and not console_read_admission.try_admit(connection,'export-list',owner):
            return console_read_admission.pending()
        _, control = _context(connection)
        query = select(*jobs._columns(jobs.jobs)).where(jobs.jobs.c.tenant_id == control['tenant_id'], jobs.jobs.c.owner_id == owner)
        if position is not None:
            query = query.where(tuple_(jobs.jobs.c.requested_at, jobs.jobs.c.job_id) < position)
        rows = list(connection.execute(query.order_by(jobs.jobs.c.requested_at.desc(), jobs.jobs.c.job_id.desc())
            .limit(limit+1)).mappings())
        values = [jobs.decode(row) for row in rows[:limit]]
        return dict(protocol=1, items=[_view(row) for row in values], next=_next(values[-1]) if len(rows)>limit else None)


@router.get('/{identity}')
@safe
def status(identity: str, request: Request, managed_read: bool = False):
    owner = _owner(request)
    with transaction(read_only=True) as connection:
        from app import console_read_admission
        if managed_read and not console_read_admission.try_admit(connection,'export-status',owner):
            return console_read_admission.pending()
        _, control = _context(connection)
        row = _owned(connection, control, identity, owner)
        allocation = _allocation(connection, row)
        return dict(_view(row), artifact_state=allocation['state'], wait_code=allocation['wait_code'])


@router.post('/{identity}/cancel')
@safe
def cancel(identity: str, request: Request):
    owner = _owner(request)
    with transaction() as connection:
        _, control = _context(connection)
        _owned(connection, control, identity, owner)
        changed = resources.cancel(connection, identity, owner=owner)
        return dict(cancelled=changed, job=_view(_owned(connection, control, identity, owner)))


@router.delete('/{identity}', status_code=202)
@safe
def remove(identity: str, request: Request):
    owner = _owner(request)
    with transaction() as connection:
        config, control = _context(connection)
        _owned(connection, control, identity, owner)
        changed = lifecycle.request_retirement(connection, config, identity, owner=owner)
        return dict(retiring=changed, job=_view(_owned(connection, control, identity, owner)))


def _filename(row):
    if row['kind'] == 'source-report':
        return f"source-{row['scope_id']}-report.csv"
    if row['kind'] in native_point.KINDS and row['point'] and row['point']['protocol']==2:
        return {'source-inventory':f"source-{row['scope_id']}-inventory.csv",
            'project-inventory':f"migration-project-{row['scope_id']}-inventory.csv",
            'wave-manifest':f"wave-{row['scope_id']}-manifest.csv",'tasks':'tasks.csv','events':'events.csv'}[row['kind']]
    raise jobs.Unavailable('EXPORT_ADAPTER_NOT_READY')


def _headers(row):
    return {'Content-Length': str(row['size_bytes']), 'Content-Disposition': f'attachment; filename="{_filename(row)}"',
        'Cache-Control': 'private, no-store', 'Accept-Ranges': 'none', 'X-Content-Type-Options': 'nosniff',
        'Cross-Origin-Resource-Policy': 'same-origin'}


class DownloadResponse(StreamingResponse):
    def __init__(self, service):
        self.service = service
        super().__init__(service.chunks(), media_type='text/csv', headers=_headers(service.row))

    async def __call__(self, scope, receive, send):
        try:
            return await super().__call__(scope, receive, send)
        finally:
            # Also runs if headers fail/disconnect happens before iteration.
            with CancelScope(shield=True):
                await run_in_threadpool(self.service.close)


@router.api_route('/{identity}/download', methods=['GET', 'HEAD'])
@safe
def download(identity: str, request: Request):
    from app import main
    owner = _owner(request)
    with transaction(read_only=True) as connection:
        config, control = _context(connection)
        row = _owned(connection, control, identity, owner)
        if 'range' in request.headers:
            raise HTTPException(416, detail='Range is not supported', headers={'Content-Range': f"bytes */{row['size_bytes']}"})
        jobs.verify_ready(row, signing_key=config.signing_key, signing_generation=config.signing_generation)
        if request.method == 'HEAD':
            return Response(media_type='text/csv', headers=_headers(row))
    service = lifecycle.Download(main.engine, config, identity, owner)
    try:
        return DownloadResponse(service)
    except BaseException:
        service.close()
        raise
