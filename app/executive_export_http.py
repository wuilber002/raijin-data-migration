"""Authenticated small executive-export commands/status and ready-file download."""
from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError
from starlette.responses import JSONResponse, Response

from app import executive_exports as exports
from app import executive_export_policy as policy
from app.console_export_http import ExportRoute

# Shared API middleware enforces no-store for status and artifact responses.
router = APIRouter(route_class=ExportRoute)


class Intent(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    request_key: str = Field(pattern='^[0-9a-f]{32}$')


class Settings(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    minimum_age_minutes: int = Field(ge=1, le=43200)
    automatic_summaries: bool


@router.get('/api/executive-export-settings')
def settings():
    try:
        with exports.transaction(_engine(), readonly=True) as connection:
            return policy.get(connection)
    except DBAPIError as error:
        return _failure(error)


@router.post('/api/executive-export-settings')
def configure_settings(intent: Settings, request: Request):
    try:
        with exports.transaction(_engine()) as connection:
            return policy.configure(connection, **intent.model_dump(), actor=_owner(request))
    except DBAPIError as error:
        return _failure(error)


def _owner(request):
    from app import main
    if not main.web_auth_settings.enabled:
        return 0
    return int(main.console_principal(request)['id'])


def _engine():
    from app import main
    return main.SessionLocal.kw['bind']


def _project(connection, project_id):
    if connection.scalar(text('SELECT id FROM migration_projects WHERE id=:id'), {'id': project_id}) is None:
        raise HTTPException(404, 'Projeto não encontrado.')


def _failure(error):
    if isinstance(error, DBAPIError):
        return JSONResponse(status_code=503, content={'code':'EXECUTIVE_EXPORT_TEMPORARILY_UNAVAILABLE',
            'detail':'Não foi possível consultar o relatório agora; tente novamente com o mesmo pedido.'})
    code = str(error)
    status = 404 if code == 'EXECUTIVE_EXPORT_NOT_FOUND' else 409
    return JSONResponse(status_code=status, content={'code':code,
        'detail':'O CSV executivo não está disponível neste estado. Consulte o acompanhamento.'})


@router.post('/api/migration-projects/{project_id}/executive-exports', status_code=202)
def create(project_id: int, intent: Intent, request: Request):
    try:
        with exports.transaction(_engine()) as connection:
            _project(connection, project_id)
            row = exports.enqueue(connection, project_id, _owner(request), intent.request_key)
            return exports.describe(connection, row)
    except (exports.Unavailable, DBAPIError) as error:
        return _failure(error)


@router.get('/api/migration-projects/{project_id}/executive-exports')
def history(project_id: int, request: Request):
    try:
        with exports.transaction(_engine(), readonly=True) as connection:
            _project(connection, project_id)
            rows = connection.execute(select(exports.jobs).where(exports.jobs.c.project_id == project_id,
                exports.jobs.c.owner_id == _owner(request)).order_by(
                exports.jobs.c.requested_at.desc(), exports.jobs.c.id.desc()).limit(20)).mappings()
            return {'items':[exports.describe(connection, row) for row in rows]}
    except (exports.Unavailable, DBAPIError) as error:
        return _failure(error)


@router.get('/api/executive-exports/{job_id}')
def status(job_id: str, request: Request):
    try:
        with exports.transaction(_engine(), readonly=True) as connection:
            return exports.describe(connection, exports.get(connection, job_id, _owner(request)))
    except (exports.Unavailable, DBAPIError) as error:
        return _failure(error)


@router.post('/api/executive-exports/{job_id}/cancel')
def cancel(job_id: str, request: Request):
    try:
        with exports.transaction(_engine()) as connection:
            return exports.describe(connection, exports.cancel(connection, job_id, _owner(request)))
    except (exports.Unavailable, DBAPIError) as error:
        return _failure(error)


@router.api_route('/api/executive-exports/{job_id}/download', methods=['GET','HEAD'])
def download(job_id: str, request: Request):
    try:
        with exports.transaction(_engine(), readonly=True, coherent=True) as connection:
            filename, body = exports.download(connection, job_id, _owner(request))
        # No database connection/transaction remains held during delivery.
        return Response(body if request.method == 'GET' else b'', media_type='text/csv', headers={
            'Content-Disposition':f'attachment; filename="{filename}"',
            'Content-Length':str(len(body)), 'Cache-Control':'private, no-store',
            'X-Content-Type-Options':'nosniff'})
    except (exports.Unavailable, DBAPIError) as error:
        return _failure(error)
