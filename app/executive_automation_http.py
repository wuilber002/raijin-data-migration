"""ADMIN/CSRF commands; GET never generates, uploads or exposes PAR secrets."""
from typing import Literal
from fastapi import APIRouter, Query, Request
from fastapi.exceptions import RequestValidationError
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError
from starlette.responses import JSONResponse

from app import executive_exports as exports, executive_automation_store as store, executive_par as par
from app.console_export_http import ExportRoute
from app.executive_cron import Invalid as InvalidCron


class AutomationRoute(ExportRoute):
    body_limit=8192

    def get_route_handler(self):
        handler=super().get_route_handler()
        async def sanitized(request):
            try:
                return await handler(request)
            except RequestValidationError:
                # Default Pydantic errors echo `input`, potentially the PAR.
                return JSONResponse(status_code=422,content={'code':'AUTOMATION_REQUEST_INVALID',
                    'detail':'Confira os campos e as confirmações obrigatórias.'})
        return sanitized


router=APIRouter(prefix='/api/admin/executive-automation',route_class=AutomationRoute)


class Command(BaseModel):
    model_config=ConfigDict(extra='forbid',strict=True)
    revision:int=Field(ge=1,le=2**63-1)


class Settings(Command):
    enabled:bool
    cron:str=Field(min_length=1,max_length=160)
    timezone:str=Field(min_length=1,max_length=80)
    prefix:str=Field(min_length=1,max_length=512)
    include_archived:bool


class Secret(Command):
    par_url:str=Field(min_length=1,max_length=3500)
    confirm_replace:bool=False


class Remove(Command):
    confirm:Literal[True]


class Intent(Command):
    request_key:str=Field(pattern='^[0-9a-f]{32}$')


class Probe(Intent):
    confirm_write:Literal[True]


def engine():
    from app.main import SessionLocal
    return SessionLocal.kw['bind']


def actor(request):
    from app import main
    return int(main.console_principal(request)['id']) if main.web_auth_settings.enabled else 0


def failure(error):
    if isinstance(error,DBAPIError):
        return JSONResponse(status_code=503,content={'code':'AUTOMATION_TEMPORARILY_UNAVAILABLE',
            'detail':'Tente novamente com o mesmo pedido; nenhum segredo é exibido.'})
    return JSONResponse(status_code=409,content={'code':str(error),
        'detail':'A automação não está disponível nesse estado. Confira a configuração e atualize a tela.'})


def _revision(c,value):
    row=store.current(c,locked=True)
    if row['revision']!=value:
        raise store.Unavailable('AUTOMATION_CONFIG_CHANGED')
    return row


@router.get('')
def status(after:int=Query(default=-1,ge=-1,le=2**63-1)):
    try:
        with exports.transaction(engine(),readonly=True) as c:
            cfg=store.public(store.current(c))
            columns=[store.work.c[name] for name in ('project_id','sequence','state','generation_state','attempts',
                'config_revision','available_at','created_at','updated_at','error_code','http_status','request_id')]
            columns += [store.targets.c[name] for name in ('filename','last_success_at','last_sequence',
                'last_sha256','last_data_as_of','last_config_revision')]
            query=select(*columns).select_from(store.work.outerjoin(store.targets,
                store.targets.c.project_id==store.work.c.project_id)).where(store.work.c.project_id>after)
            rows=[dict(row) for row in c.execute(query.order_by(store.work.c.project_id).limit(51)).mappings()]
            ids=[row['project_id'] for row in rows[:50] if row['project_id']]
            names={}
            if ids:
                from sqlalchemy import bindparam
                names=dict(c.execute(text('SELECT id,name FROM migration_projects WHERE id IN :ids')
                    .bindparams(bindparam('ids',expanding=True)),{'ids':ids}).all())
            for row in rows[:50]:
                row['project_name']='Teste de acesso' if row['project_id']==0 else names.get(row['project_id'],'Projeto removido')
            cycle=c.execute(select(store.cycles).order_by(store.cycles.c.created_at.desc(),store.cycles.c.id.desc())
                .limit(1)).mappings().first()
            return {'config':cfg,'items':rows[:50],'next_cursor':rows[49]['project_id'] if len(rows)>50 else None,
                'cycle':dict(cycle) if cycle else None}
    except (store.Unavailable,DBAPIError) as error:
        return failure(error)


@router.post('/settings')
def configure(payload:Settings,request:Request):
    try:
        with exports.transaction(engine()) as c:
            return store.configure(c,**payload.model_dump(),actor=actor(request))
    except (store.Unavailable,par.Invalid,InvalidCron,DBAPIError) as error:
        return failure(error)


@router.post('/par')
def save_par(payload:Secret,request:Request):
    try:
        from app.main import password
        encrypted=par.Cipher(password).encrypt(payload.par_url)
        with exports.transaction(engine()) as c:
            cfg=_revision(c,payload.revision)
            if cfg['par_encrypted'] and not payload.confirm_replace:
                raise store.Unavailable('PAR_REPLACE_CONFIRMATION_REQUIRED')
            return store.save_par(c,revision=payload.revision,encrypted=encrypted,actor=actor(request))
    except (store.Unavailable,par.Invalid,DBAPIError) as error:
        return failure(error)


@router.post('/par/remove')
def remove_par(payload:Remove,request:Request):
    try:
        with exports.transaction(engine()) as c:
            return store.save_par(c,revision=payload.revision,encrypted=None,actor=actor(request))
    except (store.Unavailable,DBAPIError) as error:
        return failure(error)


@router.post('/run',status_code=202)
def run(payload:Intent,request:Request):
    try:
        with exports.transaction(engine()) as c:
            _revision(c,payload.revision)
            return store.start_cycle(c,owner=actor(request),request_key=payload.request_key)
    except (store.Unavailable,DBAPIError) as error:
        return failure(error)


@router.post('/test',status_code=202)
def test_par(payload:Probe,request:Request):
    try:
        with exports.transaction(engine()) as c:
            cfg=_revision(c,payload.revision)
            if not cfg['par_encrypted']:
                raise store.Unavailable('PAR_NOT_CONFIGURED')
            row=store.queue_project(c,0,'Teste de acesso',request_key=payload.request_key,owner=actor(request))
            return {'project_id':0,'sequence':row['sequence'],'state':row['state']}
    except (store.Unavailable,DBAPIError) as error:
        return failure(error)
