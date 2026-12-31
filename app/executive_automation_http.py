"""ADMIN/CSRF commands; GET never generates, uploads or exposes PAR secrets."""
import json
from fastapi import APIRouter, Query, Request
from fastapi.exceptions import RequestValidationError
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError
from starlette.responses import JSONResponse

from app import executive_exports as exports, executive_automation_store as store, executive_par as par
from app.console_export_http import ExportRoute
from app.executive_cron import Invalid as InvalidCron
from app.schedule_engine import Schedule, DiscoverySchedule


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
    confirm:bool

    @field_validator('confirm')
    @classmethod
    def approved(cls,value):
        if value is not True:
            raise ValueError('Explicit confirmation required')
        return value


class Intent(Command):
    request_key:str=Field(pattern='^[0-9a-f]{32}$')


class Probe(Intent):
    confirm_write:bool

    @field_validator('confirm_write')
    @classmethod
    def approved(cls,value):
        if value is not True:
            raise ValueError('Explicit write confirmation required')
        return value


def engine():
    from app.main import SessionLocal
    return SessionLocal.kw['bind']


def actor(request):
    from app import main
    return int(main.console_principal(request)['id']) if main.web_auth_settings.enabled else 0


def audit(c,request,kind,**detail):
    from app import main
    principal=main.console_principal(request) if main.web_auth_settings.enabled else {}
    c.execute(main.ConsoleAuthAuditEvent.__table__.insert().values(
        actor_user_id=principal.get('id'),actor_username=principal.get('username'),
        event_type='EXECUTIVE_AUTOMATION_'+kind,target='executive-csv',
        result='SUCCEEDED',detail_json=json.dumps(detail,sort_keys=True,separators=(',',':'))))


def failure(error):
    if isinstance(error,DBAPIError):
        return JSONResponse(status_code=503,content={'code':'AUTOMATION_TEMPORARILY_UNAVAILABLE',
            'detail':'Tente novamente com o mesmo pedido; nenhum segredo é exibido.'})
    if isinstance(error,InvalidCron):
        return JSONResponse(status_code=422,content={'code':str(error),
            'detail':'Use um cron numérico de cinco campos, com intervalo mínimo de 15 minutos, e um fuso IANA válido.'})
    return JSONResponse(status_code=409,content={'code':str(error),
        'detail':'A automação não está disponível nesse estado. Confira a configuração e atualize a tela.'})


def _revision(c,value):
    row=store.current(c,locked=True)
    if row['revision']!=value:
        raise store.Unavailable('AUTOMATION_CONFIG_CHANGED')
    return row


@router.get('/preview')
def preview(cron:str=Query(min_length=1,max_length=160),timezone:str=Query(min_length=1,max_length=80),
            discovery:bool=False):
    """Validate the draft before saving. No database writes, capture or cloud."""
    try:
        if discovery:
            schedule=DiscoverySchedule(cron,timezone)
            return {'cron':schedule.expression,'timezone':timezone,'next_occurrences':schedule.upcoming(exports.now(),3)}
        schedule=Schedule(cron,timezone)
        return {'cron':schedule.expression,'timezone':timezone,'next_occurrences':schedule.upcoming(exports.now())}
    except InvalidCron as error:
        if discovery:
            return JSONResponse(status_code=422, content={'code':str(error),'detail':'P0_INVALID_SCHEDULE'})
        return failure(error)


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
            rows=[store.dated(row) for row in c.execute(query.order_by(store.work.c.project_id).limit(51)).mappings()]
            ids=[row['project_id'] for row in rows[:50] if row['project_id']]
            names={}
            if ids:
                from sqlalchemy import bindparam
                names=dict(c.execute(text('SELECT id,name FROM migration_projects WHERE id IN :ids')
                    .bindparams(bindparam('ids',expanding=True)),{'ids':ids}).all())
            for row in rows[:50]:
                row['project_removed']=row['project_id']!=0 and row['project_id'] not in names
                row['project_name']='Teste de acesso' if row['project_id']==0 else names.get(row['project_id'],'Projeto removido')
                end=exports.now() if row['state'] in store.ACTIVE else exports.utc(row['updated_at'])
                row['duration_seconds']=max(0,int((end-exports.utc(row['created_at'])).total_seconds()))
            cycle=c.execute(select(store.cycles).order_by(store.cycles.c.created_at.desc(),store.cycles.c.id.desc())
                .limit(1)).mappings().first()
            return {'config':cfg,'items':rows[:50],'next_cursor':rows[49]['project_id'] if len(rows)>50 else None,
                'cycle':store.dated(cycle) if cycle else None}
    except (store.Unavailable,DBAPIError) as error:
        return failure(error)


@router.post('/settings')
def configure(payload:Settings,request:Request):
    try:
        with exports.transaction(engine()) as c:
            result=store.configure(c,**payload.model_dump(),actor=actor(request))
            audit(c,request,'SETTINGS',revision=result['revision'],enabled=result['enabled'])
            return result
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
            result=store.save_par(c,revision=payload.revision,encrypted=encrypted,actor=actor(request))
            audit(c,request,'PAR_SAVED',revision=result['revision'])
            return result
    except (store.Unavailable,par.Invalid,DBAPIError) as error:
        return failure(error)


@router.post('/par/remove')
def remove_par(payload:Remove,request:Request):
    try:
        with exports.transaction(engine()) as c:
            result=store.save_par(c,revision=payload.revision,encrypted=None,actor=actor(request))
            audit(c,request,'PAR_REMOVED',revision=result['revision'])
            return result
    except (store.Unavailable,DBAPIError) as error:
        return failure(error)


@router.post('/run',status_code=202)
def run(payload:Intent,request:Request):
    try:
        with exports.transaction(engine()) as c:
            _revision(c,payload.revision)
            result=store.start_cycle(c,owner=actor(request),request_key=payload.request_key)
            audit(c,request,'REQUESTED',cycle_id=result['id'])
            return result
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
            audit(c,request,'TEST_REQUESTED',sequence=row['sequence'])
            return {'project_id':0,'sequence':row['sequence'],'state':row['state']}
    except (store.Unavailable,DBAPIError) as error:
        return failure(error)
