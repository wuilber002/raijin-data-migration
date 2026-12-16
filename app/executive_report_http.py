"""ADMIN/CSRF report commands; PAR validation never echoes secret input."""
from fastapi import APIRouter,Request,Query
from pydantic import BaseModel,ConfigDict,Field
from sqlalchemy import select,text,func
from sqlalchemy.exc import DBAPIError,IntegrityError
from starlette.responses import JSONResponse,Response
from app import executive_report_store as store,executive_exports as exports,executive_par as par
from app import executive_automation_http as shared,executive_automation_store as legacy
from app import console_read_admission as admission
from app.executive_cron import Invalid as InvalidCron


class ReportRoute(shared.AutomationRoute):body_limit=16384


router=APIRouter(prefix='/api/admin/executive-report-configurations',route_class=ReportRoute)


class Draft(BaseModel):
    model_config=ConfigDict(extra='forbid',strict=True)
    revision:int|None=Field(default=None,ge=1,le=2**63-1)
    name:str=Field(min_length=1,max_length=120)
    export_filename:str=Field(min_length=1,max_length=250)
    project_ids:list[int]=Field(min_length=1,max_length=store.MAX_PROJECTS)
    cron:str=Field(min_length=1,max_length=160)
    timezone:str=Field(min_length=1,max_length=80)
    prefix:str=Field(min_length=1,max_length=512)
    enabled:bool
    par_url:str|None=Field(default=None,min_length=1,max_length=3500)
    confirm_replace:bool=False


class Toggle(shared.Command):enabled:bool


def failure(error):
    if isinstance(error,IntegrityError):return JSONResponse(status_code=409,content={'code':'REPORT_NAME_OR_TARGET_CONFLICT',
        'detail':'Já existe uma configuração com esse nome ou arquivo no mesmo destino. Nada foi alterado.'})
    if isinstance(error,store.Unavailable):
        messages={'PAR_NOT_CONFIGURED':'Configure uma PAR antes de ativar a agenda. O export manual local não exige PAR.',
            'REPORT_UPLOAD_IN_PROGRESS':'Aguarde o envio em andamento terminar antes de alterar ou excluir a configuração.',
            'REPORT_CONFIG_CHANGED':'A configuração mudou. Atualize a lista e revise os dados antes de tentar novamente.',
            'REPORT_REQUEST_STALE':'Este pedido pertence à revisão anterior. Solicite um novo export para a configuração atual.',
            'REPORT_FILE_NOT_READY':'O arquivo solicitado ainda não está disponível. Acompanhe o processamento.',
            'REPORT_TARGET_CONFLICT':'Esse arquivo já é utilizado pela automação anterior no mesmo destino.',
            'REPORT_CONFIG_LIMIT':'Limite de 16 configurações atingido. Remova uma configuração que não utiliza mais.',
            'REPORT_PROJECTS_INVALID':'Selecione entre 1 e 500 projetos válidos, sem repetições.',
            'REPORT_PROJECT_NOT_FOUND':'Um projeto selecionado não existe mais. Atualize a lista de projetos.',
            'REPORT_NAME_INVALID':'Use um nome de 1 a 120 caracteres, sem quebras de linha ou caracteres de controle.',
            'REPORT_FILENAME_INVALID':'Use um nome de arquivo com até 180 caracteres antes de .csv, sem caminhos ou barras.'}
        return JSONResponse(status_code=404 if str(error)=='REPORT_NOT_FOUND' else 409,
            content={'code':str(error),'detail':messages.get(str(error),'Confira os campos. Nenhuma alteração foi confirmada.')})
    return shared.failure(error)


ERRORS=(store.Unavailable,par.Invalid,InvalidCron,DBAPIError)


@router.get('/projects')
def catalog(managed_read:bool=False):
    try:
        with exports.transaction(shared.engine(),readonly=True) as c:
            if managed_read and not admission.try_admit(c,'executive-report-catalog'):
                return admission.pending()
            rows=list(c.execute(text('SELECT id,name,archived_at FROM migration_projects ORDER BY name,id LIMIT 5001')).mappings())
            if len(rows)>5000:raise store.Unavailable('REPORT_PROJECT_CATALOG_LIMIT')
            return {'items':[dict(row) for row in rows]}
    except ERRORS as error:return failure(error)


@router.get('')
def configurations(managed_read:bool=False):
    try:
        with exports.transaction(shared.engine(),readonly=True,coherent=True) as c:
            if managed_read and not admission.try_admit(c,'executive-report-configurations'):
                return admission.pending()
            rows=c.execute(select(*store.CONFIG_FIELDS).order_by(store.configs.c.name_key,store.configs.c.id).limit(store.MAX_CONFIGS)).mappings()
            return {'items':[store.public(c,row) for row in rows],'limit':store.MAX_CONFIGS,'legacy_enabled':bool(legacy.current(c)['enabled'])}
    except ERRORS as error:return failure(error)


def save(payload,request,identity=None):
    try:
        from app.main import password
        if identity and payload.revision is None:raise store.Unavailable('REPORT_CONFIG_CHANGED')
        if not identity and payload.revision is not None:raise store.Unavailable('REPORT_REQUEST_INVALID')
        with exports.transaction(shared.engine()) as c:
            result=store.save(c,identity=identity,**payload.model_dump(),actor=shared.actor(request),cipher=par.Cipher(password))
            shared.audit(c,request,'REPORT_SAVED',configuration_id=result['id'],revision=result['revision'])
            return result
    except ERRORS as error:return failure(error)


@router.post('',status_code=201)
def create(payload:Draft,request:Request):return save(payload,request)


@router.post('/{identity}')
def edit(identity:str,payload:Draft,request:Request):return save(payload,request,identity)


@router.post('/{identity}/enabled')
def toggle(identity:str,payload:Toggle,request:Request):
    try:
        with exports.transaction(shared.engine()) as c:
            result=store.set_enabled(c,identity,payload.revision,payload.enabled,actor=shared.actor(request))
            shared.audit(c,request,'REPORT_ENABLED',configuration_id=identity,enabled=payload.enabled);return result
    except ERRORS as error:return failure(error)


@router.post('/{identity}/par/remove')
def remove_par(identity:str,payload:shared.Remove,request:Request):
    try:
        with exports.transaction(shared.engine()) as c:
            result=store.remove_par(c,identity,payload.revision,actor=shared.actor(request))
            shared.audit(c,request,'REPORT_PAR_REMOVED',configuration_id=identity);return result
    except ERRORS as error:return failure(error)


@router.delete('/{identity}')
def delete(identity:str,payload:shared.Remove,request:Request):
    try:
        with exports.transaction(shared.engine()) as c:
            store.delete(c,identity,payload.revision)
            shared.audit(c,request,'REPORT_DELETED',configuration_id=identity);return {'deleted':True}
    except ERRORS as error:return failure(error)


@router.post('/{identity}/export',status_code=202)
def export(identity:str,payload:shared.Intent,request:Request):
    try:
        with exports.transaction(shared.engine()) as c:
            job=store.enqueue(c,identity,payload.revision,payload.request_key)
            shared.audit(c,request,'REPORT_REQUESTED',configuration_id=identity,job_id=job['id']);return legacy.dated(job)
    except ERRORS as error:return failure(error)


@router.get('/{identity}/download')
def download(identity:str,sequence:int=Query(ge=1,le=2**63-1)):
    try:
        with exports.transaction(shared.engine(),readonly=True,coherent=True) as c:
            cfg=store.current(c,identity)
            if cfg['file_revision']!=cfg['revision'] or cfg['file_sequence']!=sequence:raise store.Unavailable('REPORT_FILE_NOT_READY')
            body=c.scalar(select(func.substr(store.configs.c.file_body,1,store.MAX_BODY+1)).where(store.configs.c.id==identity))
            if body is None or len(body)!=cfg['file_size'] or len(body)>store.MAX_BODY:raise store.Unavailable('REPORT_FILE_NOT_READY')
            import hashlib
            if hashlib.sha256(body).hexdigest()!=cfg['file_sha256']:raise store.Unavailable('REPORT_ARTIFACT_INVALID')
            return Response(bytes(body),media_type='text/csv; charset=utf-8',headers={'Content-Disposition':'attachment; filename="'+cfg['filename']+'"',
                'Cache-Control':'no-store','X-Content-Type-Options':'nosniff'})
    except ERRORS as error:return failure(error)
