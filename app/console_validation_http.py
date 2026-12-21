"""Local evidence reads and explicit, admitted administrative probes.

The caller holds the HTTP maintenance operation for the entire probe. Only
short claim/finalize transactions surround SDK IO; an interrupted RUNNING
record never causes GET/startup/retry of the same intent to replay probes.
"""
from fastapi import HTTPException
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from starlette.responses import JSONResponse

from app import console_validation_evidence as evidence


def _engine():
    from app import main
    return main.SessionLocal.kw['bind']


def _project(connection, kind, scope_id):
    evidence.key(kind, scope_id)
    if kind=='readiness' and scope_id and connection.scalar(text(
            'SELECT id FROM migration_projects WHERE id=:id'), {'id':scope_id}) is None:
        raise HTTPException(404, 'Projeto não encontrado.')


def _failure(code='VALIDATION_TEMPORARILY_UNAVAILABLE', status=503):
    return JSONResponse(status_code=status, content={'code':code,
        'detail':'A validação não foi confirmada. Consulte o último resultado; nenhuma retomada é automática.'})


def latest(kind, scope_id):
    try:
        with evidence.transaction(_engine(), readonly=True) as c:
            _project(c,kind,scope_id)
            return evidence.read(c,kind,scope_id)
    except evidence.Unavailable:
        return _failure('VALIDATION_EVIDENCE_UNAVAILABLE')
    except DBAPIError:
        return _failure()


def validate(kind, scope_id, request_key, request):
    from app import main
    principal=getattr(request.state,'console_principal',None)
    actor=int(principal['id']) if principal else 0
    engine=_engine()
    try:
        with evidence.probe_lock(engine) as owner:
            if owner is None:
                return _failure('VALIDATION_PROBE_BUSY',409)
            with evidence.transaction(engine) as c:
                _project(c,kind,scope_id)
                claimed=evidence.claim(c,kind,scope_id,request_key,actor)
                if not claimed:
                    return evidence.read(c,kind,scope_id)
            try:
                if kind=='readiness':
                    with main.SessionLocal() as session:
                        result=main.collect_oci_readiness(project_id=scope_id or None,session=session)
                else:
                    result=main.collect_oci_iam_preflight()
                if not owner():
                    raise evidence.Unavailable('VALIDATION_FENCE_CHANGED')
                with evidence.transaction(engine) as c:
                    evidence.complete(c,kind,scope_id,request_key,actor,result)
                    response=evidence.read(c,kind,scope_id)
                # Only this response, after a confirmed explicit probe, can
                # describe validation as current. Stored reads remain historical.
                response['evidence']['current_validation']=True
                return response
            except Exception as error:
                # Preserve the previous successful body. Never store SDK/SQL,
                # Vault content or arbitrary exceptions in the evidence/error.
                known={'VALIDATION_RESULT_TOO_LARGE','VALIDATION_STORAGE_FULL','VALIDATION_FENCE_CHANGED'}
                code=str(error) if isinstance(error,evidence.Unavailable) and str(error) in known else 'VALIDATION_PROBE_FAILED'
                with evidence.transaction(engine) as c:
                    evidence.fail(c,kind,scope_id,request_key,actor,code)
                return _failure(code)
    except evidence.Unavailable:
        return _failure('VALIDATION_EVIDENCE_UNAVAILABLE')
    except DBAPIError:
        return _failure()
