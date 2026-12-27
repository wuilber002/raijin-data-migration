"""Correlatable failures without request bodies, SQL, URLs or exception text."""
from collections import deque
from datetime import datetime, timezone
import json
import os
import re
import time
import uuid
from threading import Lock

_errors = deque(maxlen=200)
_lock = Lock()
_instance = uuid.uuid4().hex


def _resource_ids(params):
    return {key: int(value) for key, value in params.items()
            if key in ('source_id', 'wave_id', 'task_id', 'configuration_id', 'project_id')
            and re.fullmatch(r'[0-9]{1,19}', str(value)) and 0 < int(value) < 2**63}


def _rss():
    try:
        with open('/proc/self/statm', 'rb') as stream:
            return int(stream.read(256).split()[1]) * os.sysconf('SC_PAGE_SIZE')
    except (OSError, ValueError, IndexError, AttributeError):
        return None


def boundary(phase, request_id, *, template=None, scope=None, started=None):
    """Write before execution: SIGKILL cannot run a finally block or flush a buffer."""
    try:
        event = dict(at=datetime.now(timezone.utc).isoformat(), phase=phase, instance=_instance,
                     request_id=request_id, rss_bytes=_rss())
        if scope is not None:
            event.update(path=template, method=scope['method'], resource_ids=_resource_ids(scope['path_params']))
        if started is not None:
            event['elapsed_ms'] = round((time.monotonic()-started)*1000, 2)
        os.write(1, ('HTTP_ACTIVITY '+json.dumps(event, separators=(',', ':'))+'\n').encode())
    except (OSError, ValueError, KeyError, TypeError):
        # Loss of the journal must never prevent admission or completion.
        pass


def record(request, status_code, elapsed_ms, request_id, error=None):
    route = request.scope.get('route')
    path = getattr(route, 'path', '/api/[unmatched]')
    sample = dict(at=datetime.now(timezone.utc).isoformat(), request_id=request_id,
        method=request.method, path=path, status_code=status_code, elapsed_ms=elapsed_ms,
        resource_ids=_resource_ids(request.path_params))
    sample.update(getattr(request.state, 'diagnostic_error', {}))
    if error is not None:
        sample['exception_type'] = type(error).__name__[:80]
        original = getattr(error, 'orig', None)
        code = getattr(original, 'sqlstate', None) or getattr(original, 'pgcode', None)
        if isinstance(code,str) and re.fullmatch('[0-9A-Z]{5}',code):
            sample['sqlstate'] = code
    with _lock:
        _errors.append(sample)
    # Durable via the existing bounded host journal/collector, unlike the
    # in-memory ring. Never print the exception, detail, bind values or input.
    try:
        os.write(1, ('HTTP_DIAGNOSTIC '+json.dumps(sample, separators=(',',':'))+'\n').encode())
    except OSError:
        pass


def snapshot():
    with _lock:
        values = list(_errors)
    return dict(available=True, capacity=200, samples=values,
        persistence='Process-local ring; HTTP_DIAGNOSTIC journal entries survive API restarts.',
        note='Handled errors expose only code/type/location, never raw input or provider detail.')


async def database_exception(request, error):
    """Only classify a managed read; never turn a write failure into a retry."""
    from fastapi.responses import JSONResponse
    route = request.scope.get('route')
    params = getattr(getattr(route, 'dependant', None), 'query_params', ())
    preview = (request.method == 'POST' and getattr(route, 'path', None)
               == '/api/sources/{source_id}/waves/prioritized-import/preview')
    if ((request.method != 'GET' and not preview) or not any(field.alias == 'managed_read' for field in params)
            or request.query_params.get('managed_read', '').lower() not in {'1','true','yes','on','y','t'}):
        raise error
    original = error.orig
    state = getattr(original, 'sqlstate', None) or getattr(original, 'pgcode', None)
    if state != '57014' and not (preview and state == '55P03'):
        raise error
    # 57014 includes user cancellation. Inspect only the driver's primary
    # diagnostic, not query text, parameters or the wrapped exception.
    primary = getattr(getattr(original, 'diag', None), 'message_primary', '') or ''
    if state == '55P03':
        code = 'DATABASE_READ_LOCK_TIMEOUT'
        detail = 'O banco não liberou os dados no prazo. Solicite a prévia novamente.'
    elif 'statement timeout' in primary.lower():
        code = 'DATABASE_READ_TIMEOUT'
        detail = 'A consulta excedeu o limite de tempo do banco de dados. Tente atualizar novamente.'
    else:
        code = 'DATABASE_READ_CANCELED'
        detail = 'A consulta foi cancelada no banco de dados. Tente atualizar novamente.'
    request.state.diagnostic_error = dict(exception_type=type(error).__name__, sqlstate=state, error_code=code)
    return JSONResponse(status_code=503, content={'code':code, 'detail':detail},
                        headers={'X-Raijin-Error-Code':code, 'Cache-Control':'no-store'})


async def http_exception(request, error):
    from fastapi.exception_handlers import http_exception_handler
    evidence = dict(exception_type=type(error).__name__)
    detail = error.detail
    if isinstance(detail,dict) and isinstance(detail.get('code'), str) and re.fullmatch('[A-Z][A-Z0-9_]{0,79}', detail['code']):
        evidence['error_code'] = detail['code']
    elif isinstance(detail,str):
        # Historical import endpoints return human text, sometimes interpolated
        # with bucket/key values. Classify known templates; never copy detail.
        templates = (
            (r'Line ([0-9]+) must use the s3://bucket/key format', 'IMPORT_URI_FORMAT'),
            (r'Line ([0-9]+) must identify one S3 object', 'IMPORT_OBJECT_REQUIRED'),
            (r"Line ([0-9]+) belongs to bucket .*", 'IMPORT_BUCKET_MISMATCH'),
            (r'The import exceeds the safety limit of .*', 'IMPORT_TOO_MANY_OBJECTS'),
            (r'The import contains no S3 object URIs', 'IMPORT_EMPTY'),
            (r'Storage class .* is not available in the current source discovery', 'STORAGE_CLASS_UNAVAILABLE'))
        for pattern,code in templates:
            match = re.fullmatch(pattern,detail)
            if match:
                evidence['error_code'] = code
                if match.lastindex and len(match[1])<=9:
                    evidence['input_line'] = int(match[1])
                break
    request.state.diagnostic_error = evidence
    return await http_exception_handler(request,error)


async def validation_exception(request, error):
    from fastapi.exception_handlers import request_validation_exception_handler
    # A Pydantic loc can contain attacker-controlled map keys. Retain only
    # known input field names, never arbitrary labels, msg, ctx or input.
    fields = {'body','query','path','source_id','wave_id','project_id','configuration_id',
        'content','max_bytes','restore_days','storage_class','accept_missing',
        'missing_report_id','discovery_draft_id','revision','start_at','end_at'}
    request.state.diagnostic_error = dict(exception_type='RequestValidationError',
        validation=[dict(type=item['type'] if re.fullmatch('[a-z0-9_.]{1,80}',item['type']) else 'other',
            location=[part if part in fields else '[field]' for part in item.get('loc',()) if isinstance(part,str)])
            for item in error.errors()[:12]])
    return await request_validation_exception_handler(request,error)
