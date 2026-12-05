"""Root-signed source parents and small authorized historical text pages.

The parent is stored once by Root, after full frozen-input verification. HTTP
verifies one bounded body, not the private producer/context/series. Text tokens
authorize an exact frozen reference for less than retirement's grace; fetching
one fragment never rereads/recomposes the parent or consults operational Texts.
Family promotion still requires its separate independent comparison gate.
"""
import base64
import hashlib
import hmac
import json
import re
import time

from sqlalchemy import func,inspect,select
from sqlalchemy.exc import DBAPIError

from app import console_report_page_tokens as signing
from app import console_completion_texts as texts,console_completion_windows as windows
from app import console_source_completion_watch as watch,console_source_completion_retention as retention
from app import console_source_completion_document as document
from app import console_source_series as series

VERSION=1
FAMILY='source-completion'
SCOPE='ui/'+FAMILY
FIELD='completion_publication'
MAX_BODY=document.MAX_DOCUMENT+360*series.MAX_POINT+16384
PARENT_PURPOSE='raijin.source-completion-parent-v1:'
TEXT_PURPOSE='raijin.source-completion-text-v1:'
TOKEN_SECONDS=900
MAX_TOKEN=8192


class TextPageChanged(ValueError): pass


def _key(connection):
    from app import console_read_models as rm
    row=connection.execute(select(signing.control).where(signing.control.c.id==1)).mappings().first()
    if (not row or row['protocol']!=signing.VERSION or not signing._hex(row['generation'])
            or not signing._hex(row['signing_key'],64)):
        raise rm.ProjectionUnavailable('Assinatura da conclusão indisponível; nenhum reparo iniciado.')
    return row


def _metadata(connection,current,source):
    from app import console_read_models as rm
    table=rm.snapshots
    return connection.execute(select(*(column for column in table.c if column.name!='payload_json')).where(
        table.c.tenant_id==current['tenant_id'],table.c.scope_type==SCOPE,table.c.scope_id==source)).mappings().first()


def _valid_metadata(row,current):
    from app import console_read_models as rm
    return bool(row and row['generation']==current['generation'] and row['contract_version']==rm.CONTRACT_VERSION
        and type(row['version']) is int and 0<row['version']<=current['version'] and row['computed_at'] is not None)


def _binding(connection,current,generation):
    table=watch.dependencies
    return connection.execute(select(table).where(table.c.tenant_id==current['tenant_id'],table.c.generation==generation,
        table.c.entity_type==watch.MARKER,table.c.entity_id==0)).mappings().first()


def publish(connection,current,point,*,frozen_series=None,_historical=False):
    """One paid final Root unit; no implicit catch-up/enrollment at startup."""
    from app import console_read_models as rm,console_completion_frames as frames
    frames._check(connection,current)
    source,generation=point['source_id'],point['generation']
    policy=watch._policy(connection,current,source)
    if _historical:
        from app import console_generation_context as context,console_source_completion_replay as replay
        if context.slot()!=2 or replay._get(connection,current,generation)['state']!='MATCH':
            raise rm.ProjectionUnavailable('Publicação histórica exige candidata reconstruída e comparada.')
    if policy is None or not policy['enabled'] and not _historical: return False
    if not watch._valid(policy,current): raise rm.ProjectionUnavailable('Inscrição de conclusão incompatível.')
    marker=_binding(connection,current,generation)
    if marker is None: return False  # One-shot started before explicit enrollment.
    if not watch._valid_marker(marker,current,generation,source):
        raise rm.ProjectionUnavailable('Ponto sem revisão de insumos coerente.')
    previous=_metadata(connection,current,source)
    if previous and not _valid_metadata(previous,dict(current,version=current['version']+1)):
        raise rm.ProjectionUnavailable('Publicação futura/incompatível preservada.')
    if point['statistics'].get('available') is False and policy['last_generation'] is not None:
        # A manual partial point is diagnostic, not a replacement for the last
        # completed parent. finished() deliberately preserves that old pointer.
        return False
    key=_key(connection)
    statistics=json.loads(rm.dumps(point['statistics']))
    frozen_series=json.loads(rm.dumps(series.result(connection,current,generation) if frozen_series is None else frozen_series))
    if (not isinstance(frozen_series,dict) or frozen_series.get('source_id')!=source
            or not isinstance(frozen_series.get('points'),list) or len(frozen_series['points'])>360):
        raise rm.ProjectionUnavailable('Série da conclusão usa outro ponto/source.')
    for name in ('started_at','completed_at'):
        if frozen_series.get(name) is not None: frozen_series[name]=windows._time(frozen_series[name]).isoformat()
    for item in frozen_series['points']: item['at']=windows._time(item['at']).isoformat()
    if statistics.get('available'):
        for item in statistics['autoscaling']['curve']:
            item['at']=windows._time(item['at']).isoformat()
    stamp=dict(protocol=VERSION,tenant=current['tenant_id'],root_generation=current['generation'],source_id=source,
        generation=generation,source_version=point['source_version'],input_revision=marker['input_revision'],
        sampled_at=windows._time(point['sampled_at']).isoformat(),computed_at=windows._time(point['computed_at']).isoformat(),
        document_checksum=point['checksum'],published_version=current['version']+1,signing_generation=key['generation'],
        payload_sha256=hashlib.sha256(rm.dumps(dict(statistics=statistics,series=frozen_series)).encode('ascii')).hexdigest())
    stamp['signature']=signing._sign(PARENT_PURPOSE+rm.dumps(stamp),key['signing_key'])
    raw=rm.dumps(dict(statistics=statistics,series=frozen_series,**{FIELD:stamp}))
    if len(raw)>MAX_BODY: raise rm.ProjectionUnavailable('Conclusão excede o envelope publicado.')
    # Do not use generic _store(): reading the previous arbitrary Text in
    # order to compare it is unnecessary and would defeat byte admission.
    rm._upsert(connection,rm.snapshots,dict(tenant_id=current['tenant_id'],scope_type=SCOPE,scope_id=source,
        contract_version=rm.CONTRACT_VERSION,generation=current['generation'],version=current['version']+1,
        payload_json=raw,computed_at=point['computed_at']),('tenant_id','scope_type','scope_id'),
        ('contract_version','generation','version','payload_json','computed_at'))
    rm._notify_publication(connection,SCOPE,source,current['version']+1)
    frames._check(connection,current)
    return True


def _verify(connection,current,source,row,payload):
    from app import console_read_models as rm
    try:
        key=_key(connection)
        if not isinstance(payload,dict) or set(payload)!={'statistics','series',FIELD}: raise ValueError('Invalid completion envelope')
        body,stamp=payload['statistics'],payload[FIELD]
        fields={'protocol','tenant','root_generation','source_id','generation','source_version','input_revision','sampled_at',
            'computed_at','document_checksum','published_version','signing_generation','payload_sha256','signature'}
        if (not isinstance(stamp,dict) or set(stamp)!=fields or not isinstance(body,dict)
                or type(body.get('available')) is not bool or type(stamp['protocol']) is not int or stamp['protocol']!=VERSION
                or stamp['tenant']!=current['tenant_id'] or stamp['root_generation']!=current['generation']
                or type(stamp['source_id']) is not int or stamp['source_id']!=source
                or not signing._hex(stamp['generation']) or not signing._hex(stamp['document_checksum'],64)
                or any(type(stamp[name]) is not int or not 0<=stamp[name]<=current['version']
                    for name in ('source_version','input_revision','published_version'))
                or stamp['source_version']>stamp['published_version'] or stamp['published_version']!=row['version']
                or stamp['signing_generation']!=key['generation']
                or windows._time(stamp['sampled_at']) is None or windows._time(stamp['computed_at'])!=windows._time(row['computed_at'])
                or not signing._hex(stamp['payload_sha256'],64)
                or hashlib.sha256(rm.dumps(dict(statistics=body,series=payload['series'])).encode('ascii')).hexdigest()!=stamp['payload_sha256']):
            raise ValueError('Invalid completion identity')
        signed={name:value for name,value in stamp.items() if name!='signature'}
        if not signing._hex(stamp['signature'],64) or not hmac.compare_digest(stamp['signature'],
                signing._sign(PARENT_PURPOSE+rm.dumps(signed),key['signing_key'])): raise ValueError('Invalid completion MAC')
        if body['available']:
            curve=body['autoscaling']['curve']
            if not isinstance(curve,list) or len(curve)>121: raise ValueError('Invalid completion curve')
            for item in curve:
                ref=texts.descriptor(item['text_reference'])
                if ref['source_id']!=source: raise ValueError('Foreign completion text')
        history=payload['series']
        if (not isinstance(history,dict) or type(history.get('source_id')) is not int or history['source_id']!=source
                or not isinstance(history.get('points'),list) or len(history['points'])>360):
            raise ValueError('Invalid completion series')
        return key
    except (ValueError,KeyError,TypeError,OverflowError,RecursionError) as error:
        raise rm.ProjectionUnavailable('Publicação da conclusão incompatível; nenhum cálculo iniciado pelo GET.') from error


def _freshness(connection,current,source,stamp):
    from app import console_read_models as rm
    policy=watch.status(connection,current,source)
    reasons=list(rm._health(current,rm.capture_namespace.oldest(connection,current))['reason_codes'])
    if not policy.get('enabled'): reasons.append('SOURCE_COMPLETION_DISABLED')
    if policy['state']=='INCOMPATIBLE': reasons.append('SOURCE_COMPLETION_INCOMPATIBLE')
    if policy.get('global_invalidation_pending'): reasons.append('SOURCE_GLOBAL_INVALIDATION_PENDING')
    if policy.get('desired_revision')!=stamp['input_revision']: reasons.append('SOURCE_INPUTS_CHANGED')
    if policy['state'] in {'DIRTY','BUILDING','BLOCKED'}: reasons.append('SOURCE_COMPLETION_'+policy['state'])
    reasons.extend(original_pending_reasons(connection,source))
    return reasons,policy


def original_pending_reasons(connection,source):
    """Fixed raw metadata probes shared by source readers; no catch-up/repair."""
    from app import console_source_raw_epochs as raw
    reasons=[]
    if connection.dialect.name=='postgresql':
        try:
            with connection.begin_nested():
                if raw.requested(connection):
                    control=raw._read_control(connection)
                    if control['installed']!=sorted(raw.TRACKED):
                        raise raw.Unavailable('RAW_EPOCH_GUARDS_NOT_READY')
                    if raw.pending(connection,source):reasons.append('SOURCE_ORIGINAL_INPUTS_PENDING')
        except (ValueError,KeyError,TypeError,RecursionError,OverflowError):reasons.append('SOURCE_ORIGINAL_CAPTURE_UNAVAILABLE')
        except DBAPIError as error:
            if error.connection_invalidated:raise
            reasons.append('SOURCE_ORIGINAL_CAPTURE_UNAVAILABLE')
    return reasons


def _freshness_key(policy):
    return {name:policy.get(name) for name in ('protocol','root_generation','enabled','state','desired_revision',
        'last_generation','last_revision','global_invalidation_pending')}


def _text_expiry(connection,current,stamp,at):
    from app import console_read_models as rm
    table=document.documents
    header=connection.execute(select(table.c.protocol,table.c.root_generation,table.c.source_id,table.c.source_version,
        table.c.checksum).where(table.c.tenant_id==current['tenant_id'],table.c.generation==stamp['generation'])).first()
    if header!=(document.VERSION,current['generation'],stamp['source_id'],stamp['source_version'],stamp['document_checksum']):
        raise rm.ProjectionUnavailable('Ponto dos textos históricos ausente/incompatível; nenhuma autorização emitida.')
    intent=connection.execute(select(*(retention.retired.c[name] for name in (
        'protocol','root_generation','source_id','table_contract','not_before'))).where(retention.retired.c.tenant_id==current['tenant_id'],
        retention.retired.c.generation==stamp['generation'])).mappings().first()
    expiry=at+min(TOKEN_SECONDS,retention.GRACE_SECONDS)
    if intent:
        if (intent['protocol']!=retention.VERSION or intent['root_generation']!=current['generation']
                or intent['source_id']!=stamp['source_id'] or intent['table_contract']!=retention.TABLE_CONTRACT):
            raise rm.ProjectionUnavailable('Retenção do ponto incompatível; nenhuma autorização emitida.')
        expiry=min(expiry,int(windows._time(intent['not_before']).timestamp()))
    if expiry<=at: raise rm.ProjectionUnavailable('Ponto em retenção; reabra uma publicação disponível.')
    return expiry


def _token(current,stamp,ref,ordinal,key,at,expiry):
    from app import console_read_models as rm
    # An old parent may be retired immediately after the last read fence.
    # Authorization expires well BEFORE any such point can be collected.
    value=dict(protocol=VERSION,tenant=current['tenant_id'],root_generation=current['generation'],source_id=stamp['source_id'],
        generation=stamp['generation'],source_version=stamp['source_version'],document_checksum=stamp['document_checksum'],
        ordinal=ordinal,reference=ref,signing_generation=key['generation'],issued_at=at,expires_at=expiry)
    raw=rm.dumps(value)
    return base64.urlsafe_b64encode(raw.encode('ascii')).decode().rstrip('=')+'.'+signing._sign(TEXT_PURPOSE+raw,key['signing_key'])


def payload(connection,current,source,*,include_tokens=True):
    from app import main,console_read_models as rm
    if type(source) is not int or not 0<source<2**63: raise LookupError('Source not found')
    if connection.scalar(select(main.Source.id).where(main.Source.id==source)) is None: raise LookupError('Source not found')
    if not rm.scopes.source_allowed(connection,source): raise rm.ProjectionUnavailable('Source fora da cobertura preparada.')
    row=_metadata(connection,current,source)
    if not _valid_metadata(row,current): raise rm.ProjectionUnavailable('Preparando conclusão persistida; nenhum cálculo iniciado.')
    raw=connection.scalar(select(func.substr(rm.snapshots.c.payload_json,1,MAX_BODY+1)).where(
        rm.snapshots.c.tenant_id==current['tenant_id'],rm.snapshots.c.scope_type==SCOPE,rm.snapshots.c.scope_id==source))
    try:
        if not isinstance(raw,str) or len(raw)>MAX_BODY: raise ValueError('Missing/oversized completion parent')
        parent=json.loads(raw,object_pairs_hook=signing._pairs,parse_float=rm._finite_json_float,parse_constant=rm._reject_json_constant)
    except (ValueError,TypeError,RecursionError,OverflowError) as error:
        raise rm.ProjectionUnavailable('Conclusão persistida inválida; nenhum recálculo ou reparo iniciado.') from error
    key=_verify(connection,current,source,row,parent)
    stamp=parent[FIELD]
    reasons,policy=_freshness(connection,current,source,stamp)
    body=parent['statistics']
    if include_tokens and body['available']:
        at=int(rm.now().timestamp())
        expiry=_text_expiry(connection,current,stamp,at) if body['autoscaling']['curve'] else at
        for ordinal,item in enumerate(body['autoscaling']['curve']):
            ref=item['text_reference']
            item['text_pages']=dict(token=_token(current,stamp,ref,ordinal,key,at,expiry),parts=ref['parts'],chars=ref['chars'],expires_at=expiry)
    info=dict(availability='STALE' if reasons else 'AVAILABLE',reason_codes=list(dict.fromkeys(reasons)),
        contract_version=VERSION,generation=current['generation'],version=row['version'],computed_at=row['computed_at'],
        sampled_at=stamp['sampled_at'],data_generation=stamp['generation'],input_revision=stamp['input_revision'])
    latest=rm.state(connection);after=_metadata(connection,latest,source)
    after_reasons,after_policy=_freshness(connection,latest,source,stamp)
    if ((latest['tenant_id'],latest['generation'])!=(current['tenant_id'],current['generation'])
            or not _valid_metadata(after,latest) or after['version']!=row['version'] or after['computed_at']!=row['computed_at']
            or dict(_key(connection))!=dict(key) or _freshness_key(policy)!=_freshness_key(after_policy)
            or set(reasons)!=set(after_reasons)
            or connection.scalar(select(main.Source.id).where(main.Source.id==source)) is None):
        raise rm.ProjectionUnavailable('Referência da conclusão mudou; reabra o relatório sem recálculo.')
    return dict(body,**{FIELD:stamp},read_model=info,throughput=parent['series'])


def _decode_token(connection,current,source,token):
    from app import console_read_models as rm
    try:
        if not isinstance(token,str) or not 1<=len(token)<=MAX_TOKEN or not re.fullmatch(r'[A-Za-z0-9_-]+\.[0-9a-f]{64}',token):
            raise ValueError('Invalid text token')
        encoded,mac=token.split('.')
        raw=base64.b64decode(encoded+'='*((-len(encoded))%4),altchars=b'-_',validate=True).decode('ascii')
        value=json.loads(raw,object_pairs_hook=signing._pairs,parse_constant=rm._reject_json_constant)
        fields={'protocol','tenant','root_generation','source_id','generation','source_version','document_checksum','ordinal',
            'reference','signing_generation','issued_at','expires_at'}
        key=_key(connection);at=int(rm.now().timestamp())
        if (not isinstance(value,dict) or set(value)!=fields or raw!=rm.dumps(value)
                or type(value['protocol']) is not int or value['protocol']!=VERSION
                or type(value['source_id']) is not int or value['source_id']!=source
                or value['tenant']!=current['tenant_id'] or value['root_generation']!=current['generation']
                or value['signing_generation']!=key['generation'] or not signing._hex(value['generation'])
                or not signing._hex(value['document_checksum'],64)
                or type(value['source_version']) is not int or not 0<=value['source_version']<=current['version']
                or type(value['ordinal']) is not int or not 0<=value['ordinal']<121
                or any(type(value[name]) is not int for name in ('issued_at','expires_at'))
                or not value['issued_at']<=at<value['expires_at']
                or not 0<value['expires_at']-value['issued_at']<=min(TOKEN_SECONDS,retention.GRACE_SECONDS)
                or not hmac.compare_digest(mac,signing._sign(TEXT_PURPOSE+raw,key['signing_key']))):
            raise ValueError('Expired/changed completion text authorization')
        ref=texts.descriptor(value['reference'])
        if ref['source_id']!=source: raise ValueError('Foreign completion text')
        return value,key
    except (ValueError,TypeError,KeyError,OverflowError,RecursionError,UnicodeError) as error:
        raise TextPageChanged('Autorização do texto expirou ou mudou; reabra o mesmo relatório.') from error


def text_part(connection,current,source,token,part):
    from app import console_read_models as rm,main
    if type(source) is not int or not 0<source<2**63: raise LookupError('Source not found')
    if (not rm.route_enabled(connection,FAMILY,source,fallback_global=False)
            or not rm.scopes.source_allowed(connection,source)):
        raise rm.ProjectionUnavailable('Leitura da conclusão não promovida; nenhum cálculo iniciado.')
    if connection.scalar(select(main.Source.id).where(main.Source.id==source)) is None: raise LookupError('Source not found')
    value,key=_decode_token(connection,current,source,token)
    ref=value['reference']
    if type(part) is not int or not 0<=part<ref['parts']: raise TextPageChanged('Parte fora do texto autorizado.')
    table=document.documents
    def header():
        return connection.execute(select(table.c.protocol,table.c.root_generation,table.c.source_id,table.c.source_version,
            table.c.checksum).where(table.c.tenant_id==current['tenant_id'],table.c.generation==value['generation'])).first()
    expected=(document.VERSION,current['generation'],source,value['source_version'],value['document_checksum'])
    if header()!=expected: raise rm.ProjectionUnavailable('Ponto histórico da conclusão ausente/incompatível; preservado.')
    texts.pinned(connection,ref,batch_id=ref['batch_id'],source_id=source,wave_id=ref['wave_id'])
    body,checksum=texts.part(connection,ref,part)
    latest=rm.state(connection)
    if ((latest['tenant_id'],latest['generation'])!=(current['tenant_id'],current['generation']) or header()!=expected
            or dict(_key(connection))!=dict(key) or not rm.route_enabled(connection,FAMILY,source,fallback_global=False)
            or not rm.scopes.source_allowed(connection,source)
            or connection.scalar(select(main.Source.id).where(main.Source.id==source)) is None):
        raise TextPageChanged('Ponto/política mudou durante a leitura; reabra o relatório.')
    return dict(body=body,checksum=checksum,part=part,parts=ref['parts'],chars=ref['chars'],
        generation=value['generation'],signature=ref['signature'])


def read(session,source):
    from app import console_read_models as rm,console_read_panels as panels
    from fastapi import HTTPException
    if panels.current(session) is not None or session.info.get('console_projection_validation'): return None
    if type(source) is not int or not 0<source<2**63: raise HTTPException(status_code=404,detail='Source not found')
    connection=session.connection()
    if not inspect(connection).has_table(rm.control.name): return None
    if not rm.route_enabled(connection,FAMILY,source,fallback_global=False): return None
    try:
        result=payload(connection,rm.state(connection),source)
        panels.note_http_read(result['read_model'])
        return result
    except LookupError as error: raise HTTPException(status_code=404,detail='Source not found') from error
    except rm.ProjectionUnavailable as error:
        raise HTTPException(status_code=503,detail=str(error),headers={'Retry-After':'5'}) from error


def configure_reader(engine,source,*,promote=False,demote=False):
    """Explicit exact-source rollout after a CURRENT independent full MATCH."""
    from app import console_read_models as rm,console_wave_report_gate as admission,main
    rm.generation_context.require_active()
    if type(source) is not int or not 0<source<2**63 or type(promote) is not bool or type(demote) is not bool or promote and demote:
        raise ValueError('An exact source and rollout action are required')
    with admission._writer(engine) as connection:
        if connection.scalar(select(main.Source.id).where(main.Source.id==source)) is None: raise ValueError('Source not found')
        current=rm.state(connection)
        if demote:
            admission._write_flag(connection,current,FAMILY,source,False)
            return dict(family=FAMILY,scope_id=source,enabled=False,promoted=False)
        from app import console_source_completion_reference as reference
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+admission.WRITER_SECONDS)
        if not inspect(connection).has_table(reference.jobs.name):
            raise rm.ProjectionUnavailable('Comparação independente integral no mesmo ponto é obrigatória; nenhuma leitura promovida.')
        result=reference.status(connection,current,source)
        if not (result.get('matches') and result.get('original_fence_complete') and result.get('independent_comparison_complete')):
            raise rm.ProjectionUnavailable('Comparação independente integral no mesmo ponto não está corrente; nenhuma leitura promovida.')
        job=reference._decode(reference._row(connection,current,source),current)
        reference._point(connection,current,job)
        # Bounded, byte-admitted exact signed parent, never a native scan.
        reference.reference_report._parent(reference,connection,current,job,reserve=0)
        if promote:admission._write_flag(connection,current,FAMILY,source,True,verified=True)
        reference._point(connection,current,job)
        active=rm.route_enabled(connection,FAMILY,source,fallback_global=False)
        return dict(family=FAMILY,scope_id=source,enabled=active,promoted=promote,
            matches=True,original_fence_complete=True,independent_comparison_complete=True,
            reference_request_id=job['request_id'],closure_execution_id=job['reference']['raw_fence']['closure']['execution_id'])
