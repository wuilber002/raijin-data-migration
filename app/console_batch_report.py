"""Private report diagnostics from complete applied Batch evidence.

This is not the operational decision helper or a public reader promotion.
Root's report builder may compose one bounded reason page only after proving
capture/cohort/recovery coverage. HTTP reads never establish that coverage.
"""

import json

from sqlalchemy import func,select

from app import console_batch_results as results,console_batch_reasons as reasons
from app import restore_diagnostics as kernel
from app import console_report_page_tokens as tokens

MAX_PACKET=16384


def continuation(connection,current,attempt,cursor,*,limit=50):
    """Read persisted detail rows only; caller enforces auth/report publication.

    A signed Root-issued cursor proves the original coverage check; matching
    epochs prove that evidence is still unchanged. Do not invoke the builder,
    operational fold or any recovery job from a continuation request.
    """
    results._identity(attempt)
    if type(limit) is not int or not 1<=limit<=reasons.READ_PAGE:
        raise ValueError('Invalid Batch report page size')
    stamp=tokens.fingerprint(connection,current,attempt)
    key=tokens.signing_key(connection)
    position=tokens.resume(cursor,stamp,key=key)
    from app import console_read_models as rm
    try:
        body=reasons.page(connection,current['tenant_id'],attempt,after=position,limit=limit)
    except (ValueError,TypeError,RecursionError) as error:
        raise rm.ProjectionUnavailable('Motivos persistidos indisponíveis; nenhum recálculo foi iniciado.') from error
    if tokens.fingerprint(connection,rm.state(connection),attempt)!=stamp:
        raise tokens.PageChanged('A evidência mudou durante a leitura; recarregue seus motivos.')
    return dict(attempt_id=attempt,items=body['items'],next=tokens.encode(stamp,body['next'],key=key))


def _current(view,attempt):
    from app import console_read_models as rm,console_read_panels as panels
    if panels.current(view.session) is not view:
        raise RuntimeError('Batch report requires the private builder context')
    current=rm.state(view.connection)
    if (current['tenant_id']!=view.tenant or current['state']!='SHADOW' or not current['baseline_complete']
            or not current['capture_enabled'] or not rm.facts.ready(view.connection,view.tenant)
            or rm.batch_driver.checkpoint(view.connection,current) is None
            or not rm.batch_activation.ready(view.connection,current)
            or rm.batch_driver.pending(view.connection,current)):
        raise rm.ProjectionUnavailable('Diagnóstico Batch aguardando captura e recuperação completas.')
    # A generic parent packet can still be pending after its Batch owner hint.
    # Do not combine newly reconciled counters with an older applied owner.
    if any(rm.capture_namespace.pending(view.connection,view.tenant,entity_type=kind)
            for kind in ('restore_attempts','waves')):
        raise rm.ProjectionUnavailable('Diagnóstico Batch aguardando metadados da mesma revisão.')
    raw=view.connection.scalar(select(func.substr(rm.ledger.c.payload_json,1,MAX_PACKET+1)).where(
        rm.ledger.c.tenant_id==view.tenant,rm.ledger.c.entity_type=='restore_attempts',rm.ledger.c.entity_id==attempt))
    try:
        if not isinstance(raw,str) or len(raw)>MAX_PACKET:
            raise ValueError('Missing applied Batch attempt')
        packet=json.loads(raw)
        if not isinstance(packet,dict):raise ValueError('Invalid applied Batch attempt')
        wave=results._identity(packet.get('w'))
        if not rm.scopes.covers_reader(view.connection,'wave',wave):
            raise ValueError('Batch attempt is outside the prepared cohort')
    except (ValueError,TypeError,RecursionError) as error:
        raise rm.ProjectionUnavailable('Diagnóstico Batch sem cobertura comprovada da tentativa.') from error
    return current


def page(view,attempt,*,after=None,limit=50):
    """Exact full counters/summary plus <=100 reasons, explicitly paginated.

    Absence becomes zero ONLY after the independent input coverage fence.
    The summary always uses the leading reason, including continuation pages;
    a page's smaller count must never become the effective accepted total.
    """
    from app import console_read_models as rm
    results._identity(attempt)
    if type(limit) is not int or not 1<=limit<=reasons.READ_PAGE:
        raise ValueError('Invalid Batch report page size')
    current=_current(view,attempt)
    stamp=tokens.fingerprint(view.connection,current,attempt)
    signing_key=tokens.signing_key(view.connection)
    position=tokens.resume(after,stamp,key=signing_key) if after is not None else None
    try:
        totals=results.counts(view.connection,view.tenant,attempt)
        refs=rm.batch_recovery.references
        has_members=view.connection.execute(select(refs.c.result_id).where(refs.c.tenant_id==view.tenant,
            refs.c.attempt_id==attempt).order_by(refs.c.result_id).limit(1)).first() is not None
        if (totals is not None)!=has_members:
            raise ValueError('Batch counter presence disagrees with applied membership')
        body=reasons.page(view.connection,view.tenant,attempt,after=position,limit=limit)
        totals=totals if totals is not None else dict(objects=0,**dict.fromkeys(kernel.COUNTERS,0))
        non_success=sum(totals[field] for field in kernel.COUNTERS if field!='raw_succeeded')
        visible=sum(item['count'] for item in body['items'])
        if visible>non_success or after is None and body['next'] is None and visible!=non_success:
            raise ValueError('Batch reason counts disagree with their complete counter vector')
        leading=body['items']
        if after is not None:
            leading=reasons.page(view.connection,view.tenant,attempt,limit=1)['items']
        diagnosis=kernel.diagnosis(totals,leading)
        diagnosis['reasons']=body['items']
        if tokens.fingerprint(view.connection,rm.state(view.connection),attempt)!=stamp:
            raise tokens.PageChanged('A evidência mudou durante a leitura; recarregue seus motivos.')
        next_page=tokens.encode(stamp,body['next'],key=signing_key)
        diagnosis['reason_pagination']=dict(attempt_id=attempt,limit=limit,next=next_page,complete=body['next'] is None)
        return dict(diagnosis=diagnosis,next=next_page)
    except (ValueError,TypeError,RecursionError,KeyError) as error:
        raise rm.ProjectionUnavailable('Diagnóstico Batch persistido indisponível; nenhum recálculo foi iniciado.') from error
