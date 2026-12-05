"""Exact-source throughput rollout and bounded, signed HTTP reads.

An administrator needs the independent ORIGINAL comparison of all resolutions
to promote. GET only verifies its selected parent and fixed freshness metadata;
it never advances comparison, captures history or enrolls a source.
"""
import time

from sqlalchemy import inspect,select

from app import console_source_series_publication as publication
from app import console_source_series_driver as driver

VERSION=1
FAMILY='source-throughput'
FIELD='throughput_publication'


def _header(connection,current,source,resolution):
    return connection.execute(select(*(column for column in driver.parents.c if column.name!='payload_json')).where(
        driver.parents.c.tenant_id==current['tenant_id'],driver.parents.c.source_id==source,
        driver.parents.c.resolution==resolution)).mappings().first()


def _freshness(connection,current,source,row):
    from app import console_read_models as rm
    policy=driver.status(connection,current,source)
    reasons=list(rm._health(current,rm.capture_namespace.oldest(connection,current))['reason_codes'])
    if not policy.get('enabled'):reasons.append('SOURCE_THROUGHPUT_DISABLED')
    if policy['state']=='INCOMPATIBLE':reasons.append('SOURCE_THROUGHPUT_INCOMPATIBLE')
    if policy.get('global_invalidation_pending'):reasons.append('SOURCE_GLOBAL_INVALIDATION_PENDING')
    if policy.get('desired_revision')!=row['input_revision']:reasons.append('SOURCE_INPUTS_CHANGED')
    if policy.get('last_generation')!=row['generation']:reasons.append('SOURCE_THROUGHPUT_PUBLICATION_PENDING')
    if policy['state'] in (*driver.LIVE,'BLOCKED'):reasons.append('SOURCE_THROUGHPUT_'+policy['state'])
    reasons.extend(publication.common.original_pending_reasons(connection,source))
    fields=('protocol','root_generation','enabled','state','desired_revision','captured_revision',
        'last_generation','global_invalidation_pending')
    return list(dict.fromkeys(reasons)),{name:policy.get(name) for name in fields}


def payload(connection,current,source,resolution):
    from app import main,console_read_models as rm
    if not publication._integer(source,1):raise LookupError('Source not found')
    if type(resolution) is not int or not 24<=resolution<=360:raise ValueError('Unsupported throughput resolution')
    if connection.scalar(select(main.Source.id).where(main.Source.id==source)) is None:raise LookupError('Source not found')
    if not rm.scopes.source_allowed(connection,source):raise rm.ProjectionUnavailable('Source fora da cobertura preparada.')
    body,row=publication.read_parent(connection,current,source,resolution)
    header={name:value for name,value in row.items() if name!='payload_json'}
    key=dict(publication.common._key(connection))
    reasons,policy=_freshness(connection,current,source,row)
    latest=rm.state(connection)
    after=_header(connection,latest,source,resolution)
    after_reasons,after_policy=_freshness(connection,latest,source,row)
    if ((latest['tenant_id'],latest['generation'])!=(current['tenant_id'],current['generation'])
            or after is None or dict(after)!=header or dict(publication.common._key(connection))!=key
            or policy!=after_policy or set(reasons)!=set(after_reasons)
            or not rm.scopes.source_allowed(connection,source)
            or not rm.route_enabled(connection,FAMILY,source,fallback_global=False)
            or connection.scalar(select(main.Source.id).where(main.Source.id==source)) is None):
        raise rm.ProjectionUnavailable('Publicação de throughput mudou; releia a série sem recálculo.')
    stamp=dict(protocol=VERSION,source_id=source,resolution=resolution,generation=row['generation'],
        input_revision=row['input_revision'],sampled_at=driver.series.windows._time(row['sampled_at']).isoformat(),
        computed_at=driver.series.windows._time(row['computed_at']).isoformat(),published_version=row['published_version'])
    info=dict(availability='STALE' if reasons else 'AVAILABLE',reason_codes=reasons,contract_version=VERSION,
        generation=current['generation'],version=row['published_version'],computed_at=row['computed_at'],
        sampled_at=stamp['sampled_at'],data_generation=row['generation'],input_revision=row['input_revision'])
    return dict(body,**{FIELD:stamp},read_model=info)


def read(session,source,resolution):
    from app import console_read_models as rm,console_read_panels as panels
    from fastapi import HTTPException
    if panels.current(session) is not None or session.info.get('console_projection_validation'):return None
    connection=session.connection()
    if not inspect(connection).has_table(rm.control.name):return None
    if not rm.route_enabled(connection,FAMILY,source,fallback_global=False):return None
    try:
        result=payload(connection,rm.state(connection),source,resolution)
        panels.note_http_read(result['read_model'])
        return result
    except LookupError as error:raise HTTPException(status_code=404,detail='Source not found') from error
    except rm.ProjectionUnavailable as error:
        raise HTTPException(status_code=503,detail=str(error),headers={'Retry-After':'5'}) from error


def configure_reader(engine,source,*,promote=False,demote=False):
    """A MATCH for all337 is required; no implicit scan/capture or global flag."""
    from app import main,console_read_models as rm,console_wave_report_gate as admission
    from app import console_source_series_reference as reference
    rm.generation_context.require_active()
    if (not publication._integer(source,1) or type(promote) is not bool or type(demote) is not bool
            or promote and demote):raise ValueError('Exact source and rollout action required')
    with admission._writer(engine) as connection:
        if connection.scalar(select(main.Source.id).where(main.Source.id==source)) is None:raise ValueError('Source not found')
        current=rm.state(connection)
        if demote:
            admission._write_flag(connection,current,FAMILY,source,False)
            return dict(family=FAMILY,scope_id=source,enabled=False,promoted=False)
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+admission.WRITER_SECONDS)
        if not inspect(connection).has_table(reference.jobs.name):
            raise rm.ProjectionUnavailable('Comparação nativa integral de throughput é obrigatória; nenhum leitor promovido.')
        job=reference.require(connection,current,source)
        if promote:admission._write_flag(connection,current,FAMILY,source,True,verified=True)
        # READ COMMITTED may observe a native commit between admission and flag.
        # Recheck the same execution and live original fence before committing.
        after=reference.require(connection,rm.state(connection),source)
        if (job['execution_id'],job['binding'])!=(after['execution_id'],after['binding']):
            raise rm.ProjectionUnavailable('Comparação mudou durante a promoção; nenhuma flag alterada.')
        return dict(family=FAMILY,scope_id=source,enabled=rm.route_enabled(connection,FAMILY,source,fallback_global=False),
            promoted=promote,matches=True,compared=job['compared'],reference_request_id=job['request_id'])
