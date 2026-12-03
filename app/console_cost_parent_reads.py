"""Read-only financial documents; no demand, enqueue or pricing fallback.

Rollout remains explicit. The reader uses the existing logical route owner,
but does not register a new generic panel builder that would reprice a whole
source inside a single writer unit. Parent promotion/namespace comparison is
handled separately from this HTTP adapter.
"""

import math
import re

from fastapi import HTTPException
from sqlalchemy import text

from app import console_cost_parent_driver as driver, console_cost_parent_state as state
from app import console_cost_parent_builds as builds

FAMILIES = {'source-cost': 'source', 'project-cost': 'project'}
TOTALS = ('one_time', 'recurring_monthly', 'optional_deep_audit')


def prepare_session(session):
    """HTTP dependency, before its first read; never commit an owned session.

    Direct legacy callers may already own a transaction. Do not silently end
    it or change its isolation. A promoted parent reader then requires RR.
    """
    if session.in_transaction():
        return
    if session.get_bind().dialect.name == 'postgresql':
        connection = session.connection(execution_options={'isolation_level': 'REPEATABLE READ'})
        connection.execute(text('SET TRANSACTION READ ONLY'))
        connection.execute(text("SET LOCAL statement_timeout='12s'"))
        connection.execute(text('SET LOCAL max_parallel_workers_per_gather=0'))
    elif session.get_bind().dialect.name == 'sqlite':
        connection = session.connection()
        connection.exec_driver_sql('BEGIN')


def _number(value, *, nullable=False):
    try:
        return (nullable and value is None) or (type(value) in (int, float) and value >= 0 and math.isfinite(value))
    except OverflowError:
        return False


def validate_header(scope, value, identity):
    common = {'currency', 'waves', 'complete'}
    source = {'source_id', 'source_name', 'connection_label', 'estimated_objects', 'unassigned_objects',
        'unassigned_bytes', 'totals', 'observed_temporary_restore', 'total_completeness'}
    fields = common | (source if scope == 'source' else {'note', *TOTALS})
    if (not isinstance(value, dict) or set(value) != fields or type(value['waves']) is not int or value['waves'] < 0
            or type(value['complete']) is not bool or not isinstance(value['currency'], str)
            or not re.fullmatch('[A-Za-z]{3,8}', value['currency'])):
        raise ValueError('Invalid persisted parent financial contract')
    if scope == 'project':
        if not all(_number(value[key]) for key in TOTALS) or value['note'] != 'Soma de estimativas por wave; custos não são rateados entre sources.':
            raise ValueError('Invalid persisted project financial contract')
        return value
    if (type(value['source_id']) is not int or value['source_id'] != identity or
            not isinstance(value['source_name'], str) or len(value['source_name']) > 256 or
            (value['connection_label'] is not None and (not isinstance(value['connection_label'], str) or len(value['connection_label']) > 256))
            or any(type(value[key]) is not int or value[key] < 0 for key in ('estimated_objects', 'unassigned_objects', 'unassigned_bytes'))):
        raise ValueError('Invalid persisted source financial identity')
    if (not isinstance(value['totals'], dict) or set(value['totals']) != set(TOTALS)
            or not all(_number(value['totals'][key], nullable=True) for key in TOTALS)
            or not isinstance(value['total_completeness'], dict) or set(value['total_completeness']) != set(TOTALS)
            or not all(type(value['total_completeness'][key]) is bool for key in TOTALS)):
        raise ValueError('Invalid persisted source financial totals')
    observed = value['observed_temporary_restore']
    if (not isinstance(observed, dict) or set(observed) != {'objects', 'in_progress_objects', 'gib_months', 'cost', 'complete'}
            or type(observed['complete']) is not bool or not _number(observed['cost'], nullable=True)
            or not _number(observed['gib_months']) or any(type(observed[key]) is not int or observed[key] < 0
                for key in ('objects', 'in_progress_objects'))):
        raise ValueError('Invalid persisted observed restore cost')
    return value


def _information(connection, current, manifest, scope, identity):
    from app import console_read_models as rm
    at, reasons = rm.now(), []
    row = state.head(connection, current['tenant_id'])
    if row is None or not row['enabled']:
        reasons.append('COST_PRODUCER_DISABLED')
    if row and row['epoch'] != manifest['epoch']:
        reasons.append('COST_INPUT_PENDING')
    job = state.get_job(connection, current['tenant_id'], scope, identity)
    if job:
        reasons.append('COST_BUILD_ERROR' if job['error_code'] else 'COST_PUBLICATION_PENDING')
    if manifest['next_refresh_at'] is not None and driver._time(manifest['next_refresh_at']) <= at:
        reasons.append('COST_REFERENCE_STALE')
    if driver._time(manifest['reference_at']) > at:
        reasons.append('COST_CLOCK_REWIND')
    if not current['capture_enabled'] or current['state'] != 'SHADOW' or not current['baseline_complete']:
        reasons.append('CONSOLIDATION_NOT_CURRENT')
    if rm.capture_namespace.oldest(connection, current) is not None:
        reasons.append('CONSOLIDATION_PENDING')
    return dict(availability='STALE' if reasons else 'AVAILABLE', contract_version=rm.CONTRACT_VERSION,
        generation=current['generation'], version=manifest['version'], computed_at=driver._time(manifest['reference_at']),
        reason_codes=list(dict.fromkeys(reasons)), cost_inputs=dict(input_epoch=manifest['epoch'],
            quantity_generation=manifest['quantity_generation'], quantity_policy_version=manifest['policy_version'],
            part_mib=manifest['part_mib'], document_generation=manifest['document_generation'],
            frame_generation=manifest['frame_generation'], applied_root_version=manifest['applied_root_version']))


def read(session, family, identity, *, after_wave_id=None, limit=200, expected_document=None, summary_only=False):
    from app import console_read_models as rm, console_read_panels as panels
    if family not in FAMILIES or type(identity) is not int or identity <= 0:
        raise ValueError('Invalid financial reader scope')
    if (type(limit) is not int or not 1 <= limit <= 500 or type(summary_only) is not bool
            or (after_wave_id is not None and (type(after_wave_id) is not int or after_wave_id < 0))
            or (expected_document is not None and (not isinstance(expected_document, str) or not re.fullmatch('[0-9a-f]{32}', expected_document)))):
        raise HTTPException(status_code=422, detail='Invalid financial document cursor')
    if panels.current(session) is not None or session.info.get('console_projection_validation'):
        return None
    connection = session.connection()
    if not rm.route_enabled(connection, family, identity, fallback_global=True):
        return None
    scope = FAMILIES[family]
    table = 'sources' if scope == 'source' else 'migration_projects'
    if connection.execute(text(f'SELECT id FROM {table} WHERE id=:id'), {'id': identity}).first() is None:
        raise HTTPException(status_code=404, detail='Source not found' if scope == 'source' else 'Migration project not found')
    try:
        if connection.dialect.name == 'postgresql' and connection.get_isolation_level() not in {'REPEATABLE READ', 'SERIALIZABLE'}:
            raise rm.ProjectionUnavailable('Leitura financeira requer um snapshot consistente.')
        current = rm.state(connection)
        if not rm.scopes.covers_reader(connection, scope, identity):
            raise rm.ProjectionUnavailable('Escopo financeiro fora da cobertura capturada.')
        first = driver.read_document(connection, current, scope, identity,
            after_wave_id=after_wave_id or 0, limit=limit+1, include_parts=scope == 'source' and not summary_only)
        manifest = first['manifest']
        if expected_document is not None and expected_document != manifest['document_generation']:
            raise HTTPException(status_code=409, detail='Uma nova versão financeira foi publicada. Atualize o relatório antes de carregar outras waves.')
        header = validate_header(scope, first['header'], identity)
        if scope == 'source':
            if not summary_only and not after_wave_id and len(first['parts']) < min(header['waves'], limit+1):
                raise ValueError('Persisted financial document has missing initial parts')
            if summary_only:
                header['wave_estimates'] = []
            elif after_wave_id is not None:
                header['wave_estimates'] = first['parts'][:limit]
            else:
                # Compatibility for explicit API clients. The web modal uses
                # the cursor path; no re-estimation or inventory SQL is here.
                parts = list(first['parts'])
                while parts and len(parts) < header['waves']:
                    more = builds.read_sealed_page(connection, current, manifest['document_generation'],
                        after_wave_id=parts[-1]['wave_id'], limit=500, require_proof=True)
                    if not more:
                        break
                    parts.extend(more)
                if len(parts) != header['waves']:
                    raise ValueError('Persisted financial document has missing parts')
                header['wave_estimates'] = parts
            if summary_only or after_wave_id is not None:
                more = bool(header['waves']) if summary_only else len(first['parts']) > limit
                header['pagination'] = dict(document=manifest['document_generation'], total=header['waves'],
                    summary_only=summary_only, has_more=more,
                    next_wave_id=0 if summary_only and more else header['wave_estimates'][-1]['wave_id'] if more else None)
        header['read_model'] = _information(connection, current, manifest, scope, identity)
        # HTTP headers composing several components need a common version
        # space. The financial body/SSE keep document-scoped versions; the
        # shared header uses this document's applied Root revision.
        panels.note_http_read(dict(header['read_model'], version=manifest['applied_root_version']))
        return header
    except (rm.ProjectionUnavailable, ValueError, TypeError, KeyError, RecursionError, OverflowError) as error:
        raise HTTPException(status_code=503, detail='Resumo financeiro persistido em preparação ou indisponível; nenhum cálculo foi iniciado.',
            headers={'Retry-After': '5'}) from error
