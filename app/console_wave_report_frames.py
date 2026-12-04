"""Root-frozen current report frames, joined atomically to failure groups.

Preparation is explicitly enabled and private. This is not public family
registration, archived-report rollout, comparison approval or a GET fallback.
"""

import hashlib
import json
import time

from fastapi.encoders import jsonable_encoder
from sqlalchemy import (BigInteger, Boolean, CheckConstraint, Column, DateTime,
    Index, Integer, MetaData, String, Table, Text, delete, func, select, text, update)

from app import console_wave_report_frame as policy

VERSION = 1
metadata = MetaData()
control = Table('console_wave_report_frame_control', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('protocol', Integer, nullable=False),
    Column('enabled', Boolean, nullable=False),
    Column('reenroll_requested', Boolean, nullable=False, default=False, server_default=text('false')))
entries = Table('console_wave_report_frames', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('root_generation', String(32), nullable=False), Column('wave_id', BigInteger, nullable=False),
    Column('source_id', BigInteger, nullable=False), Column('source_version', BigInteger, nullable=False),
    Column('sampled_at', DateTime(timezone=True), nullable=False), Column('protocol', Integer, nullable=False),
    Column('phase', String(16), nullable=False), Column('checksum', String(64), nullable=False),
    Column('body_json', Text, nullable=False),
    CheckConstraint(f'length(body_json)<={policy.MAX_BODY}', name='ck_console_wave_report_frame_body'),
    Index('ix_console_wave_report_frame_wave', 'tenant_id', 'wave_id', 'generation'))
heads = Table('console_wave_report_frame_heads', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('wave_id', BigInteger, primary_key=True),
    Column('generation', String(32), nullable=False),
    Index('ix_console_wave_report_frame_pin', 'tenant_id', 'generation'))


def _key(table, current, identity, field='generation'):
    return table.c.tenant_id == current['tenant_id'], table.c[field] == identity


def enabled(connection, current):
    row = connection.execute(select(control).where(control.c.tenant_id == current['tenant_id'])).mappings().first()
    return bool(row and row['protocol'] == VERSION and row['enabled'])


def configure(engine, *, enable, rebuild=False):
    from app import console_read_models as rm, console_generation_admin as admin
    rm.generation_context.require_active()
    if type(enable) is not bool or type(rebuild) is not bool or rebuild and not enable:
        raise ValueError('Frame producer enable must be an explicit boolean')
    with admin.admitted(engine), rm.projection_transaction(engine) as connection:
        if not rm._lock(connection):
            raise rm.ProjectionUnavailable('Aguarde o checkpoint atual do Root.')
        rm.generation_rebuild.require_idle(connection)
        current = rm.state(connection)
        intent = rm.report_vectors.head(connection, current['tenant_id'])
        if (current['state'] != 'SHADOW' or not current['capture_enabled'] or not current['baseline_complete']
                or enable and (not intent or not intent['enabled'] or not intent['active_generation'])):
            raise rm.ProjectionUnavailable('Frames aguardam baseline e vetores preparados explicitamente.')
        row = connection.execute(select(control).where(control.c.tenant_id == current['tenant_id'])).mappings().first()
        if row and row['protocol'] != VERSION:
            raise rm.ProjectionUnavailable('Protocolo de frames desconhecido; não será sobrescrito.')
        rm._upsert(connection, control, dict(tenant_id=current['tenant_id'], protocol=VERSION, enabled=enable),
            ('tenant_id',), ('enabled',))
        if enable and (rebuild or not row or not row['enabled']):
            rm.failure_groups.reenroll(connection, current)
        return diagnostics(connection, current)


def clone_intent(connection, active, candidate):
    from app import console_read_models as rm
    row = connection.execute(select(control).where(control.c.tenant_id == active['tenant_id'])).mappings().first()
    if row and row['protocol'] != VERSION:
        raise rm.ProjectionUnavailable('Reconstrução não pode descartar uma política futura de frames.')
    if row and row['enabled']:
        connection.execute(control.insert().values(tenant_id=candidate['tenant_id'], protocol=VERSION, enabled=True))


def pending(connection, current):
    from app import console_read_models as rm
    row = connection.execute(select(control).where(control.c.tenant_id == current['tenant_id'])).mappings().first()
    if not row:
        return False
    if row['protocol'] != VERSION:
        return True
    intent = rm.report_vectors.head(connection, current['tenant_id']) if row['enabled'] else None
    return bool(row['enabled'] and (not intent or not intent['enabled'] or not intent['active_generation']
        or row['reenroll_requested'] or rm.failure_groups.pending(connection, current)))


def reenrollment_pending(connection, current):
    return connection.scalar(select(control.c.tenant_id).where(control.c.tenant_id == current['tenant_id'],
        control.c.protocol == VERSION, control.c.enabled.is_(True), control.c.reenroll_requested.is_(True))) is not None


def advance_reenrollment(connection, current, seed):
    """Coalesce source-wide invalidations behind the current bounded sweep.

    Never reset an in-progress cursor on every discovery update: a busy cohort
    must eventually reach its last wave, then perform a requested next pass.
    """
    if not seed['done'] or not enabled(connection, current):
        return False
    row = connection.execute(select(control.c.reenroll_requested).where(control.c.tenant_id == current['tenant_id'])).first()
    if row is None or not row.reenroll_requested:
        return False
    from app import console_read_models as rm
    rm.failure_groups.reenroll(connection, current)
    connection.execute(update(control).where(control.c.tenant_id == current['tenant_id']).values(reenroll_requested=False))
    return True


def observe(connection, current, changes, previous, at):
    """Schedule only; no DTO construction or source-wide query in this hook."""
    if not enabled(connection, current):
        return
    from app import console_read_models as rm
    waves, reenroll = set(), False
    kinds = {'objects', 'waves', 'tasks', 'restore_attempts', 'transfer_lane_segments',
        'transfer_dispatch_batches', 'events', 'sources', 'discovery_jobs', 'wave_recovery_snapshots'}
    for (kind, identity), payload in changes.items():
        if kind not in kinds:
            continue
        old = json.loads(previous[(kind, identity)]) if previous.get((kind, identity)) else None
        if old is None and payload is None:
            continue
        if kind == 'sources':
            if old is None or payload is None or old.get('report_discovery_completed_at') != payload.get('report_discovery_completed_at'):
                reenroll = True
        elif kind == 'discovery_jobs':
            if old != payload:
                reenroll = True
        elif kind in {'waves', 'wave_recovery_snapshots'}:
            waves.add(identity)
        else:
            if kind == 'events' and not any(value and value.get('kind') in rm.report_timeline.EVENTS for value in (old, payload)):
                continue
            if old != payload:
                waves.update(value['w'] for value in (old, payload) if value and value.get('w'))
    if reenroll:
        connection.execute(update(control).where(control.c.tenant_id == current['tenant_id']).values(reenroll_requested=True))
    for wave in sorted(waves):
        rm.failure_groups.request(connection, current, wave, at)


def diagnosis_changed(connection, current, wave, at):
    """A derived Batch correction need not update the original attempt row."""
    if enabled(connection, current):
        from app import console_read_models as rm
        rm.failure_groups.request(connection, current, wave, at)


def _check(connection, current):
    from app import console_read_models as rm
    rm.failure_groups._owned(connection, current)
    budget = connection.info.get('console_projection_budget')
    if not budget or budget[0] is not connection.get_transaction():
        raise RuntimeError('Report frame writes require the admitted Root transaction')
    if time.monotonic() >= budget[1]:
        raise rm.ProjectionUnavailable('Orçamento do frame encerrado; publicação anterior preservada.')


def _source_pending(connection, current, wave, source):
    from app import console_read_models as rm
    for kind, identity in (('waves', wave), ('sources', source)):
        if connection.scalar(select(rm.changes.c.entity_id).where(
                rm.changes.c.tenant_id.in_(rm.failure_groups._input_tenants(current)),
                rm.changes.c.entity_type == kind, rm.changes.c.entity_id == identity).limit(1)) is not None:
            raise rm.ProjectionUnavailable('Frame aguarda metadados aplicados da mesma revisão.')


def capture(connection, current, job):
    """Called inside the same savepoint that freezes the grouping manifest."""
    from app import main, console_read_models as rm, console_read_panels as panels
    if not enabled(connection, current):
        return False
    _check(connection, current)
    # The preserved-report compositor has its own immutable inputs/rollout.
    # Never reinterpret its historical evidence as a current empty grouping.
    if connection.scalar(select(main.WaveRecoverySnapshot.wave_id).where(
            main.WaveRecoverySnapshot.wave_id == job['wave_id'])) is not None:
        from app import console_wave_report_publication as publication
        publication.publish_saved(connection, current, job['wave_id'])
        return False
    _source_pending(connection, current, job['wave_id'], job['source_id'])
    with panels.building(connection, current['tenant_id']) as view, panels.at_time(job['sampled_at']):
        payload = main._calculate_wave_report(job['wave_id'], view.session, _frame_policy=policy.ROOT)
    raw = rm.dumps(jsonable_encoder(payload))
    if len(raw) > policy.MAX_SKELETON or not raw.isascii() or payload['transfer_failure_evidence'] != []:
        raise rm.ProjectionUnavailable('Frame excede o envelope inicial; nenhuma publicação parcial.')
    _check(connection, current)
    _source_pending(connection, current, job['wave_id'], job['source_id'])
    if connection.scalar(select(main.Wave.source_id).where(main.Wave.id == job['wave_id'])) != job['source_id']:
        raise rm.ProjectionUnavailable('Pertencimento da wave mudou durante o frame.')
    connection.execute(entries.insert().values(tenant_id=current['tenant_id'], generation=job['generation'],
        root_generation=current['generation'], wave_id=job['wave_id'], source_id=job['source_id'],
        source_version=job['source_version'], sampled_at=job['sampled_at'], protocol=VERSION,
        phase='CAPTURED', checksum=hashlib.sha256(raw.encode('ascii')).hexdigest(), body_json=raw))
    return True


def _entry(connection, current, generation):
    return connection.execute(select(*(func.substr(column, 1, policy.MAX_BODY+1).label(column.name)
        if column.name == 'body_json' else column for column in entries.c))
        .where(*_key(entries, current, generation))).mappings().first()


def _decode(row, current, wave, phase):
    from app import console_read_models as rm
    from app import console_failure_pages as failure_pages
    try:
        if (row is None or row['protocol'] != VERSION or row['root_generation'] != current['generation']
                or row['wave_id'] != wave or row['phase'] != phase or not rm.failure_artifacts._hex(row['generation'])
                or type(row['source_version']) is not int or row['source_version'] < 1
                or not isinstance(row['body_json'], str) or len(row['body_json']) > policy.MAX_BODY
                or not row['body_json'].isascii() or hashlib.sha256(row['body_json'].encode('ascii')).hexdigest() != row['checksum']):
            raise ValueError('Incompatible frozen report frame')
        payload = json.loads(row['body_json'], parse_float=rm._finite_json_float, parse_constant=rm._reject_json_constant)
        if (not isinstance(payload, dict) or payload.get('wave_id') != wave
                or payload.get('frame_policy') != policy.description()
                or not isinstance(payload.get('transfer_failure_evidence'), list)
                or phase == 'CAPTURED' and payload['transfer_failure_evidence']):
            raise ValueError('Invalid frozen report body')
        if phase == 'PUBLISHED':
            at = rm.facts.timestamp(row['sampled_at']).isoformat()
            point = dict(root_generation=row['root_generation'], source_version=row['source_version'], sampled_at=at)
            page = payload.get('failure_pages')
            if (payload.get('data_as_of') != point or not isinstance(page, dict)
                    or page.get('protocol') != failure_pages.VERSION or page.get('wave_id') != wave
                    or page.get('generation') != row['generation'] or page.get('source_version') != row['source_version']
                    or page.get('sampled_at') != at or page.get('limit') != policy.FAILURE_LIMIT
                    or len(payload['transfer_failure_evidence']) > policy.FAILURE_LIMIT):
                raise ValueError('Frozen parent and child points disagree')
        return payload
    except (ValueError, TypeError, KeyError, RecursionError, OverflowError) as error:
        raise rm.ProjectionUnavailable('Frame incompatível; último relatório válido preservado.') from error


def complete(connection, current, job):
    """Parent, initial groups and as-of date publish in the grouping's TX."""
    from app import console_read_models as rm
    if not enabled(connection, current):
        return False
    row = _entry(connection, current, job['generation'])
    if row is None:
        return False  # A pre-enable job/saved report is not a current frame.
    _check(connection, current)
    payload = _decode(row, current, job['wave_id'], 'CAPTURED')
    if (row['source_version'] != job['source_version'] or row['source_id'] != job['source_id']
            or rm.facts.timestamp(row['sampled_at']) != rm.facts.timestamp(job['sampled_at'])):
        raise rm.ProjectionUnavailable('Frame e agrupamento não pertencem ao mesmo ponto.')
    page = rm.failure_groups.page(connection, current, job['wave_id'],
        generation=job['generation'], limit=policy.FAILURE_LIMIT)
    from app import console_failure_pages
    page = console_failure_pages.initial(connection, current, row, page)
    payload['transfer_failure_evidence'] = page.pop('items')
    page['sampled_at'] = rm.facts.timestamp(page['sampled_at']).isoformat()
    payload['failure_pages'] = jsonable_encoder(dict(page, wave_id=job['wave_id'], limit=policy.FAILURE_LIMIT))
    payload['data_as_of'] = dict(root_generation=row['root_generation'], source_version=row['source_version'],
        sampled_at=rm.facts.timestamp(row['sampled_at']).isoformat())
    from app import console_wave_report_publication as publication
    payload = publication.attest(connection, current, payload, source=row['source_id'], kind='CURRENT',
        generation=row['generation'], version=row['source_version'], at=row['sampled_at'])
    raw = rm.dumps(payload)
    if len(raw) > policy.MAX_BODY:
        raise rm.ProjectionUnavailable('Relatório completo excede o envelope; head anterior preservado.')
    _check(connection, current)
    old = connection.scalar(select(heads.c.generation).where(*_key(heads, current, job['wave_id'], 'wave_id')))
    connection.execute(update(entries).where(*_key(entries, current, job['generation'])).values(
        phase='PUBLISHED', body_json=raw, checksum=hashlib.sha256(raw.encode('ascii')).hexdigest()))
    rm._upsert(connection, heads, dict(tenant_id=current['tenant_id'], wave_id=job['wave_id'], generation=job['generation']),
        ('tenant_id', 'wave_id'), ('generation',))
    rm._store(connection, current, 'ui/wave-report', job['wave_id'], int(current['version'])+1,
        payload, computed_at=row['sampled_at'])
    if old and old != job['generation']:
        rm.failure_groups._retire(connection, current, old)
    return True


def referenced(connection, current, generation):
    return connection.scalar(select(heads.c.wave_id).where(heads.c.tenant_id == current['tenant_id'],
        heads.c.generation == generation).limit(1)) is not None


def discard_wave(connection, current, wave):
    from app import console_read_models as rm
    generation = connection.scalar(select(heads.c.generation).where(*_key(heads, current, wave, 'wave_id')))
    connection.execute(delete(heads).where(*_key(heads, current, wave, 'wave_id')))
    if generation:
        rm.failure_groups._retire(connection, current, generation)
    connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id == current['tenant_id'],
        rm.snapshots.c.scope_type == 'ui/wave-report', rm.snapshots.c.scope_id == wave))


def discard_generation(connection, current, generation):
    if referenced(connection, current, generation):
        raise RuntimeError('A current report still pins this generation')
    connection.execute(delete(entries).where(*_key(entries, current, generation)))


def read(connection, current, wave):
    """One bounded persisted parent. No serializer, groups or original Texts."""
    from app import main, console_read_models as rm
    rm.failure_groups._owned(connection, current)
    if type(wave) is not int or not 0 < wave < 2**63:
        raise ValueError('Invalid current report frame wave')
    generation = connection.scalar(select(heads.c.generation).where(*_key(heads, current, wave, 'wave_id')))
    row = _entry(connection, current, generation) if generation else None
    payload = _decode(row, current, wave, 'PUBLISHED')
    intent = rm.report_vectors.head(connection, current['tenant_id'])
    if (not enabled(connection, current) or not current['capture_enabled'] or not current['baseline_complete']
            or not intent or not intent['enabled']
            or row['source_version'] > current['version'] or not rm.scopes.covers_reader(connection, 'wave', wave)
            or connection.scalar(select(main.Wave.source_id).where(main.Wave.id == wave)) != row['source_id']):
        raise rm.ProjectionUnavailable('Relatório congelado fora da cobertura ativa; nenhum cálculo iniciado.')
    return payload


def diagnostics(connection, current):
    from app import console_read_panels as panels
    row = connection.execute(select(control).where(control.c.tenant_id == current['tenant_id'])).mappings().first()
    return dict(protocol=row['protocol'] if row else VERSION,
        enabled=bool(row and row['protocol'] == VERSION and row['enabled']),
        public_family_registered='wave-report' in panels.READERS,
        mode='UNIFIED_REPORT_PREPARATION', max_body_chars=policy.MAX_BODY)
