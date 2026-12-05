"""Immutable private completion document, assembled only by its paid producer.

All arithmetic uses a sealed source point. Full decision strings stay in their
canonical, pinned artifacts; the bounded curve references are not previews or
replacement text. HTTP publication, freshness and text UX are separate gates.
No reader starts a build, repairs evidence or queries operational history.
"""
import hashlib
import json
import math

from sqlalchemy import (BigInteger, CheckConstraint, Column, DateTime, Integer,
    MetaData, String, Table, Text, func, select, update)

from app import console_completion_contexts as contexts, console_completion_inputs as inputs
from app import console_completion_windows as windows, console_completion_batch_stats as batch_stats
from app import console_source_completion_curve as curve
from app.throughput import planning_mbps

VERSION = 1
# Includes the entire accepted estimate basis (worst-case JSON escaping), all
# 121 bounded curve descriptors and scalar evidence. Never a provider-text cap.
MAX_DOCUMENT = inputs.MAX_PACKET + curve.MAX_POINTS*curve.MAX_POINT + 16384
NOT_COMPLETED = 'Aguardando a conclusão e a verificação de integridade da source.'
NO_WAVES = 'A source não possui waves com execução concluída.'
metadata = MetaData()
documents = Table('console_source_completion_documents', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('protocol', Integer, nullable=False), Column('root_generation', String(32), nullable=False),
    Column('source_id', BigInteger, nullable=False), Column('source_version', BigInteger, nullable=False),
    Column('sampled_at', DateTime(timezone=True), nullable=False),
    Column('computed_at', DateTime(timezone=True), nullable=False),
    Column('input_checksum', String(64), nullable=False), Column('checksum', String(64), nullable=False),
    Column('body_json', Text, nullable=False),
    CheckConstraint(f'length(body_json)<={MAX_DOCUMENT}', name='ck_source_completion_document_size'))


def _json(value):
    from app import console_read_models as rm
    return rm.dumps(value)


def _hash(value):
    return hashlib.sha256(_json(value).encode('utf-8')).hexdigest()


def _checksum(row):
    # Bind dates/identity/provenance too; changing computed_at alone must not
    # make the same artifact look newly consolidated. This is integrity, not
    # the separate signed HTTP publication/freshness policy.
    header = {name:row[name] for name in ('tenant_id','generation','protocol','root_generation',
        'source_id','source_version','input_checksum')}
    header.update(sampled_at=windows._time(row['sampled_at']).isoformat(),
        computed_at=windows._time(row['computed_at']).isoformat(),
        body_sha256=hashlib.sha256(row['body_json'].encode('utf-8')).hexdigest())
    return _hash(header)


def compose(source, settings, summary, points):
    """Constant-size final arithmetic; never accept live ORM objects/settings."""
    from app import console_source_completion_builds as builds
    source = inputs.packet('sources', dict(completion_input_version=inputs.VERSION, completion_input=source))
    settings = inputs.packet('runtime_settings', dict(completion_input_version=inputs.VERSION, completion_input=settings))
    summary = builds._summary(_json(summary))
    count = summary['current_objects']
    # Match /completion-statistics, not the broader source-summary gate that
    # also admits destination validation without copy/integrity evidence.
    completed = source['status'] == 'DISCOVERED' and count > 0 and (
        summary['verified_objects'] == count or summary['transferred_objects'] == count
        and summary['accepted_objects'] == count)
    if not completed: return dict(available=False, reason=NOT_COMPLETED)
    if not summary['waves']: return dict(available=False, reason=NO_WAVES)
    expected, restored, transferred = (windows.result(summary[key])
        for key in ('restore_expected', 'restore_actual', 'transfer_actual'))
    basis = source['completion_estimate_json'] or {}
    recorded = basis.get('link_mbps')
    limit = int(settings['max_throughput_mbps'] if recorded is None else recorded)
    estimate_mbps = float(basis.get('planning_mbps') or planning_mbps(limit))
    configured = float(summary['current_bytes'])*8/max(1., estimate_mbps*1_000_000)
    estimate = source['completion_estimated_transfer_seconds']
    estimate = int(configured if estimate is None else estimate)
    duration = transferred['active_seconds']
    effective = float(summary['current_bytes'])*8/duration/1_000_000 if duration else 0.
    telemetry = batch_stats.result(summary['batch_stats'])
    idle = summary['idle']
    avoidable = sum(idle[key] for key in ('dispatch_or_lease_seconds', 'worker_unavailable_seconds',
        'throttle_retry_seconds', 'capacity_limited_seconds'))
    if not all(math.isfinite(number) for number in (configured, effective, estimate_mbps)):
        raise ValueError('Non-finite source completion estimate')
    if not isinstance(points, list) or len(points) > curve.MAX_POINTS:
        raise ValueError('Invalid source completion curve size')
    # Round/truncate at the same final boundary as the native report, not per
    # page, object, interval or sample. Bytes remain exact integers upstream.
    return dict(available=True, estimate_created_at=source['completion_estimate_created_at'],
        configured_link_mbps=limit, estimate_basis=basis,
        transfer=dict(estimated_seconds=estimate, actual_seconds=duration, difference_seconds=duration-estimate,
            effective_mbps=round(effective, 2), observed_link_mbps=telemetry['observed_link_mbps'],
            configured_mbps=limit, utilization_percent=round(100*effective/limit, 1) if limit > 0 else None,
            overhead=dict(link_model_seconds=int(configured), above_link_model_seconds=max(0, duration-int(configured)),
                idle_restore_supply_seconds=idle['awaiting_restore_seconds'],
                idle_dispatch_or_lease_seconds=idle['dispatch_or_lease_seconds'],
                idle_worker_unavailable_seconds=idle['worker_unavailable_seconds'],
                idle_throttle_retry_seconds=idle['throttle_retry_seconds'],
                idle_capacity_limited_seconds=idle['capacity_limited_seconds'])),
        restore=dict(estimated_seconds=expected['active_seconds'], actual_seconds=restored['active_seconds'],
            difference_seconds=restored['active_seconds']-expected['active_seconds']),
        idle=dict(transfer_lane_seconds=transferred['idle_seconds'], restore_queue_seconds=restored['idle_seconds'],
            potentially_avoidable_seconds=avoidable,
            potentially_avoidable_percent=round(100*avoidable/max(1, transferred['idle_seconds']), 1), **idle),
        closure=dict(delivery_accepted_objects=summary['accepted_objects'],
            destination_validation=source['destination_validation_status'] or 'NOT_RUN',
            destination_validated_at=source['destination_validation_at'], destination_differences=dict(
                missing=source['destination_missing_count'], size_mismatches=source['destination_size_mismatch_count'],
                metadata_mismatches=source['destination_metadata_mismatch_count'], extras=source['destination_extra_count']),
            deep_audited_objects=summary['verified_objects']),
        autoscaling=dict(samples=telemetry['samples'], peak_workers=telemetry['peak_workers'],
            average_workers=telemetry['average_workers'],
            minimum_marginal_gain_mbps=float(settings['continuous_transfer_min_marginal_gain_mbps'] or 0), curve=points),
        telemetry=dict(items_with_retry=summary['items_with_retry'], lease_recovery_events=summary['lease_recovery_events'],
            lane_segments=summary['lane_segments'], empty_lane_segments=summary['empty_lane_segments'],
            repeated_payload_bytes=max(0, summary['segment_bytes']-summary['current_bytes'])),
        evidence=dict(restore_windows=restored['windows'], transfer_windows=transferred['windows'], waves=summary['waves']))


def _key(current, generation):
    return documents.c.tenant_id == current['tenant_id'], documents.c.generation == generation


def _parent(connection, current, generation, *, done):
    from app import console_read_models as rm, console_source_completion_builds as builds
    actual = rm.state(connection)
    if (actual['tenant_id'], actual['generation']) != (current['tenant_id'], current['generation']):
        raise rm.ProjectionUnavailable('Documento pertence a outra geração Root.')
    job = builds._get(connection, current, generation)
    version = job['context']['frame']['source_version']
    if (job['state'] != ('DONE' if done else 'BUILDING') or job['phase'] != 'COMPLETION_DOCUMENT'
            or job['context']['state'] != 'SEALED' or job['context']['frame']['state'] != 'SEALED'
            or type(version) is not int or not 0 <= version <= actual['version']
            or not job['context']['global_coverage'] or not rm.scopes.source_allowed(connection, job['source_id'])):
        raise rm.ProjectionUnavailable('Documento de conclusão aguarda ponto selado e autorizado.')
    return job


def _contents(connection, current, job):
    # Two fixed scalar keys. No lookup() fallback/capture and no current domain.
    values = []
    for kind, identity in (('sources', job['source_id']), ('runtime_settings', 1)):
        saved = contexts._rows(connection, current, job['generation'], kind, [identity])
        packet = contexts._decode(saved[identity], kind)
        values.append(inputs.packet(kind, packet))
    frozen_curve = curve.result(connection, current, job['generation'])
    from app import console_source_series as series
    frozen_series = series.result(connection, current, job['generation'])
    source, settings = values
    evidence = dict(source=source, settings=settings, summary=job['summary'], curve=frozen_curve, series=frozen_series)
    from app import console_completion_link_snapshots as snapshots
    reverse_inputs = snapshots.fingerprint(connection, current, job['generation'])
    # Legacy sparse points keep their historical signature, never a fabricated
    # dense-input certificate. New points must finish their paid manifest first.
    if reverse_inputs is not None:
        evidence['reverse_inputs'] = reverse_inputs
    proof = _hash(evidence)
    return compose(source, settings, job['summary'], frozen_curve['points']), proof


def produce(connection, current, generation):
    """One paid bounded final unit, committed with the parent's DONE state."""
    from app import console_read_models as rm, console_source_completion_builds as builds
    builds.frames._check(connection, current)
    with connection.begin_nested():
        return _produce(connection, current, generation)


def _produce(connection, current, generation):
    from app import console_read_models as rm, console_source_completion_builds as builds
    job = _parent(connection, current, generation, done=False)
    if connection.execute(select(documents.c.protocol).where(*_key(current, generation))).first():
        raise rm.ProjectionUnavailable('Documento já existente/incompatível preservado; não será sobrescrito.')
    try:
        body, proof = _contents(connection, current, job)
        raw = _json(body)
        if len(raw) > MAX_DOCUMENT: raise ValueError('Oversized final completion document')
        frame = job['context']['frame']
        values = dict(tenant_id=current['tenant_id'], generation=generation,
            protocol=VERSION, root_generation=current['generation'], source_id=job['source_id'],
            source_version=frame['source_version'], sampled_at=frame['sampled_at'], computed_at=rm.now(),
            input_checksum=proof, body_json=raw)
        connection.execute(documents.insert().values(**values, checksum=_checksum(values)))
        connection.execute(update(builds.jobs).where(*builds._key(builds.jobs, current, generation)).values(state='DONE'))
        builds.frames._check(connection, current)
        return 1
    except (ValueError, KeyError, TypeError, OverflowError, RecursionError) as error:
        raise rm.ProjectionUnavailable('Documento aguarda insumos congelados íntegros; nenhum resultado parcial.') from error


def _query(current, generation):
    return select(*(func.substr(column, 1, MAX_DOCUMENT+1).label(column.name)
        if column.name == 'body_json' else column for column in documents.c)).where(*_key(current, generation))


def result(connection, current, generation):
    """Read-only private artifact; never a freshness or HTTP rollout approval."""
    from app import console_read_models as rm
    job = _parent(connection, current, generation, done=True)
    row = connection.execute(_query(current, generation)).mappings().first()
    try:
        frame = job['context']['frame']
        if (not row or row['protocol'] != VERSION or row['root_generation'] != current['generation']
                or row['source_id'] != job['source_id'] or row['source_version'] != frame['source_version']
                or windows._time(row['sampled_at']) != windows._time(frame['sampled_at'])
                or row['computed_at'] is None or not isinstance(row['body_json'], str)
                or len(row['body_json']) > MAX_DOCUMENT
                or _checksum(row) != row['checksum']):
            raise ValueError('Missing/incompatible source completion document')
        expected, proof = _contents(connection, current, job)
        if row['input_checksum'] != proof or row['body_json'] != _json(expected):
            raise ValueError('Source completion document differs from its sealed evidence')
        return dict(protocol=VERSION, generation=generation, source_id=job['source_id'],
            source_version=row['source_version'], sampled_at=windows._time(row['sampled_at']),
            computed_at=windows._time(row['computed_at']), checksum=row['checksum'], statistics=json.loads(row['body_json']))
    except (ValueError, KeyError, TypeError, OverflowError, RecursionError) as error:
        raise rm.ProjectionUnavailable('Documento de conclusão incompatível; evidência preservada.') from error


def text_part(connection, current, generation, ordinal, part):
    """Only a readable/authorized parent grants access to its frozen reasons."""
    result(connection, current, generation)
    return curve.text_part(connection, current, generation, ordinal, part)
