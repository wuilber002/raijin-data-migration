"""One durable parent contract for current and preserved wave reports.

Root alone attests/publishes. The HTTP adapter reads a bounded persisted body,
checks its point and signing policy, and adds health metadata. Missing parents
never invoke a serializer. Family comparison/promotion remains a separate gate.
"""

import hashlib
import hmac
import json

from sqlalchemy import func, inspect, select

from app import console_report_page_tokens as tokens

VERSION = 1
MAX_BODY = 2_000_000
PURPOSE = 'raijin.wave-report-parent:'
FIELD = 'report_publication'


def _key(connection):
    from app import console_read_models as rm
    row = connection.execute(select(tokens.control).where(tokens.control.c.id == 1)).mappings().first()
    if (row is None or row['protocol'] != tokens.VERSION or not tokens._hex(row['generation'])
            or not tokens._hex(row['signing_key'], 64)):
        raise rm.ProjectionUnavailable('Política de assinatura do relatório indisponível; nenhum reparo iniciado.')
    return row


def _stamp(current, wave, source, kind, generation, version, at, signing, *, published_version=None):
    from app import console_read_models as rm
    result = dict(protocol=VERSION, tenant=current['tenant_id'], root_generation=current['generation'], wave_id=wave,
        source_id=source, kind=kind, data_generation=generation, source_version=version,
        sampled_at=rm.facts.timestamp(at).isoformat(), signing_generation=signing['generation'])
    # Current GETs read the frame body, not a duplicate snapshot body. Bind
    # its exact publication revision so a different snapshot with the same
    # timestamp cannot be mistaken for this parent after a type transition.
    if kind == 'CURRENT': result['published_version'] = published_version
    return result


def attest(connection, current, payload, *, source, kind, generation, version, at):
    """Only the admitted Root transaction can create this parent receipt."""
    from app import console_read_models as rm, console_wave_report_frames as frames
    frames._check(connection, current)
    if FIELD in payload or kind not in {'CURRENT', 'SAVED'}:
        raise ValueError('Invalid report publication input')
    signing = _key(connection)
    stamp = _stamp(current, payload['wave_id'], source, kind, generation, version, at, signing,
        published_version=int(current['version'])+1 if kind == 'CURRENT' else None)
    stamp['payload_sha256'] = hashlib.sha256(rm.dumps(payload).encode('ascii')).hexdigest()
    stamp['signature'] = tokens._sign(PURPOSE+rm.dumps(stamp), signing['signing_key'])
    result = dict(payload, **{FIELD: stamp})
    if len(rm.dumps(result)) > MAX_BODY:
        raise rm.ProjectionUnavailable('Relatório excede o envelope; publicação anterior preservada.')
    return result


def verify(connection, current, payload, expected):
    """No body/reference calculation; only a bounded persisted-document MAC."""
    from app import console_read_models as rm
    try:
        signing = _key(connection)
        stamp = payload[FIELD]
        if not isinstance(stamp, dict) or set(stamp) != set(expected) | {'payload_sha256', 'signature'}:
            raise ValueError('Missing parent receipt')
        if any(type(stamp[name]) is not type(value) or stamp[name] != value for name, value in expected.items()):
            raise ValueError('Parent point changed')
        raw = rm.dumps({key: value for key, value in payload.items() if key != FIELD})
        if not tokens._hex(stamp['payload_sha256'], 64) or hashlib.sha256(raw.encode('ascii')).hexdigest() != stamp['payload_sha256']:
            raise ValueError('Parent body changed')
        signed = {key: value for key, value in stamp.items() if key != 'signature'}
        if not tokens._hex(stamp['signature'], 64) or not hmac.compare_digest(stamp['signature'],
                tokens._sign(PURPOSE+rm.dumps(signed), signing['signing_key'])):
            raise ValueError('Parent signing policy changed')
    except (ValueError, TypeError, KeyError, RecursionError, OverflowError) as error:
        raise rm.ProjectionUnavailable('Publicação do relatório incompatível; necessária reconstrução explícita, sem recálculo no GET.') from error
    return signing


def publish_saved(connection, current, wave):
    """Index and parent share a Root savepoint; no reader-assisted backfill."""
    from app import main, console_archive_reads as reads, console_archive_report as report
    from app import console_read_models as rm, console_read_panels as panels, console_wave_report_frames as frames
    if not frames.enabled(connection, current):
        return False
    frames._check(connection, current)
    owner = connection.scalar(select(main.Wave.source_id).where(main.Wave.id == wave))
    if owner is None or not rm.scopes.source_allowed(connection, owner):
        raise rm.ArchivePending('Relatório preservado sem proprietário coberto.')
    with panels.building(connection, current['tenant_id']) as projection:
        payload = report.compose(projection, wave)
        with reads.View(connection, current, wave) as view:
            point = view.publication
            generation = hashlib.sha256(point['bundle_json'].encode('utf-8')).hexdigest()
            payload = attest(connection, current, payload, source=owner, kind='SAVED', generation=generation,
                version=point['source_version'], at=point['computed_at'])
    frames._check(connection, current)
    rm._store(connection, current, 'ui/wave-report', wave, int(current['version'])+1, payload, computed_at=point['computed_at'])
    return True


def _metadata(connection, current, wave):
    from app import console_read_models as rm
    table = rm.snapshots
    row = connection.execute(select(*(column for column in table.c if column.name != 'payload_json')).where(
        table.c.tenant_id == current['tenant_id'], table.c.scope_type == 'ui/wave-report', table.c.scope_id == wave)).mappings().first()
    if (row is None or row['contract_version'] != rm.CONTRACT_VERSION or row['generation'] != current['generation']
            or not 0 <= row['version'] <= current['version']):
        raise rm.ProjectionUnavailable('Preparando relatório persistido; nenhum cálculo iniciado pela leitura.')
    return row


def _saved(connection, current, wave):
    from app import console_read_models as rm, console_archive_index as index
    table = rm.snapshots
    raw = connection.scalar(select(func.substr(table.c.payload_json, 1, MAX_BODY+1)).where(
        table.c.tenant_id == current['tenant_id'], table.c.scope_type == 'ui/wave-report', table.c.scope_id == wave))
    try:
        if not isinstance(raw, str) or len(raw) > MAX_BODY:
            raise ValueError('Missing/oversized saved parent')
        payload = json.loads(raw, parse_float=rm._finite_json_float, parse_constant=rm._reject_json_constant)
        row = connection.execute(select(*(func.substr(column, 1, 4097).label(column.name)
            if column.name == 'bundle_json' else column for column in index.heads.c)).where(
                index.heads.c.tenant_id == current['tenant_id'], index.heads.c.wave_id == wave)).mappings().first()
        if (not isinstance(payload, dict) or payload.get('wave_id') != wave or payload.get('status') != 'SUPERSEDED'
                or row is None or row['protocol'] != index.VERSION or row['generation'] != current['generation']
                or not 0 < row['source_version'] <= current['version'] or len(row['bundle_json']) > 4096
                or index._small(row['bundle_json']) != index._bundle(connection, current, wave)):
            raise ValueError('Saved parent/index changed')
        info = payload['archive_pages']
        if (info['protocol'] != 1 or info['wave_id'] != wave or info['generation'] != row['generation']
                or info['source_version'] != row['source_version']
                or rm.facts.timestamp(info['computed_at']) != rm.facts.timestamp(row['computed_at'])):
            raise ValueError('Saved page point changed')
    except (ValueError, TypeError, KeyError, RecursionError, OverflowError) as error:
        raise rm.ArchivePending('Relatório e índice preservados aguardam publicação coerente.') from error
    return payload, row


def payload(connection, current, wave):
    """Complete parent plus small health envelope, never the legacy builder."""
    from app import main, console_read_models as rm, console_wave_report_frames as frames
    if type(wave) is not int or not 0 < wave < 2**63:
        raise ValueError('Invalid persisted report wave')
    owner = connection.scalar(select(main.Wave.source_id).where(main.Wave.id == wave))
    if owner is None:
        raise LookupError('Wave not found')
    if (not rm.scopes.covers_reader(connection, 'wave', wave) or not current['baseline_complete']
            and not rm.scopes.retain_during_expansion(connection, 'wave', wave)):
        raise rm.ProjectionUnavailable('Relatório fora da cobertura publicada; nenhum cálculo iniciado.')
    producer_protocol = connection.scalar(select(frames.control.c.protocol).where(frames.control.c.tenant_id == current['tenant_id']))
    if producer_protocol != frames.VERSION:
        raise rm.ProjectionUnavailable('Política do produtor do relatório incompatível; nenhum downgrade iniciado.')
    snapshot = _metadata(connection, current, wave)
    saved = connection.scalar(select(main.WaveRecoverySnapshot.wave_id).where(main.WaveRecoverySnapshot.wave_id == wave)) is not None
    if saved:
        body, row = _saved(connection, current, wave)
        expected = _stamp(current, wave, owner, 'SAVED', hashlib.sha256(row['bundle_json'].encode('utf-8')).hexdigest(),
            row['source_version'], row['computed_at'], _key(connection))
    else:
        identity = connection.scalar(select(frames.heads.c.generation).where(
            frames.heads.c.tenant_id == current['tenant_id'], frames.heads.c.wave_id == wave))
        row = frames._entry(connection, current, identity) if identity else None
        body = frames._decode(row, current, wave, 'PUBLISHED')
        if row['source_id'] != owner or row['source_version'] > current['version']:
            raise rm.ProjectionUnavailable('Proprietário ou ponto do relatório corrente mudou.')
        expected = _stamp(current, wave, owner, 'CURRENT', row['generation'], row['source_version'], row['sampled_at'], _key(connection),
            published_version=snapshot['version'])
    signing = verify(connection, current, body, expected)
    if rm.facts.timestamp(snapshot['computed_at']) != rm.facts.timestamp(expected['sampled_at']):
        raise rm.ProjectionUnavailable('Metadados de publicação de outro ponto; nenhum cálculo iniciado.')
    health = rm.projection_health(connection, current, rm.capture_namespace.oldest(connection, current))
    reasons = list(health['reason_codes'])
    if not frames.enabled(connection, current): reasons.append('REPORT_PRODUCER_DISABLED')
    if connection.scalar(select(rm.failure_groups.jobs.c.wave_id).where(
            rm.failure_groups.jobs.c.tenant_id == current['tenant_id'], rm.failure_groups.jobs.c.wave_id == wave)) is not None:
        reasons.append('REPORT_PUBLICATION_PENDING')
    if not current['baseline_complete']: reasons.append('BASELINE_EXPANSION_PENDING')
    info = dict(availability='STALE' if reasons else health['availability'], reason_codes=list(dict.fromkeys(reasons)),
        contract_version=snapshot['contract_version'], generation=snapshot['generation'], version=snapshot['version'],
        computed_at=snapshot['computed_at'])
    actual = rm.state(connection)
    latest = _metadata(connection, actual, wave)
    if ((actual['tenant_id'], actual['generation']) != (current['tenant_id'], current['generation'])
            or latest['version'] != snapshot['version'] or latest['computed_at'] != snapshot['computed_at']
            or connection.scalar(select(main.Wave.source_id).where(main.Wave.id == wave)) != owner
            or (connection.scalar(select(main.WaveRecoverySnapshot.wave_id).where(main.WaveRecoverySnapshot.wave_id == wave)) is not None) != saved
            or dict(_key(connection)) != dict(signing)):
        raise rm.ProjectionUnavailable('Referência mudou durante a leitura; reabra o relatório, sem recálculo.')
    if saved:
        from app import console_archive_index as index
        current_bundle = index._bundle(connection, actual, wave)
        if current_bundle is None or hashlib.sha256(rm.dumps(current_bundle).encode('utf-8')).hexdigest() != expected['data_generation']:
            raise rm.ArchivePending('Referência preservada mudou durante a leitura; reabra o relatório.')
    return dict(body, read_model=info)


def read(session, wave):
    from fastapi import HTTPException
    from app import console_read_models as rm, console_read_panels as panels
    if panels.current(session) is not None or session.info.get('console_projection_validation'):
        return None
    # Zero is an administrative policy key, never a report identity. Reject
    # invalid/overflowing HTTP IDs before a bigint lookup or global inheritance.
    if type(wave) is not int or not 0 < wave < 2**63:
        raise HTTPException(status_code=404, detail='Wave not found')
    # Explicitly uninstalled optional infrastructure is not a promoted route.
    # Once a route is enabled, missing bodies always fail closed below.
    if not inspect(session.connection()).has_table(rm.control.name):
        return None
    if not rm.route_enabled(session.connection(), 'wave-report', wave, fallback_global=True):
        return None
    try:
        result = payload(session.connection(), rm.state(session.connection()), wave)
        panels.note_http_read(result['read_model'])
        return result
    except LookupError as error:
        raise HTTPException(status_code=404, detail='Wave not found') from error
    except rm.ProjectionUnavailable as error:
        raise HTTPException(status_code=503, detail=str(error), headers={'Retry-After': '5'}) from error
