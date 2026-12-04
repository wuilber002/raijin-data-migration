"""Purpose-separated signed details of one immutable, published parent frame.

Tokens do not authorize users: HTTP callers first enforce authentication and
the promoted report gate. No naked artifact ID or current group head is a
substitute for the exact parent generation displayed in the console.
"""

import base64
import hmac
import json
import re

from sqlalchemy import select

from app import console_report_page_tokens as tokens

VERSION = 2
MAX_TOKEN = 2048
PURPOSE = 'wave-failure-details:'
ANCHOR = frozenset(('v', 'tenant', 'root', 'wave', 'source', 'frame', 'version', 'at', 'sample_size', 'group_count'))


class PageChanged(RuntimeError):
    pass


def key(connection):
    from app import console_read_models as rm
    row = connection.execute(select(tokens.control.c.protocol, tokens.control.c.signing_key)
        .where(tokens.control.c.id == 1)).first()
    if row is None or row.protocol != tokens.VERSION or not tokens._hex(row.signing_key, 64):
        raise rm.ProjectionUnavailable('Assinatura dos detalhes indisponível; nenhum reparo foi iniciado.')
    return row.signing_key


def _identity(value):
    return type(value) is int and 0 < value < 2**63


def _validate(value):
    from app import console_read_facts as facts
    if not isinstance(value, dict) or set(value) != ANCHOR | {'kind', 'position'}:
        raise ValueError('Invalid failure reference fields')
    if (type(value['v']) is not int or value['v'] != VERSION
            or not isinstance(value['tenant'], str) or not 1 <= len(value['tenant']) <= 64
            or not tokens._hex(value['root']) or not tokens._hex(value['frame'])
            or any(not _identity(value[name]) for name in ('wave', 'source', 'version'))
            or not isinstance(value['at'], str) or len(value['at']) > 40 or facts.timestamp(value['at']) is None
            or any(type(value[name]) is not int for name in ('sample_size', 'group_count'))
            or not 0 <= value['group_count'] <= value['sample_size'] <= 1000):
        raise ValueError('Invalid frozen failure point')
    if value['kind'] == 'groups':
        if not _identity(value['position']):
            raise ValueError('Invalid failure group position')
    elif value['kind'] == 'file':
        item = value['position']
        if (not isinstance(item, list) or len(item) != 3 or not _identity(item[0])
                or not tokens._hex(item[1]) or not tokens._hex(item[2], 64)):
            raise ValueError('Invalid failure file reference')
    else:
        raise ValueError('Invalid failure reference purpose')
    return value


def seal(anchor, kind, position, signing_key):
    if kind == 'groups' and position is None:
        return None
    value = _validate(dict(anchor, kind=kind, position=position))
    raw = json.dumps(value, separators=(',', ':'), ensure_ascii=True, allow_nan=False).encode('ascii')
    payload = base64.urlsafe_b64encode(raw).decode('ascii').rstrip('=')
    result = payload+'.'+tokens._sign(PURPOSE+payload, signing_key)
    if len(result) > MAX_TOKEN:
        raise ValueError('Failure reference exceeds fixed limit')
    return result


def resume(cursor, signing_key):
    if not isinstance(cursor, str) or not 1 <= len(cursor) <= MAX_TOKEN or cursor.count('.') != 1:
        raise ValueError('Invalid failure reference')
    payload, signature = cursor.split('.')
    if (not re.fullmatch('[A-Za-z0-9_-]+', payload) or not tokens._hex(signature, 64)
            or not hmac.compare_digest(signature, tokens._sign(PURPOSE+payload, signing_key))):
        raise ValueError('Invalid failure reference signature')
    try:
        raw = base64.b64decode(payload+'='*(-len(payload) % 4), altchars=b'-_', validate=True)
        value = json.loads(raw, object_pairs_hook=tokens._pairs)
        return _validate(value)
    except (ValueError, TypeError, UnicodeError, RecursionError) as error:
        raise ValueError('Invalid failure reference encoding') from error


def _anchor(current, row, page):
    from app import console_read_facts as facts
    return dict(v=VERSION, tenant=current['tenant_id'], root=current['generation'], wave=row['wave_id'],
        source=row['source_id'], frame=row['generation'], version=row['source_version'],
        at=facts.timestamp(row['sampled_at']).isoformat(), sample_size=page['sample_size'], group_count=page['group_count'])


def decorate(anchor, page, signing_key):
    """Only bounded DTO decoration; usable by Root or a proven continuation."""
    for item in page['items']:
        position = [item['representative_id'], item['artifact_id'], item['signature']]
        item['evidence_file'] = dict(cursor=seal(anchor, 'file', position, signing_key),
            filename=f'wave-{anchor["wave"]}-failure-{position[0]}.json',
            size_bytes=item['evidence_size_bytes'], media_type='application/json')
    page.update(protocol=VERSION, wave_id=anchor['wave'],
        next=seal(anchor, 'groups', page['next_before'], signing_key))
    return page


def initial(connection, current, row, page):
    """Root publishes references while parent and children share one savepoint."""
    from app import console_wave_report_frames as frames
    frames._check(connection, current)
    return decorate(_anchor(current, row, page), page, key(connection))


def prove(connection, current, wave, value):
    """Metadata only; signature has already been validated, HTTP auth is separate."""
    from app import main, console_read_models as rm, console_wave_report_frames as frames
    rm.failure_groups._owned(connection, current)
    if not _identity(wave) or value['wave'] != wave:
        raise ValueError('Failure reference belongs to another wave')
    if value['tenant'] != current['tenant_id'] or value['root'] != current['generation']:
        raise PageChanged('A geração do relatório mudou; reabra seus detalhes.')
    identity = connection.scalar(select(frames.heads.c.generation).where(
        frames.heads.c.tenant_id == current['tenant_id'], frames.heads.c.wave_id == wave))
    if identity != value['frame']:
        raise PageChanged('O relatório exibido foi substituído; reabra seus detalhes.')
    columns = [column for column in frames.entries.c if column.name != 'body_json']
    row = connection.execute(select(*columns).where(frames.entries.c.tenant_id == current['tenant_id'],
        frames.entries.c.generation == identity)).mappings().first()
    intent = rm.report_vectors.head(connection, current['tenant_id'])
    if (row is None or row['protocol'] != frames.VERSION or row['phase'] != 'PUBLISHED'
            or row['root_generation'] != value['root'] or row['wave_id'] != wave
            or row['source_id'] != value['source'] or row['source_version'] != value['version']
            or rm.facts.timestamp(row['sampled_at']).isoformat() != value['at']):
        raise PageChanged('O ponto do relatório mudou; reabra seus detalhes.')
    if (not frames.enabled(connection, current) or not intent or not intent['enabled']
            or not current['capture_enabled'] or not current['baseline_complete']
            or row['source_version'] > current['version'] or not rm.scopes.covers_reader(connection, 'wave', wave)):
        raise rm.ProjectionUnavailable('Detalhes fora da cobertura ativa; nenhum cálculo iniciado.')
    if (connection.scalar(select(main.Wave.source_id).where(main.Wave.id == wave)) != value['source']
            or connection.scalar(select(main.WaveRecoverySnapshot.wave_id).where(main.WaveRecoverySnapshot.wave_id == wave)) is not None):
        raise PageChanged('O proprietário ou tipo do relatório mudou; reabra seus detalhes.')
    return row


def continuation(connection, current, wave, cursor, *, limit=5):
    from app import console_read_models as rm
    if type(limit) is not int or not 1 <= limit <= rm.failure_groups.PAGE_SIZE:
        raise ValueError('Invalid failure page size')
    signing_key = key(connection)
    value = resume(cursor, signing_key)
    if value['kind'] != 'groups':
        raise ValueError('A file reference cannot be a group cursor')
    prove(connection, current, wave, value)
    anchor = {name: value[name] for name in ANCHOR}
    head = dict(generation=value['frame'], source_id=value['source'], source_version=value['version'],
        sampled_at=value['at'], sample_size=value['sample_size'], group_count=value['group_count'])
    result = rm.failure_groups._page_at(connection, current, wave, head, before=value['position'], limit=limit)
    result = decorate(anchor, result, signing_key)
    prove(connection, rm.state(connection), wave, value)
    if key(connection) != signing_key:
        raise PageChanged('A assinatura mudou durante a leitura; reabra o relatório.')
    return result
