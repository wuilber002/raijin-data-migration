"""Signed continuations bound to one applied report metadata collection.

Root issues cursors only after coverage checks. Readers validate unchanged
collection revisions, not global copy progress; they never consolidate data.
"""

import base64
import hmac
import json
import re
import uuid

from sqlalchemy import BigInteger, Column, Integer, MetaData, String, Table, select, text

from app import console_report_records as records, console_report_page_tokens as tokens

VERSION = 1
MAX_TOKEN = 2048
metadata = MetaData()
control = Table('console_report_history_control', metadata,
    Column('id', Integer, primary_key=True), Column('protocol', Integer, nullable=False),
    Column('generation', String(32), nullable=False))
epochs = Table('console_report_history_epochs', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('wave_id', BigInteger, primary_key=True),
    Column('entity_type', String(64), primary_key=True), Column('epoch', String(32), nullable=False))
TRIGGER = 'console_report_history_revision'


def _states(connection):
    if connection.dialect.name == 'postgresql':
        value = connection.scalar(text('SELECT tgenabled FROM pg_trigger WHERE tgrelid=to_regclass(:table) '
            'AND tgname=:name AND NOT tgisinternal'), dict(table=records.records.name, name=TRIGGER))
        return [(None, value)]
    if connection.dialect.name != 'sqlite':
        raise ValueError('Unsupported history database')
    return [(operation, 'O' if connection.scalar(text("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' "
        'AND tbl_name=:table AND name=:name)'), dict(table=records.records.name,
            name=TRIGGER+'_'+operation.lower())) else None) for operation in ('INSERT', 'UPDATE', 'DELETE')]


def ready(connection):
    row = connection.execute(select(control).where(control.c.id == 1)).mappings().first()
    return bool(row and row['protocol'] == VERSION and tokens._hex(row['generation'])
        and all(value == 'O' for _, value in _states(connection)))


def install(connection):
    """Empty metadata and derived triggers only. Gaps invalidate old cursors."""
    from app import console_read_models as rm
    metadata.create_all(connection)
    row = connection.execute(select(control).where(control.c.id == 1)).mappings().first()
    if row and (row['protocol'] != VERSION or not tokens._hex(row['generation'])):
        return False
    states = _states(connection)
    if not row or any(value != 'O' for _, value in states):
        rm._upsert(connection, control, dict(id=1, protocol=VERSION, generation=uuid.uuid4().hex),
            ('id',), ('protocol', 'generation'))
    random = 'md5(random()::text||clock_timestamp()::text)' if connection.dialect.name == 'postgresql' else 'lower(hex(randomblob(16)))'
    def notify(alias):
        return f'''INSERT INTO console_report_history_epochs(tenant_id,wave_id,entity_type,epoch)
          VALUES({alias}.tenant_id,{alias}.wave_id,{alias}.entity_type,{random})
          ON CONFLICT(tenant_id,wave_id,entity_type) DO UPDATE SET epoch=excluded.epoch;'''
    for operation, value in states:
        if value is not None:
            continue  # A disabled PostgreSQL trigger is an operator decision.
        if connection.dialect.name == 'postgresql':
            connection.execute(text(f'''CREATE OR REPLACE FUNCTION {TRIGGER}() RETURNS trigger LANGUAGE plpgsql AS $fn$
              BEGIN IF TG_OP='UPDATE' AND OLD IS NOT DISTINCT FROM NEW THEN RETURN NULL; END IF;
              IF TG_OP<>'INSERT' THEN {notify('OLD')} END IF;
              IF TG_OP<>'DELETE' THEN {notify('NEW')} END IF;
              RETURN NULL; END $fn$'''))
            connection.execute(text(f'CREATE TRIGGER {TRIGGER} AFTER INSERT OR UPDATE OR DELETE ON {records.records.name} '
                f'FOR EACH ROW EXECUTE FUNCTION {TRIGGER}()'))
        else:
            changed = ' WHEN NOT ('+' AND '.join(f'OLD.{column.name} IS NEW.{column.name}' for column in records.records.c)+')' if operation == 'UPDATE' else ''
            notifications = (notify('OLD') if operation != 'INSERT' else '')+(notify('NEW') if operation != 'DELETE' else '')
            connection.execute(text(f'CREATE TRIGGER {TRIGGER}_{operation.lower()} AFTER {operation} ON {records.records.name}'
                f'{changed} BEGIN {notifications} END'))
    return ready(connection)


def fingerprint(connection, current, wave, kind):
    from app import console_read_models as rm
    if type(wave) is not int or wave < 1 or kind not in records.KINDS:
        raise ValueError('Invalid history collection')
    if not ready(connection):
        raise rm.ProjectionUnavailable('Históricos aguardando rastreamento íntegro das revisões.')
    epoch = connection.scalar(select(epochs.c.epoch).where(epochs.c.tenant_id == current['tenant_id'],
        epochs.c.wave_id == wave, epochs.c.entity_type == kind))
    if epoch is not None and not tokens._hex(epoch):
        raise rm.ProjectionUnavailable('Revisão do histórico incompatível.')
    return dict(v=VERSION, tenant=current['tenant_id'], generation=current['generation'], wave=wave,
        kind=kind, tracking=connection.scalar(select(control.c.generation).where(control.c.id == 1)), epoch=epoch)


def _position(kind, value):
    if (not isinstance(value, dict) or set(value) != ({'id', 'at'} if kind in records.TEMPORAL else {'id'})
            or type(value.get('id')) is not int or not 1 <= value['id'] <= 2**63-1):
        raise ValueError('Invalid history continuation')
    if kind in records.TEMPORAL:
        if not isinstance(value['at'], str) or len(value['at']) > 40 or records.facts.timestamp(value['at']) is None:
            raise ValueError('Invalid history timestamp')
    return value


def seal(stamp, position, key):
    if position is None:
        return None
    _position(stamp['kind'], position)
    payload = base64.urlsafe_b64encode(json.dumps(dict(stamp, after=position), separators=(',', ':'), allow_nan=False).encode()).decode().rstrip('=')
    result = payload+'.'+tokens._sign('history:'+payload, key)
    if len(result) > MAX_TOKEN:
        raise ValueError('Oversized history cursor')
    return result


def resume(cursor, stamp, key):
    if not isinstance(cursor, str) or not 1 <= len(cursor) <= MAX_TOKEN or cursor.count('.') != 1:
        raise ValueError('Invalid history token')
    payload, signature = cursor.split('.')
    if (not re.fullmatch('[A-Za-z0-9_-]+', payload) or not tokens._hex(signature, 64)
            or not hmac.compare_digest(signature, tokens._sign('history:'+payload, key))):
        raise ValueError('Invalid history signature')
    try:
        value = json.loads(base64.b64decode(payload+'='*((-len(payload))%4), altchars=b'-_', validate=True), object_pairs_hook=tokens._pairs)
    except (ValueError, UnicodeError, RecursionError) as error:
        raise ValueError('Invalid history payload') from error
    if not isinstance(value, dict) or set(value) != {*stamp, 'after'}:
        raise ValueError('Invalid history fields')
    if type(value.get('wave')) is not int or type(value.get('v')) is not int:
        raise ValueError('Invalid history identity')
    position = _position(stamp['kind'], value['after'])
    if any(type(value[name]) is not type(expected) or value[name] != expected for name, expected in stamp.items()):
        raise tokens.PageChanged('O histórico desta wave mudou; reabra o relatório antes de continuar.')
    return position


def issue(connection, current, wave, kind, position):
    return seal(fingerprint(connection, current, wave, kind), position, tokens.signing_key(connection)) if position else None


def continuation(connection, current, wave, kind, cursor, *, limit=records.PAGE_SIZE):
    from app import console_read_models as rm
    stamp = fingerprint(connection, current, wave, kind)
    key = tokens.signing_key(connection)
    position = resume(cursor, stamp, key)
    body = records._page_rows(connection, current, wave, kind, after=position, limit=limit)
    if fingerprint(connection, rm.state(connection), wave, kind) != stamp:
        raise tokens.PageChanged('O histórico mudou durante a leitura; reabra o relatório.')
    return dict(items=[vars(item) for item in body['items']], next=seal(stamp, body['next'], key))
