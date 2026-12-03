"""Attempt-local cursors over mutable, already-persisted Batch reason pages.

Only real changes to derived counters/reasons rotate an attempt epoch. Copy
progress and unrelated Root publications do not. A missing capture trigger
closes reads; repairing its gap rotates a small global tracking generation,
invalidating old cursors without scanning any history. Tokens confer no auth.
"""

import base64
import hashlib
import hmac
import json
import re
import secrets
import uuid

from sqlalchemy import BigInteger,Column,Integer,MetaData,String,Table,inspect,select,text

VERSION=1
MAX_TOKEN=8192
metadata=MetaData()
control=Table('console_report_page_control',metadata,
    Column('id',Integer,primary_key=True),Column('protocol',Integer,nullable=False),
    Column('generation',String(32),nullable=False),Column('signing_key',String(64),nullable=False))
epochs=Table('console_batch_page_epochs',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('attempt_id',BigInteger,primary_key=True),
    Column('epoch',String(32),nullable=False))
SOURCES=(('counts','console_read_cells','scope_id'),('reasons','console_batch_reason_groups','attempt_id'))


class PageChanged(RuntimeError):
    """The caller must restart this history, not merge different revisions."""


def _hex(value,size=32):
    return isinstance(value,str) and re.fullmatch('[0-9a-f]{'+str(size)+'}',value) is not None


def _trigger_states(connection):
    states=[]
    for family,table,_ in SOURCES:
        name='console_report_page_revision_'+family
        if connection.dialect.name=='postgresql':
            value=connection.scalar(text('SELECT tgenabled FROM pg_trigger WHERE tgrelid=to_regclass(:table) '
                'AND tgname=:name AND NOT tgisinternal'),dict(table=table,name=name))
            states.append((family,table,name,None,value))
        elif connection.dialect.name=='sqlite':
            for operation in ('INSERT','UPDATE','DELETE'):
                found=connection.scalar(text("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' "
                    'AND tbl_name=:table AND name=:name)'),dict(table=table,name=name+'_'+operation.lower()))
                states.append((family,table,name,operation,'O' if found else None))
        else:raise ValueError('Unsupported report pagination database')
    return states


def ready(connection):
    row=connection.execute(select(control).where(control.c.id==1)).mappings().first()
    return bool(row and row['protocol']==VERSION and _hex(row['generation']) and _hex(row['signing_key'],64)
        and all(value=='O' for *_,value in _trigger_states(connection)))


def diagnostics(connection):
    """Admin metadata only; never serialize signing material or history."""
    if not inspect(connection).has_table(control.name):
        return dict(installed=False,ready=False,protocol=None,generation=None)
    row=connection.execute(select(control.c.protocol,control.c.generation).where(control.c.id==1)).mappings().first()
    return dict(installed=row is not None,ready=ready(connection),protocol=row['protocol'] if row else None,
        generation=row['generation'] if row and _hex(row['generation']) else None)


def install(connection):
    """Small metadata/derived triggers only; never activate/rebuild Batch."""
    metadata.create_all(connection)
    states=_trigger_states(connection)
    row=connection.execute(select(control).where(control.c.id==1)).mappings().first()
    if row is not None and (row['protocol']!=VERSION or not _hex(row['generation']) or not _hex(row['signing_key'],64)):
        # Optional reader tracking must stay closed without taking unrelated
        # platform services down or silently downgrading an unknown protocol.
        return False
    if row is None or any(value!='O' for *_,value in states):
        from app import console_read_models as rm
        rm._upsert(connection,control,dict(id=1,protocol=VERSION,generation=uuid.uuid4().hex,
            signing_key=row['signing_key'] if row is not None else secrets.token_hex(32)),
            ('id',),('protocol','generation'))
    for family,table,name,operation,value in states:
        if value is not None:
            continue  # Never silently re-enable an operator-disabled trigger.
        attempt='scope_id' if family=='counts' else 'attempt_id'
        random="md5(random()::text||clock_timestamp()::text)" if connection.dialect.name=='postgresql' else 'lower(hex(randomblob(16)))'
        def notify(alias):
            condition=f"{alias}.scope_type='batch-attempt'" if family=='counts' else 'true'
            return f"""INSERT INTO console_batch_page_epochs(tenant_id,attempt_id,epoch)
              SELECT {alias}.tenant_id,{alias}.{attempt},{random} WHERE {condition}
              ON CONFLICT(tenant_id,attempt_id) DO UPDATE SET epoch=excluded.epoch;"""
        if connection.dialect.name=='postgresql':
            connection.execute(text(f"""CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $fn$
              BEGIN IF TG_OP='UPDATE' AND OLD IS NOT DISTINCT FROM NEW THEN RETURN NULL; END IF;
              IF TG_OP<>'INSERT' THEN {notify('OLD')} END IF;
              IF TG_OP<>'DELETE' THEN {notify('NEW')} END IF;
              RETURN NULL; END $fn$"""))
            connection.execute(text(f'CREATE TRIGGER {name} AFTER INSERT OR UPDATE OR DELETE ON {table} '
                f'FOR EACH ROW EXECUTE FUNCTION {name}()'))
        else:
            from app import console_read_models as rm,console_batch_reasons as reasons
            source=rm.cells if family=='counts' else reasons.groups
            changed=' WHEN NOT ('+' AND '.join(f'OLD.{column.name} IS NEW.{column.name}' for column in source.c)+')' if operation=='UPDATE' else ''
            notifications=(notify('OLD') if operation!='INSERT' else '')+(notify('NEW') if operation!='DELETE' else '')
            connection.execute(text(f'CREATE TRIGGER {name}_{operation.lower()} AFTER {operation} ON {table}'
                f'{changed} BEGIN {notifications} END'))
    return ready(connection)


def fingerprint(connection,current,attempt):
    from app import console_read_models as rm,console_batch_results as results
    results._identity(attempt)
    if not ready(connection):
        raise rm.ProjectionUnavailable('Paginação Batch aguardando rastreamento íntegro das revisões.')
    tracking=connection.scalar(select(control.c.generation).where(control.c.id==1))
    epoch=connection.scalar(select(epochs.c.epoch).where(epochs.c.tenant_id==current['tenant_id'],epochs.c.attempt_id==attempt))
    if epoch is not None and not _hex(epoch):
        raise rm.ProjectionUnavailable('Revisão da paginação Batch incompatível.')
    return dict(v=VERSION,attempt=attempt,tenant=current['tenant_id'],generation=current['generation'],tracking=tracking,epoch=epoch)


def _pairs(items):
    value={}
    for key,item in items:
        if key in value:raise ValueError('Duplicate report cursor field')
        value[key]=item
    return value


def signing_key(connection):
    """Server-private signing material; never part of tokens or diagnostics."""
    from app import console_read_models as rm
    value=connection.scalar(select(control.c.signing_key).where(control.c.id==1))
    if not _hex(value,64):raise rm.ProjectionUnavailable('Assinatura da paginação indisponível.')
    return value


def _sign(payload,key):
    if not _hex(key,64):raise ValueError('Invalid server pagination key')
    return hmac.new(bytes.fromhex(key),payload.encode('ascii'),hashlib.sha256).hexdigest()


def encode(stamp,after,*,key):
    from app import console_batch_reasons as reasons
    position=reasons.validate_after(after)
    if position is None:return None
    raw=json.dumps(dict(stamp,after=position),separators=(',',':'),allow_nan=False).encode()
    payload=base64.urlsafe_b64encode(raw).decode().rstrip('=')
    token=payload+'.'+_sign(payload,key)
    if len(token)>MAX_TOKEN:raise ValueError('Report cursor exceeds its bounded envelope')
    return token


def resume(token,stamp,*,key):
    from app import console_batch_reasons as reasons
    if not isinstance(token,str) or not 1<=len(token)<=MAX_TOKEN or token.count('.')!=1:
        raise ValueError('Invalid report cursor encoding')
    payload,signature=token.split('.')
    if not payload or re.fullmatch('[A-Za-z0-9_-]+',payload) is None or not _hex(signature,64):
        raise ValueError('Invalid report cursor encoding')
    if not hmac.compare_digest(signature,_sign(payload,key)):
        raise ValueError('Invalid report cursor signature')
    try:
        value=json.loads(base64.b64decode(payload+'='*((-len(payload))%4),altchars=b'-_',validate=True),object_pairs_hook=_pairs)
    except (ValueError,UnicodeError,RecursionError) as error:
        raise ValueError('Invalid report cursor payload') from error
    if not isinstance(value,dict) or set(value)!={*stamp,'after'}:
        raise ValueError('Invalid report cursor fields')
    if type(value.get('v')) is not int or type(value.get('attempt')) is not int:
        raise ValueError('Invalid report cursor identity')
    position=reasons.validate_after(value['after'])
    if position is None:raise ValueError('Missing report continuation position')
    if any(type(value[name]) is not type(expected) or value[name]!=expected for name,expected in stamp.items()):
        raise PageChanged('A evidência desta tentativa mudou; recarregue seus motivos antes de continuar.')
    return position
