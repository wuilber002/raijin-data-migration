"""Explicit resource-admitted, atomic-per-wave conversion of legacy Texts.

This administrative input migration is NEVER run by GET, Root or startup.
It reads a permitted original row once, not repeated growing-offset substrings.
The stamped three-head publication is the durable per-wave checkpoint. A crash
or exhausted budget rolls back all new fragments/heads; retry skips a matching
completed wave. Original evidence, settings, domain and reader flags are intact.
"""

import math
import time

from sqlalchemy import LargeBinary,func,select,text

from app import console_recovery_fragments as source

LOCK_ID=818001659
DEFAULT_MAX_BYTES=16*1024*1024
# Three PostgreSQL Text values; a larger administrative request is not a way to
# bypass the physical type limit. Raising the default is an operator decision.
MAX_BYTES=3*(2**30-1)
MAX_SECONDS=900
COMPONENT='console-archive-normalizer'


def _clock():return time.monotonic()


def _options(wave,max_bytes=DEFAULT_MAX_BYTES,budget_seconds=2.0):
    if type(wave)is not int or not 0<wave<2**63:
        raise ValueError('A positive wave ID is required')
    if type(max_bytes)is not int or not 1<=max_bytes<=MAX_BYTES:
        raise ValueError('Invalid legacy archive byte admission')
    try:
        valid=type(budget_seconds)in(int,float)and math.isfinite(budget_seconds)and .01<=budget_seconds<=MAX_SECONDS
    except OverflowError:valid=False
    if not valid:raise ValueError('Archive normalization budget must be .01..900 seconds')


def _policy(connection,seconds,*,readonly=False):
    if connection.dialect.name=='postgresql':
        if readonly:connection.execute(text('SET TRANSACTION READ ONLY'))
        connection.execute(text(f"SET LOCAL statement_timeout='{max(1,int(seconds*1000))}ms'"))
        connection.execute(text("SET LOCAL lock_timeout='250ms'"))
        if connection.scalar(text('SHOW server_encoding'))!='UTF8':
            raise ValueError('Legacy admission requires a UTF-8 PostgreSQL database')
    elif connection.dialect.name=='sqlite':
        if connection.scalar(text('PRAGMA encoding'))!='UTF-8':
            raise ValueError('Legacy admission requires a UTF-8 SQLite database')
    else:raise ValueError('Unsupported archive normalization database')


def _reference(connection,wave):
    """Metadata only; unknown protocol/partial references must not be replaced."""
    from app import main,console_read_models as rm
    owner=connection.scalar(select(main.Wave.source_id).where(main.Wave.id==wave))
    if type(owner)is not int or owner<=0:
        raise rm.ProjectionUnavailable('Wave do histórico ausente; nenhuma conversão iniciada.')
    stamp=source.stamp(connection,wave)
    if stamp is None:raise rm.ProjectionUnavailable('Captura histórica ausente; nenhuma conversão iniciada.')
    refs=list(connection.execute(select(source.heads.c.kind,source.heads.c.artifact_id)
        .where(source.heads.c.wave_id==wave).limit(len(source.FIELDS)+1)))
    if refs:
        if len(refs)!=len(source.FIELDS)or {row.kind for row in refs}!=set(source.FIELDS):
            raise rm.ProjectionUnavailable('Referências históricas incompletas; revisão administrativa necessária.')
        for row in refs:
            if not source._hex(row.artifact_id):
                raise rm.ProjectionUnavailable('Referência histórica incompatível.')
            doc=connection.execute(select(source.documents.c.protocol,source.documents.c.wave_id,source.documents.c.kind)
                .where(source.documents.c.artifact_id==row.artifact_id)).first()
            if doc is None or doc.protocol!=source.VERSION or doc.wave_id!=wave or doc.kind!=row.kind:
                raise rm.ProjectionUnavailable('Protocolo/referência histórica incompatível; não será substituído.')
        try:normalized=source.bundle(connection,wave)
        except rm.ProjectionUnavailable:normalized=None  # Only known V1 mirrors; explicit original can replace a stale/invalid one.
        if normalized is not None:return dict(wave_id=wave,source_id=owner,state='NORMALIZED',capture=normalized)
    return dict(wave_id=wave,source_id=owner,state='LEGACY',stamp=stamp)


def _verify(connection,wave,reference):
    from app import main,console_read_models as rm
    stamp=reference.get('stamp')or reference['capture']['stamp']
    if (source.stamp(connection,wave)!=stamp or connection.scalar(select(main.Wave.source_id)
            .where(main.Wave.id==wave))!=reference['source_id']):
        raise rm.ProjectionUnavailable('Versão/dono do histórico alterado durante a conversão; tente novamente.')


def _sizes(connection,wave,reference):
    from app import main,console_read_models as rm
    table=main.WaveRecoverySnapshot.__table__
    # octet_length(text) reads the stored byte size in PostgreSQL/UTF8, not the
    # growing string length/offset. Test its actual buffers on toasted inputs.
    size=lambda column:func.octet_length(column)if connection.dialect.name=='postgresql'else func.length(column.cast(LargeBinary))
    row=connection.execute(select(*(size(table.c[field]).label(field)for field in source.FIELDS))
        .where(table.c.wave_id==wave)).mappings().first()
    if row is None or any(type(row[field])is not int or not 0<=row[field]<=2**30-1 for field in source.FIELDS):
        raise rm.ProjectionUnavailable('Tamanho da captura histórica ausente/incompatível.')
    _verify(connection,wave,reference)
    sizes={field:row[field]for field in source.FIELDS}
    return dict(reference,size_bytes=sizes,total_bytes=sum(sizes.values()))


def inspect_archive(engine,wave):
    """Explicit CLI inspection, one wave. Never installs/starts work or scans IDs."""
    _options(wave)
    with engine.connect()as connection:
        _policy(connection,2.0,readonly=True)
        reference=_reference(connection,wave)
        if reference['state']=='LEGACY':return _sizes(connection,wave,reference)
        _verify(connection,wave,reference)
        return reference


def read_originals(connection,wave,reference,*,max_bytes,check):
    """Explicit admitted caller only. Returns None instead of reading over cap.

    Writer holds the historical row; read-only reference holds an RR snapshot
    and rechecks its proof after closing that snapshot. Never called by a GET.
    """
    _options(wave,max_bytes)
    if not callable(check):raise ValueError('Original read requires a budget guard')
    from app import main,console_read_models as rm
    reference=_sizes(connection,wave,reference);check()
    if reference['total_bytes']>max_bytes:return reference,None
    table=main.WaveRecoverySnapshot.__table__
    row=connection.execute(select(*(table.c[field]for field in source.FIELDS)).where(table.c.wave_id==wave)).mappings().one()
    check()
    if any(not isinstance(row[field],str)for field in source.FIELDS):
        raise rm.ProjectionUnavailable('Conteúdo histórico incompatível; transação preservada.')
    bodies=dict(row);actual={}
    for field,body in bodies.items():
        actual[field]=0
        for start in range(0,len(body),source.PART_CHARS):
            check();actual[field]+=len(body[start:start+source.PART_CHARS].encode('utf-8'))
    check()
    if actual!=reference['size_bytes']or sum(actual.values())>max_bytes:
        raise rm.ProjectionUnavailable('Admissão histórica mudou; transação desfeita.')
    _verify(connection,wave,reference)
    return reference,bodies


def normalize(engine,wave,*,max_bytes=DEFAULT_MAX_BYTES,budget_seconds=2.0,rebuild=False):
    """One explicitly admitted unit. No provider calls, automatic scheduling or DDL."""
    _options(wave,max_bytes,budget_seconds)
    if type(rebuild)is not bool:raise ValueError('Archive rebuild intent must be explicit boolean')
    from app import main,console_read_models as rm,console_generation_admin as admin
    table=main.WaveRecoverySnapshot.__table__
    with admin.admitted(engine,component=COMPONENT):
        with rm.projection_transaction(engine)as connection:
            _policy(connection,budget_seconds)
            if connection.dialect.name=='postgresql'and not connection.scalar(
                    text('SELECT pg_try_advisory_xact_lock(:key)'),dict(key=LOCK_ID)):
                return dict(state='BUSY',wave_id=wave)
            deadline=_clock()+budget_seconds
            timeout_bucket=None
            def check():
                nonlocal timeout_bucket
                remaining=deadline-_clock()
                if remaining<=0:
                    raise rm.ProjectionUnavailable('Orçamento da conversão encerrado; transação desfeita, evidência original preservada.')
                # Bound each subsequent statement by the remaining window.
                # Update at most once per elapsed second, not once per part.
                bucket=int(remaining)
                if connection.dialect.name=='postgresql'and bucket!=timeout_bucket:
                    connection.execute(text(f"SET LOCAL statement_timeout='{max(1,int(remaining*1000))}ms'"))
                    timeout_bucket=bucket
            check()
            # Lock only this immutable legacy capture, never a live transfer,
            # source or inventory range. Other waves/readers continue normally.
            if connection.scalar(select(table.c.wave_id).where(table.c.wave_id==wave).with_for_update(read=True))is None:
                raise rm.ProjectionUnavailable('Captura histórica ausente; nenhuma conversão iniciada.')
            reference=_reference(connection,wave)
            if reference['state']=='NORMALIZED'and not rebuild:
                _verify(connection,wave,reference)
                check()
                return dict(reference,changed=False)
            if reference['state']=='NORMALIZED':
                reference=dict(wave_id=wave,source_id=reference['source_id'],state='LEGACY',stamp=reference['capture']['stamp'])
            reference,bodies=read_originals(connection,wave,reference,max_bytes=max_bytes,check=check)
            if bodies is None:
                return dict(reference,state='ADMISSION_REQUIRED',max_bytes=max_bytes,changed=False)
            source.record(connection,wave,bodies,rm.now(),check=check)
            check()
            captured=source.bundle(connection,wave)
            _verify(connection,wave,reference)
            check()
            return dict(wave_id=wave,source_id=reference['source_id'],state='NORMALIZED',changed=True,capture=captured)
