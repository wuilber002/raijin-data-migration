"""Explicit bounded point-details for text exceeding a report preview.

Each chunk is the current operational field at one SELECT, not an immutable
concatenated export. Authorization/publication/cohort fences belong to the
caller. This path never enumerates history or computes a text/global total.
"""

from sqlalchemy import func, select

from app import console_report_records as records

MAX_CHUNK = 8192
MAX_OFFSET = 2**31-2
# Waves are single-record text details, NOT a newly enumerated history kind.
FIELDS = {kind: frozenset(records.FIELDS[kind]) & records.TEXT_FIELDS for kind in records.KINDS}
FIELDS['waves'] = frozenset({'restore_reapproval_reason'})


def _slice(value,offset,limit):
    from app import console_read_models as rm
    more=value is not None and len(value)>limit
    following=offset+limit if more and offset+limit<=MAX_OFFSET else None
    return dict(offset=offset,text=value[:limit] if value is not None else None,next_offset=following,more=more,
        offset_limit_reached=bool(more and following is None),observed_at=rm.now(),
        reference='CURRENT_OPERATIONAL_TEXT',consistency='CURRENT_CHUNK_ONLY')


def chunk(connection, wave, kind, identity, field, *, offset=0, limit=MAX_CHUNK):
    if (kind not in FIELDS or field not in FIELDS[kind]
            or type(wave) is not int or not 1 <= wave <= 2**63-1
            or type(identity) is not int or not 1 <= identity <= 2**63-1
            or type(offset) is not int or not 0 <= offset <= MAX_OFFSET
            or type(limit) is not int or not 1 <= limit <= MAX_CHUNK):
        raise ValueError('Invalid report text detail')
    from app import main
    table = {'tasks': main.Task.__table__, 'restore_attempts': main.RestoreAttempt.__table__,
        'transfer_lane_segments': main.TransferLaneSegment.__table__,
        'transfer_dispatch_batches': main.TransferDispatchBatch.__table__, 'waves': main.Wave.__table__}[kind]
    # One character of lookahead, NOT length(full_text), COUNT or a full ORM row.
    row = connection.execute(select(func.substr(table.c[field], offset+1, limit+1).label('text')).where(
        table.c.id == identity, (table.c.id if kind == 'waves' else table.c.wave_id) == wave)).mappings().first()
    if row is None:
        raise LookupError('Report text no longer belongs to this wave')
    return dict(wave_id=wave,entity_type=kind,entity_id=identity,field=field,**_slice(row['text'],offset,limit))


def evidence_chunk(connection,kind,identity,*,offset=0,limit=MAX_CHUNK):
    """Global evidence link, including events without a wave; caller gates it."""
    if (kind not in ('tasks','events') or type(identity) is not int or not 0<identity<2**63
            or type(offset) is not int or not 0<=offset<=MAX_OFFSET
            or type(limit) is not int or not 1<=limit<=MAX_CHUNK):
        raise ValueError('Invalid evidence text detail')
    from app import main
    table=(main.Task if kind=='tasks' else main.Event).__table__;field='error' if kind=='tasks' else 'message'
    row=connection.execute(select(table.c.wave_id,func.substr(table.c[field],offset+1,limit+1).label('text'))
        .where(table.c.id==identity)).first()
    if row is None:raise LookupError('Evidence no longer exists')
    return dict(wave_id=row[0],entity_type=kind,entity_id=identity,field=field,**_slice(row[1],offset,limit))
