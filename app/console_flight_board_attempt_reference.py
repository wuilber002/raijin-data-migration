"""Unfenced, bounded original restore-attempt reference for a board wave.

This module does not install a worker, persist checkpoints, fence concurrent
mutations or approve any reader. In particular, the source closure currently
does not cover restore_attempts. The caller must supply an independent fence.
"""
import json
import re

from sqlalchemy import select

from app import console_read_facts as facts
from app.console_source_completion_originals import Originals, ROW_BYTES, MAX_PAGE, OriginalInputUnavailable

VERSION = 1
MAX_CHECKPOINT = 2048


def initial(wave_id, ceiling):
    if type(wave_id) is not int or not 0 < wave_id < 2**63 or type(ceiling) is not int or not 0 <= ceiling < 2**63:
        raise ValueError('Invalid attempt reference scope')
    return dict(wave_id=wave_id, ceiling=ceiling, cursor=0, count=0, latest_id=None, latest_at=None, done=False)


def _validated(state):
    if type(state) is not dict or set(state) != set(initial(state.get('wave_id'), state.get('ceiling'))):
        raise ValueError('Invalid attempt reference checkpoint')
    if (type(state['cursor']) is not int or not 0 <= state['cursor'] <= state['ceiling']
            or type(state['count']) is not int or not 0 <= state['count'] <= state['cursor']
            or type(state['done']) is not bool):
        raise ValueError('Invalid attempt reference progress')
    identity, stamp = state['latest_id'], state['latest_at']
    if state['count'] == 0:
        if identity is not None or stamp is not None:
            raise ValueError('Invalid empty attempt reference')
    else:
        if type(identity) is not int or not 0 < identity <= state['cursor'] or stamp is None:
            raise ValueError('Invalid latest attempt reference')
        stamp = facts.timestamp(stamp)
        if stamp is None:
            raise ValueError('Invalid latest attempt timestamp')
    return {**state, 'latest_at': stamp}


def _identity(generation, execution):
    if any(type(value) is not str or re.fullmatch(r'[a-f0-9]{32}',value) is None for value in (generation,execution)):
        raise ValueError('Invalid attempt reference identity')


def _pairs(pairs):
    result = {}
    for key,value in pairs:
        if key in result: raise ValueError('Duplicate attempt reference field')
        result[key]=value
    return result


def encode_checkpoint(state, *, generation, execution_id):
    _identity(generation,execution_id)
    state=_validated(state)
    body={**state,'latest_at':state['latest_at'].isoformat() if state['latest_at'] else None}
    raw=json.dumps(dict(protocol=VERSION,generation=generation,execution_id=execution_id,state=body),sort_keys=True,separators=(',',':'))
    if len(raw)>MAX_CHECKPOINT: raise ValueError('Attempt checkpoint too large')
    return raw


def decode_checkpoint(raw, *, generation, execution_id, wave_id):
    _identity(generation,execution_id)
    if type(raw) is not str or len(raw)>MAX_CHECKPOINT: raise ValueError('Invalid attempt checkpoint size')
    try:
        body=json.loads(raw,object_pairs_hook=_pairs)
        if (type(body) is not dict or set(body)!={'protocol','generation','execution_id','state'}
                or type(body['protocol']) is not int or body['protocol']!=VERSION
                or body['generation']!=generation or body['execution_id']!=execution_id):
            raise ValueError('Incompatible attempt checkpoint')
        state=_validated(body['state'])
        if state['wave_id']!=wave_id or type(wave_id) is not int: raise ValueError('Attempt wave changed')
        return state
    except (KeyError,TypeError,OverflowError,RecursionError,json.JSONDecodeError) as error:
        raise ValueError('Invalid attempt checkpoint') from error


def admitted_start(connection, source_id, wave_id, *, budget_seconds=2., max_bytes=16*1024*1024):
    from app.main import Wave,RestoreAttempt
    with Originals(connection,source_id,budget_seconds=budget_seconds,max_bytes=max_bytes) as original:
        original._reserve(ROW_BYTES)
        if connection.scalar(select(Wave.source_id).where(Wave.id==wave_id))!=source_id:
            raise OriginalInputUnavailable('ORIGINAL_REFERENCE_SCOPE_CHANGED')
        original._reserve(ROW_BYTES)
        ceiling=connection.scalar(select(RestoreAttempt.id).order_by(RestoreAttempt.id.desc()).limit(1)) or 0
        original.check()
        return initial(wave_id,ceiling)


def admitted_page(connection, source_id, wave_id, after, *, ceiling, limit=100,
                  budget_seconds=2., max_bytes=16*1024*1024):
    from app.main import Wave,RestoreAttempt
    initial(wave_id,ceiling)
    if type(after) is not int or not 0<=after<=ceiling or type(limit) is not int or not 1<=limit<=MAX_PAGE:
        raise ValueError('Invalid attempt reference page')
    with Originals(connection,source_id,budget_seconds=budget_seconds,max_bytes=max_bytes) as original:
        original._reserve(ROW_BYTES)
        if connection.scalar(select(Wave.source_id).where(Wave.id==wave_id))!=source_id:
            raise OriginalInputUnavailable('ORIGINAL_REFERENCE_SCOPE_CHANGED')
        original._reserve(limit*ROW_BYTES)
        rows=list(connection.execute(select(RestoreAttempt.id,RestoreAttempt.wave_id,RestoreAttempt.created_at)
            .where(RestoreAttempt.id>after,RestoreAttempt.id<=ceiling).order_by(RestoreAttempt.id).limit(limit)).mappings())
        original.check()
        return rows


def advance(state, rows, limit=MAX_PAGE):
    state=_validated(state)
    if state['done'] or type(limit) is not int or not 1<=limit<=MAX_PAGE or len(rows)>limit:
        raise ValueError('Invalid attempt reference page')
    value=dict(state)
    for row in rows:
        identity=row['id']
        if type(identity) is not int or not value['cursor']<identity<=value['ceiling']:
            raise ValueError('Invalid attempt reference order')
        value['cursor']=identity
        if row['wave_id']!=value['wave_id']: continue
        stamp=facts.timestamp(row['created_at'])
        if stamp is None: raise ValueError('Missing attempt creation time')
        value['count']+=1
        if value['count']>=2**63: raise ValueError('Attempt count overflow')
        if value['latest_at'] is None or (stamp,identity)>(value['latest_at'],value['latest_id']):
            value.update(latest_at=stamp,latest_id=identity)
    value['done']=len(rows)<limit
    return _validated(value)


def result(state):
    state=_validated(state)
    if not state['done']: raise ValueError('Incomplete attempt reference')
    return dict(restore_attempt_count=state['count'],latest_restore_attempt=(
        dict(id=state['latest_id'],created_at=state['latest_at']) if state['count'] else None))
