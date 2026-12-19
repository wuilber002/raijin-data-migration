"""Bounded original-task reference for one board wave.

This fold is deliberately not a freshness fence.  It reads original task rows
in primary-key pages and never uses Root packets or the board projection as an
oracle.  A caller must add independent mutation coverage and a second pass
before this result can contribute to reader approval.
"""
import json
import re

from sqlalchemy import select

from app.console_source_completion_originals import Originals, ROW_BYTES, MAX_PAGE, OriginalInputUnavailable

VERSION = 1
MAX_CHECKPOINT = 1536


def initial(wave_id, ceiling):
    if (type(wave_id) is not int or not 0 < wave_id < 2**63
            or type(ceiling) is not int or not 0 <= ceiling < 2**63):
        raise ValueError('Invalid task reference scope')
    return dict(wave_id=wave_id, ceiling=ceiling, cursor=0,
                latest_id=None, latest_state=None, done=False)


def _validated(state):
    if type(state) is not dict or set(state) != set(initial(state.get('wave_id'), state.get('ceiling'))):
        raise ValueError('Invalid task reference checkpoint')
    if (type(state['cursor']) is not int or not 0 <= state['cursor'] <= state['ceiling']
            or type(state['done']) is not bool):
        raise ValueError('Invalid task reference progress')
    identity, task_state = state['latest_id'], state['latest_state']
    if identity is None:
        if task_state is not None:
            raise ValueError('Invalid empty task reference')
    elif (type(identity) is not int or not 0 < identity <= state['cursor']
            or type(task_state) is not str or not 1 <= len(task_state) <= 16):
        raise ValueError('Invalid latest task reference')
    return dict(state)


def _identity(generation, execution):
    if any(type(value) is not str or re.fullmatch(r'[a-f0-9]{32}', value) is None
           for value in (generation, execution)):
        raise ValueError('Invalid task reference identity')


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('Duplicate task reference field')
        result[key] = value
    return result


def encode_checkpoint(state, *, generation, execution_id):
    _identity(generation, execution_id)
    body = dict(protocol=VERSION, generation=generation, execution_id=execution_id,
                state=_validated(state))
    raw = json.dumps(body, sort_keys=True, separators=(',', ':'))
    if len(raw) > MAX_CHECKPOINT:
        raise ValueError('Task checkpoint too large')
    return raw


def decode_checkpoint(raw, *, generation, execution_id, wave_id):
    _identity(generation, execution_id)
    if type(raw) is not str or len(raw) > MAX_CHECKPOINT:
        raise ValueError('Invalid task checkpoint size')
    try:
        body = json.loads(raw, object_pairs_hook=_pairs)
        if (type(body) is not dict or set(body) != {'protocol', 'generation', 'execution_id', 'state'}
                or type(body['protocol']) is not int or body['protocol'] != VERSION
                or body['generation'] != generation or body['execution_id'] != execution_id):
            raise ValueError('Incompatible task checkpoint')
        state = _validated(body['state'])
        if type(wave_id) is not int or state['wave_id'] != wave_id:
            raise ValueError('Task wave changed')
        return state
    except (KeyError, TypeError, OverflowError, RecursionError, json.JSONDecodeError) as error:
        raise ValueError('Invalid task checkpoint') from error


def admitted_start(connection, source_id, wave_id, *, budget_seconds=2., max_bytes=16*1024*1024):
    from app.main import Task, Wave
    with Originals(connection, source_id, budget_seconds=budget_seconds, max_bytes=max_bytes) as original:
        original._reserve(ROW_BYTES)
        if connection.scalar(select(Wave.source_id).where(Wave.id == wave_id)) != source_id:
            raise OriginalInputUnavailable('ORIGINAL_REFERENCE_SCOPE_CHANGED')
        original._reserve(ROW_BYTES)
        ceiling = connection.scalar(select(Task.id).order_by(Task.id.desc()).limit(1)) or 0
        original.check()
        return initial(wave_id, ceiling)


def admitted_page(connection, source_id, wave_id, after, *, ceiling, limit=100,
                  budget_seconds=2., max_bytes=16*1024*1024):
    from app.main import Task, Wave
    initial(wave_id, ceiling)
    if type(after) is not int or not 0 <= after <= ceiling or type(limit) is not int or not 1 <= limit <= MAX_PAGE:
        raise ValueError('Invalid task reference page')
    with Originals(connection, source_id, budget_seconds=budget_seconds, max_bytes=max_bytes) as original:
        original._reserve(ROW_BYTES)
        if connection.scalar(select(Wave.source_id).where(Wave.id == wave_id)) != source_id:
            raise OriginalInputUnavailable('ORIGINAL_REFERENCE_SCOPE_CHANGED')
        original._reserve(limit * ROW_BYTES)
        rows = list(connection.execute(select(Task.id, Task.wave_id, Task.state)
            .where(Task.id > after, Task.id <= ceiling).order_by(Task.id).limit(limit)).mappings())
        original.check()
        return rows


def advance(state, rows, limit=MAX_PAGE):
    state = _validated(state)
    if state['done'] or type(limit) is not int or not 1 <= limit <= MAX_PAGE or len(rows) > limit:
        raise ValueError('Invalid task reference page')
    value = dict(state)
    for row in rows:
        identity = row['id']
        if type(identity) is not int or not value['cursor'] < identity <= value['ceiling']:
            raise ValueError('Invalid task reference order')
        value['cursor'] = identity
        if row['wave_id'] != value['wave_id']:
            continue
        task_state = row['state']
        if type(task_state) is not str or not 1 <= len(task_state) <= 16:
            raise ValueError('Invalid task state')
        value.update(latest_id=identity, latest_state=task_state)
    value['done'] = len(rows) < limit
    return _validated(value)


def result(state):
    state = _validated(state)
    if not state['done']:
        raise ValueError('Incomplete task reference')
    return dict(latest_task_id=state['latest_id'], latest_task_state=state['latest_state'])
