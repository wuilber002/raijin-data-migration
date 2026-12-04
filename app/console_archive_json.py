"""Restartable JSON span indexing for immutable recovery evidence.

No body buffering or JSON decoding of growing arrays/strings. The admitted
archive producer will persist these small checkpoints and completed node
locations together. Locations use Unicode character offsets, matching SQL
substr on the original Text column, not UTF-8 byte offsets. This is not a
reader/activation hook, and root closure alone does not certify physical EOF.
"""

import copy
import json
import math
import time

VERSION = 1
MAX_CHUNK = 8192
MAX_NODES = 512
MAX_DEPTH = 64
MAX_KEY = 128
MAX_KEY_RAW = MAX_KEY * 12 + 2  # Escaped UTF-16 surrogate pairs.
MAX_CHECKPOINT = 131072
MAX_OFFSET = 2**31-2
MAX_ID = 2**63-1
WHITESPACE = ' \t\r\n'
DELIMITERS = WHITESPACE + ',]}'
HEX = '0123456789abcdefABCDEF'
ESCAPES = dict(b='\b', f='\f', n='\n', r='\r', t='\t')
NUMBER_STATES = {'sign', 'zero', 'int', 'dot', 'frac', 'e', 'esign', 'exp'}
NUMBER_END = {'zero', 'int', 'frac', 'exp'}
PHASES = dict(object={'key_or_end', 'key_required', 'colon', 'value', 'comma_or_end'},
              array={'value_or_end', 'value_required', 'comma_or_end'})
NODE_FIELDS = {'id', 'parent', 'key', 'index', 'kind', 'start'}


class InvalidArchiveJSON(ValueError):
    """Invalid/unindexable evidence; retain its original artifact, never zero."""


def initial():
    return dict(v=VERSION, offset=0, sequence=0, started=False, root_done=False, stack=[], lex=None)


def _integer(value, minimum=0, maximum=MAX_ID):
    return type(value) is int and minimum <= value <= maximum


def _node(node, state):
    if (not isinstance(node, dict) or set(node) != NODE_FIELDS or not _integer(node['id'], 1)
            or node['id'] > state['sequence'] or not _integer(node['start'], 0, state['offset']-1)
            or not isinstance(node['kind'], str)
            or node['kind'] not in {'object', 'array', 'string', 'number', 'boolean', 'null'}):
        raise InvalidArchiveJSON('Invalid JSON location checkpoint')
    parent, key, index = node['parent'], node['key'], node['index']
    if parent is None:
        valid = node['id'] == 1 and key is None and index is None
    else:
        valid = (_integer(parent, 1, node['id']-1) and
            ((isinstance(key, str) and len(key) <= MAX_KEY and index is None)
             or (key is None and _integer(index))))
    if not valid:
        raise InvalidArchiveJSON('Invalid JSON member checkpoint')


def validate(state):
    if (not isinstance(state, dict) or set(state) != {'v', 'offset', 'sequence', 'started', 'root_done', 'stack', 'lex'}
            or type(state['v']) is not int or state['v'] != VERSION
            or not _integer(state['offset'], 0, MAX_OFFSET) or not _integer(state['sequence'], 0, state['offset'])
            or type(state['started']) is not bool or type(state['root_done']) is not bool
            or not isinstance(state['stack'], list) or len(state['stack']) > MAX_DEPTH):
        raise InvalidArchiveJSON('Unsupported JSON indexing checkpoint')
    parent = None
    for frame in state['stack']:
        if not isinstance(frame, dict) or set(frame) != {'node', 'phase', 'count', 'key'}:
            raise InvalidArchiveJSON('Invalid JSON container checkpoint')
        _node(frame['node'], state)
        kind = frame['node']['kind']
        if (kind not in PHASES or not isinstance(frame['phase'], str) or frame['phase'] not in PHASES[kind]
                or not _integer(frame['count'], 0, state['sequence'])
                or frame['node']['parent'] != parent):
            raise InvalidArchiveJSON('Invalid JSON container state')
        if (kind == 'object' and frame['phase'] in {'colon', 'value'}):
            if not isinstance(frame['key'], str) or len(frame['key']) > MAX_KEY:
                raise InvalidArchiveJSON('Invalid pending JSON key')
        elif frame['key'] is not None:
            raise InvalidArchiveJSON('Unexpected pending JSON key')
        parent = frame['node']['id']
    lex = state['lex']
    if lex is not None:
        if not isinstance(lex, dict) or not isinstance(lex.get('kind'), str) or lex['kind'] not in {'string', 'number', 'literal'}:
            raise InvalidArchiveJSON('Invalid JSON token checkpoint')
        kind = lex['kind']
        fields = ({'kind', 'node', 'key_raw', 'escape', 'unicode_left', 'unicode_value', 'chars', 'high_surrogate'} if kind == 'string' else
                  {'kind', 'node', 'phase'} if kind == 'number' else {'kind', 'node', 'expected', 'position'})
        if set(lex) != fields:
            raise InvalidArchiveJSON('Invalid JSON token fields')
        if kind == 'string':
            if (type(lex['escape']) is not bool or not _integer(lex['unicode_left'], 0, 4)
                    or lex['unicode_left'] and lex['escape'] or type(lex['high_surrogate']) is not bool
                    or not _integer(lex['chars'], 0, state['offset'])
                    or not _integer(lex['unicode_value'], 0, 16**(4-lex['unicode_left'])-1)
                    or not lex['unicode_left'] and lex['unicode_value']):
                raise InvalidArchiveJSON('Invalid JSON escape checkpoint')
            if lex['key_raw'] is not None:
                if (not isinstance(lex['key_raw'], str) or not lex['key_raw'].startswith('"')
                        or len(lex['key_raw']) > MAX_KEY_RAW or lex['node'] is not None
                        or not state['stack'] or state['stack'][-1]['node']['kind'] != 'object'
                        or state['stack'][-1]['phase'] not in {'key_or_end', 'key_required'}):
                    raise InvalidArchiveJSON('Invalid JSON key checkpoint')
        if kind != 'string' or lex['key_raw'] is None:
            _node(lex['node'], state)
            if lex['node']['parent'] != parent:
                raise InvalidArchiveJSON('JSON token and container disagree')
            expected_kind = 'string' if kind == 'string' else 'number' if kind == 'number' else (
                'null' if lex.get('expected') == 'null' else 'boolean')
            if lex['node']['kind'] != expected_kind:
                raise InvalidArchiveJSON('JSON token kind mismatch')
        if kind == 'number' and (not isinstance(lex['phase'], str) or lex['phase'] not in NUMBER_STATES):
            raise InvalidArchiveJSON('Invalid JSON number checkpoint')
        if kind == 'literal' and (not isinstance(lex['expected'], str) or lex['expected'] not in {'true', 'false', 'null'}
                or not _integer(lex['position'], 1, len(lex['expected'])-1)):
            raise InvalidArchiveJSON('Invalid JSON literal checkpoint')
    if (state['root_done'] and (not state['started'] or state['stack'] or lex is not None)
            or not state['started'] and (state['sequence'] or state['stack'] or lex is not None)
            or state['started'] and not state['sequence']
            or state['started'] and not state['root_done'] and not state['stack'] and lex is None):
        raise InvalidArchiveJSON('Invalid JSON document checkpoint')
    return state


def checkpoint(state):
    validate(state)
    raw = json.dumps(state, ensure_ascii=True, separators=(',', ':'), allow_nan=False)
    if len(raw) > MAX_CHECKPOINT:
        raise InvalidArchiveJSON('Oversized JSON indexing checkpoint')
    return raw


def _pairs(items):
    value = {}
    for key, item in items:
        if key in value:
            raise InvalidArchiveJSON('Duplicate checkpoint field')
        value[key] = item
    return value


def restore(raw):
    if not isinstance(raw, str) or len(raw) > MAX_CHECKPOINT:
        raise InvalidArchiveJSON('Oversized JSON indexing checkpoint')
    try:
        return validate(json.loads(raw, object_pairs_hook=_pairs))
    except (ValueError, TypeError, RecursionError, KeyError) as error:
        raise InvalidArchiveJSON('Invalid persisted JSON indexing checkpoint') from error


def _start(state, kind):
    if state['root_done']:
        raise InvalidArchiveJSON('More than one JSON document')
    parent, key, index = None, None, None
    if state['stack']:
        frame = state['stack'][-1]
        parent = frame['node']['id']
        if frame['node']['kind'] == 'object':
            if frame['phase'] != 'value':
                raise InvalidArchiveJSON('Expected JSON object key or separator')
            key, frame['key'] = frame['key'], None
        else:
            if frame['phase'] not in {'value_or_end', 'value_required'}:
                raise InvalidArchiveJSON('Expected JSON array separator')
            index = frame['count']
        frame['count'] += 1
        frame['phase'] = 'comma_or_end'
    elif state['started']:
        raise InvalidArchiveJSON('Unexpected JSON root token')
    state['started'] = True
    state['sequence'] += 1
    if state['sequence'] > MAX_ID:
        raise InvalidArchiveJSON('Too many JSON nodes')
    return dict(id=state['sequence'], parent=parent, key=key, index=index, kind=kind, start=state['offset'])


def _complete(state, nodes, node, end, items=None, chars=None):
    nodes.append(dict(node, end=end, items=items, chars=chars))
    if node['parent'] is None:
        state['root_done'] = True


def _decoded(lex, codepoint, *, unicode_escape=False):
    # Only TWO escaped UTF-16 code units combine under Python's JSON contract.
    # Raw Unicode characters, including literal surrogate code points in an
    # in-memory test string, retain their own identity.
    if lex['high_surrogate']:
        lex['chars'] += 1
        lex['high_surrogate'] = False
        if unicode_escape and 0xDC00 <= codepoint <= 0xDFFF:
            return
    if unicode_escape and 0xD800 <= codepoint <= 0xDBFF:
        lex['high_surrogate'] = True
    else:
        lex['chars'] += 1


def _string(state, nodes, char):
    lex = state['lex']
    if lex['key_raw'] is not None:
        lex['key_raw'] += char
        if len(lex['key_raw']) > MAX_KEY_RAW:
            raise InvalidArchiveJSON('Oversized JSON member name')
    if lex['unicode_left']:
        if char not in HEX:
            raise InvalidArchiveJSON('Invalid JSON Unicode escape')
        lex['unicode_value'] = lex['unicode_value']*16+int(char, 16)
        lex['unicode_left'] -= 1
        if not lex['unicode_left']:
            _decoded(lex, lex['unicode_value'], unicode_escape=True)
            lex['unicode_value'] = 0
    elif lex['escape']:
        lex['escape'] = False
        if char == 'u':
            lex['unicode_left'] = 4
        elif char not in '"\\/bfnrt':
            raise InvalidArchiveJSON('Invalid JSON string escape')
        else:
            _decoded(lex, ord(ESCAPES.get(char, char)))
    elif char == '\\':
        lex['escape'] = True
    elif char == '"':
        if lex['high_surrogate']:
            lex['chars'] += 1
        if lex['key_raw'] is not None:
            key = json.loads(lex['key_raw'])
            if len(key) > MAX_KEY or len(key) != lex['chars']:
                raise InvalidArchiveJSON('Oversized JSON member name')
            state['stack'][-1].update(key=key, phase='colon')
        else:
            _complete(state, nodes, lex['node'], state['offset']+1, chars=lex['chars'])
        state['lex'] = None
    elif ord(char) < 32:
        raise InvalidArchiveJSON('Unescaped JSON control character')
    else:
        _decoded(lex, ord(char))


def _number(state, nodes, char):
    """False means delimiter unconsumed; its enclosing container handles it."""
    lex, digit = state['lex'], '0' <= char <= '9'
    phase = lex['phase']
    next_phase = None
    if phase == 'sign':
        next_phase = 'zero' if char == '0' else 'int' if '1' <= char <= '9' else None
    elif phase in {'zero', 'int', 'frac', 'exp'}:
        if digit and phase != 'zero':
            next_phase = phase
        elif char == '.' and phase in {'zero', 'int'}:
            next_phase = 'dot'
        elif char in 'eE' and phase in {'zero', 'int', 'frac'}:
            next_phase = 'e'
        elif char in DELIMITERS:
            _complete(state, nodes, lex['node'], state['offset'])
            state['lex'] = None
            return False
    elif phase in {'dot', 'esign'}:
        next_phase = ('frac' if phase == 'dot' else 'exp') if digit else None
    elif phase == 'e':
        next_phase = 'esign' if char in '+-' else 'exp' if digit else None
    if next_phase is None:
        raise InvalidArchiveJSON('Invalid JSON number')
    lex['phase'] = next_phase
    return True


def _structural(state, nodes, char):
    if char in WHITESPACE:
        return
    frame = state['stack'][-1] if state['stack'] else None
    if char in '}]':
        kind = 'object' if char == '}' else 'array'
        empty = 'key_or_end' if kind == 'object' else 'value_or_end'
        if frame is None or frame['node']['kind'] != kind or frame['phase'] not in {empty, 'comma_or_end'}:
            raise InvalidArchiveJSON('Invalid JSON container ending')
        state['stack'].pop()
        _complete(state, nodes, frame['node'], state['offset']+1, frame['count'])
        return
    if char == ':':
        if frame is None or frame['node']['kind'] != 'object' or frame['phase'] != 'colon':
            raise InvalidArchiveJSON('Unexpected JSON colon')
        frame['phase'] = 'value'
        return
    if char == ',':
        if frame is None or frame['phase'] != 'comma_or_end':
            raise InvalidArchiveJSON('Unexpected JSON comma')
        frame['phase'] = 'key_required' if frame['node']['kind'] == 'object' else 'value_required'
        return
    if char == '"' and frame is not None and frame['node']['kind'] == 'object' and frame['phase'] in {'key_or_end', 'key_required'}:
        state['lex'] = dict(kind='string', node=None, key_raw='"', escape=False, unicode_left=0,
            unicode_value=0, chars=0, high_surrogate=False)
        return
    if char in '{[':
        if len(state['stack']) >= MAX_DEPTH:
            raise InvalidArchiveJSON('JSON nesting exceeds the supported archive format')
        kind = 'object' if char == '{' else 'array'
        node = _start(state, kind)
        state['stack'].append(dict(node=node, phase='key_or_end' if kind == 'object' else 'value_or_end', count=0, key=None))
    elif char == '"':
        state['lex'] = dict(kind='string', node=_start(state, 'string'), key_raw=None, escape=False, unicode_left=0,
            unicode_value=0, chars=0, high_surrogate=False)
    elif char == '-' or '0' <= char <= '9':
        state['lex'] = dict(kind='number', node=_start(state, 'number'), phase='sign' if char == '-' else 'zero' if char == '0' else 'int')
    elif char in 'tfn':
        expected = {'t': 'true', 'f': 'false', 'n': 'null'}[char]
        state['lex'] = dict(kind='literal', node=_start(state, 'null' if char == 'n' else 'boolean'), expected=expected, position=1)
    else:
        raise InvalidArchiveJSON('Unexpected JSON character')


def advance(previous, chunk, *, max_chars=MAX_CHUNK, max_nodes=MAX_NODES, eof=False, deadline=None):
    """Pure bounded step, returning completed spans and a serializable state.

    Nodes are emitted on completion (children before their container), IDs in
    opening order. Zero consumed characters can still finish a number/EOF;
    callers must charge emitted nodes or one metadata unit. Original key/body
    evidence stays outside the checkpoint. No source read or write is done.
    """
    try:
        valid_deadline = deadline is None or type(deadline) in (int, float) and math.isfinite(deadline)
    except OverflowError:
        valid_deadline = False
    if (not isinstance(chunk, str) or len(chunk) > MAX_CHUNK or type(max_chars) is not int
            or not 1 <= max_chars <= MAX_CHUNK or type(max_nodes) is not int or not 1 <= max_nodes <= MAX_NODES
            or type(eof) is not bool or not valid_deadline):
        raise ValueError('Invalid bounded JSON indexing step')
    state = copy.deepcopy(validate(previous))
    nodes, consumed = [], 0
    stop = min(len(chunk), max_chars)
    while consumed < stop and len(nodes) < max_nodes:
        if deadline is not None and time.monotonic() >= deadline:
            break
        char = chunk[consumed]
        lex = state['lex']
        if lex is None:
            _structural(state, nodes, char)
        elif lex['kind'] == 'string':
            _string(state, nodes, char)
        elif lex['kind'] == 'number':
            if not _number(state, nodes, char):
                continue  # The delimiter remains at this exact source offset.
        else:
            if char != lex['expected'][lex['position']]:
                raise InvalidArchiveJSON('Invalid JSON literal')
            lex['position'] += 1
            if lex['position'] == len(lex['expected']):
                _complete(state, nodes, lex['node'], state['offset']+1)
                state['lex'] = None
        consumed += 1
        state['offset'] += 1
        if state['offset'] > MAX_OFFSET:
            raise InvalidArchiveJSON('JSON evidence exceeds SQL character addressing')
    at_eof = eof and consumed == len(chunk)
    if (at_eof and len(nodes) < max_nodes and (deadline is None or time.monotonic() < deadline)):
        lex = state['lex']
        if lex is not None and lex['kind'] == 'number' and lex['phase'] in NUMBER_END:
            _complete(state, nodes, lex['node'], state['offset'])
            state['lex'] = None
        if not state['root_done'] or state['lex'] is not None or state['stack']:
            raise InvalidArchiveJSON('Incomplete JSON evidence at physical EOF')
    checkpoint(state)  # Validate the bounded restart contract before returning.
    return dict(state=state, nodes=nodes, consumed=consumed,
        complete=bool(at_eof and state['root_done'] and not state['stack'] and state['lex'] is None))
