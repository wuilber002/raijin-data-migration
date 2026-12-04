"""Bounded, resumable metadata-history phase for generation comparison.

The caller owns admission, Root transaction, namespace coverage and durable
checkpoint storage. This pure read phase never approves a generation/route.
It compares ALL applied history rows, not only the parent's initial preview.
Original long text is not frozen here; original-reference admission checks it
separately. Only the affected collection restarts after an epoch change.
"""

from copy import deepcopy
import hashlib
import math
import time

from sqlalchemy import func, select

from app import console_report_records as records, console_report_history_pages as pages
from app import console_report_page_tokens as tokens

VERSION = 1
MAX_PAGE = 8
MAX_CHECKPOINT = 16384
INITIAL = hashlib.sha256(b'raijin.report-history-comparison.v1').hexdigest()
DATE_FIELDS = frozenset({'created_at', 'completed_at', 'started_at', 'nearest_expiry_at'})


def _check(deadline):
    from app import console_read_models as rm
    if time.monotonic() >= deadline:
        raise rm.ProjectionUnavailable('Orçamento da comparação dos históricos encerrado; checkpoint anterior preservado.')


def _binding(active, candidate, wave):
    return dict(wave_id=wave, active=[active['tenant_id'], active['generation']],
        candidate=[candidate['tenant_id'], candidate['generation']])


def _load(value, binding):
    from app import console_read_models as rm
    if value is None:
        return dict(protocol=VERSION, binding=binding, turn=0, collections={})
    try:
        if len(rm.dumps(value)) > MAX_CHECKPOINT:
            raise ValueError('Oversized checkpoint')
        if (not isinstance(value, dict) or set(value) != {'protocol', 'binding', 'turn', 'collections'}
                or type(value['protocol']) is not int or value['protocol'] != VERSION
                or type(value['turn']) is not int or not 0 <= value['turn'] < len(records.KINDS)
                or not isinstance(value['collections'], dict) or not set(value['collections']) <= set(records.KINDS)):
            raise ValueError('Unknown history checkpoint protocol')
        # A different Root namespace/wave must never resume another proof.
        # Reset is explicit at the parent coordinator; do not hide a mismatch.
        if value['binding'] != binding or type(value['binding'].get('wave_id')) is not int:
            raise ValueError('History checkpoint belongs to another parent')
        for kind, state in value['collections'].items():
            if (not isinstance(state, dict) or set(state) != {'stamps', 'after', 'rows', 'left', 'right', 'state'}
                    or not isinstance(state['stamps'], list) or len(state['stamps']) != 2
                    or type(state['rows']) is not int or not 0 <= state['rows'] < 2**63
                    or state['state'] not in {'PENDING', 'MATCH', 'MISMATCH'}
                    or not tokens._hex(state['left'], 64) or not tokens._hex(state['right'], 64)
                    or state['after'] is not None and (type(state['after']) is not int or not 0 < state['after'] < 2**63)):
                raise ValueError('Invalid history checkpoint')
            for index, stamp in enumerate(state['stamps']):
                owner = binding['active' if index == 0 else 'candidate']
                if (not isinstance(stamp, dict) or set(stamp) != {'v', 'tenant', 'generation', 'wave', 'kind', 'tracking', 'epoch'}
                        or type(stamp['v']) is not int or stamp['v'] != pages.VERSION
                        or type(stamp['wave']) is not int or stamp['wave'] != binding['wave_id']
                        or [stamp['tenant'], stamp['generation']] != owner or stamp['kind'] != kind
                        or not tokens._hex(stamp['tracking']) or stamp['epoch'] is not None and not tokens._hex(stamp['epoch'])):
                    raise ValueError('Invalid history checkpoint point')
            if (state['state'] == 'MATCH' and state['left'] != state['right']
                    or state['state'] != 'MISMATCH' and bool(state['rows']) != (state['after'] is not None)):
                raise ValueError('Invalid history checkpoint progress')
        return deepcopy(value)
    except (ValueError, TypeError, KeyError, AttributeError, RecursionError, OverflowError) as error:
        raise rm.ProjectionUnavailable('Checkpoint dos históricos incompatível; não será sobrescrito.') from error


def _page(connection, current, wave, kind, after, limit, deadline):
    from app import console_read_models as rm
    _check(deadline)
    table = records.records
    query = select(table.c.entity_id, table.c.wave_id, table.c.record_kind, table.c.order_at,
        func.substr(table.c.payload_json, 1, records.MAX_PACKET+1).label('body')).where(
            table.c.tenant_id == current['tenant_id'], table.c.entity_type == kind, table.c.wave_id == wave)
    if after is not None: query = query.where(table.c.entity_id > after)
    rows = list(connection.execute(query.order_by(table.c.entity_id).limit(limit+1)).mappings())
    result = []
    for row in rows:
        _check(deadline)
        item = decode_record(kind, row)
        if item['wave_id'] != wave:
            raise rm.ProjectionUnavailable('Histórico pertence a outra wave; geração não aprovada.')
        result.append(item)
    return result[:limit], len(rows) > limit


def decode_record(kind, row):
    """Strict typed metadata shared by paged and dirty-key comparisons."""
    from app import console_read_models as rm
    if kind not in records.KINDS:
        raise ValueError('Unknown report history kind')
    item = vars(records._decode(kind, row))
    if (type(item['id']) is not int or not 0 < item['id'] < 2**63
            or type(item['wave_id']) is not int or not 0 < item['wave_id'] < 2**63
            or row['record_kind'] != (item.get('kind') if kind == 'tasks' else None)):
        raise rm.ProjectionUnavailable('Identidade/índice do histórico incompatível; geração não aprovada.')
    for field in DATE_FIELDS:
        if item.get(field) is not None: item[field] = records.facts.timestamp(item[field]).isoformat()
    item['order_at'] = records.facts.timestamp(row['order_at']).isoformat()
    item['record_kind'] = row['record_kind']
    return item


def _hash(previous, items):
    from app import console_read_models as rm
    for item in items:
        previous = hashlib.sha256(previous.encode('ascii')+b'\n'+rm.dumps(item).encode('ascii')).hexdigest()
    return previous


def advance(connection, active, candidate, wave, checkpoint=None, *, limit=MAX_PAGE, deadline):
    """One bounded paired page, with independent epochs and round-robin fairness.

    At most 2*(limit+1) bounded records cross the driver boundary. Returned
    checkpoint contains hashes/cursors only, never historical text or object
    names. Persist it atomically with the caller's progress, not in a GET.
    """
    from app import console_read_models as rm
    try: valid_deadline = type(deadline) in (int, float) and math.isfinite(deadline)
    except OverflowError: valid_deadline = False
    if (type(wave) is not int or not 0 < wave < 2**63 or type(limit) is not int or not 1 <= limit <= MAX_PAGE
            or not valid_deadline
            or any(not isinstance(current.get('tenant_id'), str) or not 1 <= len(current['tenant_id']) <= 64
                or not tokens._hex(current.get('generation')) for current in (active, candidate))
            or active['tenant_id'] == candidate['tenant_id']):
        raise ValueError('Invalid history comparison scope/budget')
    _check(deadline)
    value = _load(checkpoint, _binding(active, candidate, wave))
    for kind in records.KINDS:
        _check(deadline)
        stamps = [pages.fingerprint(connection, current, wave, kind) for current in (active, candidate)]
        previous = value['collections'].get(kind)
        if previous is None or previous['stamps'] != stamps:
            value['collections'][kind] = dict(stamps=stamps, after=None, rows=0, left=INITIAL, right=INITIAL, state='PENDING')
    _check(deadline)
    if any(item['state'] == 'MISMATCH' for item in value['collections'].values()):
        return dict(state='MISMATCH', checkpoint=value, processed=0)
    kind = next((records.KINDS[(value['turn']+offset) % len(records.KINDS)] for offset in range(len(records.KINDS))
        if value['collections'][records.KINDS[(value['turn']+offset) % len(records.KINDS)]]['state'] == 'PENDING'), None)
    if kind is None: return dict(state='MATCH', checkpoint=value, processed=0)
    state = value['collections'][kind]
    left, left_more = _page(connection, active, wave, kind, state['after'], limit, deadline)
    right, right_more = _page(connection, candidate, wave, kind, state['after'], limit, deadline)
    state.update(left=_hash(state['left'], left), right=_hash(state['right'], right))
    # Bodies have strict validated scalar types; compare canonical hashes,
    # not Python's bool==int or an ISO-looking literal error normalization.
    equal = state['left'] == state['right'] and left_more == right_more
    state.update(rows=state['rows']+max(len(left), len(right)),
        after=left[-1]['id'] if left else state['after'],
        state='MISMATCH' if not equal else 'PENDING' if left_more else 'MATCH')
    value['turn'] = (records.KINDS.index(kind)+1) % len(records.KINDS)
    for current, expected in zip((active, candidate), state['stamps']):
        _check(deadline)
        if pages.fingerprint(connection, current, wave, kind) != expected:
            raise rm.ProjectionUnavailable('Histórico mudou durante a página; checkpoint anterior preservado.')
    _check(deadline)
    if len(rm.dumps(value)) > MAX_CHECKPOINT:
        raise rm.ProjectionUnavailable('Checkpoint excedeu o envelope; geração não aprovada.')
    status = 'MISMATCH' if not equal else 'MATCH' if all(
        item['state'] == 'MATCH' for item in value['collections'].values()) else 'PENDING'
    return dict(state=status, checkpoint=value, processed=max(1, len(left), len(right)))
