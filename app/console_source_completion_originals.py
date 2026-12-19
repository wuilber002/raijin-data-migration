"""Bounded *original* inputs for the independent source completion reference.

This is not a reader, producer, coverage certificate, or rollout gate. Its
administratively admitted caller must persist progress/folds and fence changes
before accepting a comparison. In particular, reaching an ID frontier is NOT
proof against updates, deletion, reparenting, or a late insert with a low ID.

Pages walk the original primary keys, with the owner returned on every row.
Filtering before LIMIT using an unindexed foreign/owner predicate would turn a
nominally small page into an unbounded database scan. The reference may discard
unrelated rows after the paid page, and resolve actual foreign dependencies by
fixed PK. No Root ledger, packet codec, counter, or report serializer is used as
an oracle. Large decision strings are read separately in lossless small parts.
"""

from contextlib import AbstractContextManager
from datetime import datetime, timezone
import json
import math
import re
import time

from sqlalchemy import LargeBinary, case, event, func, select

VERSION = 1
MAX_PAGE = 100
PART_CHARS = 8192
MAX_BASIS = 65536
ROW_BYTES = 8192
DEFAULT_BYTES = 16 * 1024 * 1024
MAX_BYTES = 1024 * 1024 * 1024

# A separate original-data contract, deliberately NOT derived from the Root
# input codec. Include the raw classification texts, but never credentials,
# object keys, provider errors, manifests, endpoints, or arbitrary metadata.
FIELDS = {
    'objects': ('source_id', 'wave_id', 'size_bytes', 'state', 'is_current_revision',
        'delivery_integrity_status', 'restore_requested_at', 'restored_at', 'transfer_elapsed_seconds'),
    'waves': ('source_id', 'restore_tier', 'planned_restore_at',
        'predicted_restore_complete_seconds', 'transfer_observed_completed_at'),
    'transfer_queue_items': ('source_id', 'wave_id', 'object_id', 'available_at', 'attempts'),
    'transfer_lane_segments': ('source_id', 'wave_id', 'queue_item_id', 'started_at',
        'completed_at', 'bytes_transferred'),
    'transfer_dispatch_batches': ('source_id', 'wave_id', 'started_at', 'worker_target',
        'observed_lane_mbps', 'observed_per_raiju_mbps', 'host_capacity_factor', 'marginal_gain_mbps'),
    'transfer_lane_measurements': ('source_id', 'observed_at', 'aggregate_mbps', 'active_workers'),
    'events': ('source_id', 'kind'),
}
# Native histories admitted only by the versioned source-closure protocol.
# Keeping them separate prevents the ordinary raw-hook installation from
# silently expanding; their dedicated hooks remain explicit opt-ins.
CLOSURE_FIELDS = {
    'restore_attempts': ('wave_id', 'created_at'),
    'tasks': ('wave_id', 'state'),
}
TEXT_FIELDS = ('host_capacity_reason', 'autoscale_reason', 'reason')
BOUNDED_TEXT = {'state': 32, 'delivery_integrity_status': 64, 'restore_tier': 16, 'kind': 64}
SOURCE_FIELDS = ('status', 'completion_estimate_created_at', 'completion_estimated_transfer_seconds',
    'destination_validation_status', 'destination_validation_at', 'destination_missing_count',
    'destination_size_mismatch_count', 'destination_metadata_mismatch_count', 'destination_extra_count')
SOURCE_TEXT = {'status': 32, 'destination_validation_status': 32}
SETTINGS_FIELDS = ('max_throughput_mbps', 'continuous_transfer_min_marginal_gain_mbps')


class OriginalInputUnavailable(ValueError):
    """Stable diagnostic code only; never include original values or SQL."""


def _integer(value, *, minimum=0, maximum=2**63-1):
    return type(value) is int and minimum <= value <= maximum


def _json(value):
    def date(item):
        if not isinstance(item, datetime): raise TypeError('Unsupported original scalar')
        return item.replace(tzinfo=item.tzinfo or timezone.utc).astimezone(timezone.utc).isoformat()
    return json.dumps(value, default=date, ensure_ascii=True, allow_nan=False, sort_keys=True, separators=(',', ':'))


class Originals(AbstractContextManager):
    """One time/byte-admitted, read-only unit on a caller-owned transaction.

    No transaction is opened/committed here. The SQL guard is removed before a
    caller can persist its checkpoint, so this also fits a paid Root unit. The
    guard must not surround an entire writer transaction or alter its lifetime.
    """

    def __init__(self, connection, source, *, budget_seconds=2., max_bytes=DEFAULT_BYTES):
        if not _integer(source, minimum=1) or not _integer(max_bytes, minimum=1, maximum=MAX_BYTES):
            raise ValueError('Exact source and valid original-input byte budget required')
        try:
            valid = type(budget_seconds) in (int, float) and math.isfinite(budget_seconds) and .01 <= budget_seconds <= 30
        except OverflowError:
            valid = False
        if not valid: raise ValueError('Original-input unit budget must be .01..30 seconds')
        self.connection, self.source = connection, source
        self.deadline = time.monotonic() + budget_seconds
        # An original page will eventually share a paid producer transaction.
        # It may consume its remainder, never open a fresh time allowance that
        # outlives the enclosing unit. A stale connection-info entry from a
        # completed transaction is deliberately not another transaction's cap.
        if connection is not None:
            parent = connection.info.get('console_projection_budget')
            if (isinstance(parent, tuple) and len(parent) == 2 and parent[0] is not None
                    and parent[0] is connection.get_transaction()):
                if type(parent[1]) not in (int, float) or not math.isfinite(parent[1]):
                    raise ValueError('Invalid enclosing original-input budget')
                self.deadline = min(self.deadline, parent[1])
        self.max_bytes, self.reserved_bytes = max_bytes, 0
        self.active = False

    def check(self):
        remaining = self.deadline - time.monotonic()
        if remaining <= 0: raise OriginalInputUnavailable('ORIGINAL_REFERENCE_TIME_BUDGET')
        return remaining

    def _guard(self, _connection, cursor, statement, *_args):
        remaining = self.check()
        if not re.match(r'\s*SELECT\b', statement, re.I):
            raise OriginalInputUnavailable('ORIGINAL_REFERENCE_WRITE_FORBIDDEN')
        if self.connection.dialect.name == 'postgresql':
            cursor.execute("SET LOCAL statement_timeout='%dms'" % max(1, int(remaining * 1000)))

    def __enter__(self):
        if self.active: raise RuntimeError('Original-input unit already active')
        self.check()
        from app.console_archive_normalize import _policy
        _policy(self.connection, self.check())
        event.listen(self.connection, 'before_cursor_execute', self._guard)
        self.active = True
        return self

    def __exit__(self, *_exception):
        if self.active:
            event.remove(self.connection, 'before_cursor_execute', self._guard)
            self.active = False

    def _reserve(self, size):
        if not self.active: raise RuntimeError('Explicit original-input unit required')
        self.check()
        # Admit a conservative output bound BEFORE the original query. No
        # arbitrary provider Text crosses the driver to measure its size.
        if self.reserved_bytes + size > self.max_bytes:
            raise OriginalInputUnavailable('ORIGINAL_REFERENCE_BYTE_ADMISSION')
        self.reserved_bytes += size

    def _table(self, kind):
        if kind not in FIELDS and kind not in CLOSURE_FIELDS:
            raise ValueError('Unknown original reference category')
        from app import main
        return main.Base.metadata.tables[kind]

    def _byte_size(self, column):
        size = func.octet_length(column) if self.connection.dialect.name == 'postgresql' else func.length(column.cast(LargeBinary))
        return size

    def _columns(self, kind):
        table = self._table(kind)
        columns = [table.c.id]
        for name in (FIELDS.get(kind) or CLOSURE_FIELDS[kind]):
            column = table.c[name]
            columns.append(func.substr(column, 1, BOUNDED_TEXT[name]+1).label(name) if name in BOUNDED_TEXT else column)
        if kind == 'transfer_dispatch_batches':
            columns.extend(self._byte_size(table.c[name]).label(name+'_bytes') for name in TEXT_FIELDS)
        return columns

    def _rows(self, rows):
        result = [dict(row) for row in rows]
        for row in result:
            for name, cap in BOUNDED_TEXT.items():
                if isinstance(row.get(name), str) and len(row[name]) > cap:
                    raise OriginalInputUnavailable('ORIGINAL_REFERENCE_SCALAR_OVERSIZED')
            try:
                if len(_json(row)) > ROW_BYTES: raise ValueError('Row envelope exceeded')
            except (TypeError, ValueError, OverflowError, RecursionError) as error:
                raise OriginalInputUnavailable('ORIGINAL_REFERENCE_SCALAR_INVALID') from error
        self.check()
        return result

    def frontier(self, kind):
        """A finite primary-key ceiling, not a consistency/freshness receipt."""
        table = self._table(kind)
        self._reserve(ROW_BYTES)
        value = self.connection.scalar(select(table.c.id).order_by(table.c.id.desc()).limit(1))
        self.check()
        if value is not None and not _integer(value, minimum=1):
            raise OriginalInputUnavailable('ORIGINAL_REFERENCE_ID_INVALID')
        return value or 0

    def page(self, kind, *, after=0, ceiling, limit=MAX_PAGE):
        """At most limit original PKs, including unrelated owners. EOF is paid.

        No COUNT/MAX/OFFSET, joins, owner filter, or LIMIT+large-field query.
        A short page proves this range's EOF only. A full last page requires a
        following empty page; callers must commit that observation separately.
        """
        table = self._table(kind)
        if not (_integer(after) and _integer(ceiling) and after <= ceiling
                and _integer(limit, minimum=1, maximum=MAX_PAGE)):
            raise ValueError('Invalid original-input keyset page')
        self._reserve(limit * ROW_BYTES)
        rows = self._rows(self.connection.execute(select(*self._columns(kind)).where(
            table.c.id > after, table.c.id <= ceiling).order_by(table.c.id).limit(limit)).mappings())
        if any(not _integer(row['id'], minimum=1) for row in rows):
            raise OriginalInputUnavailable('ORIGINAL_REFERENCE_ID_INVALID')
        return dict(protocol=VERSION, kind=kind, items=rows, after=rows[-1]['id'] if rows else after,
            ceiling=ceiling, done=len(rows) < limit)

    def lookup(self, kind, identities):
        """Foreign queue/object/wave dependencies: only an explicit small PK set.

        Missing IDs are returned as None, not dropped or resolved using a
        current Root fallback. The caller must preserve that absence as input.
        """
        table = self._table(kind)
        if (type(identities) not in (list, tuple) or len(identities) > MAX_PAGE
                or any(not _integer(identity, minimum=1) for identity in identities)
                or len(set(identities)) != len(identities)):
            raise ValueError('Invalid original dependency IDs')
        self._reserve(len(identities) * ROW_BYTES)
        if not identities: return {}
        rows = self._rows(self.connection.execute(select(*self._columns(kind)).where(
            table.c.id.in_(identities)).order_by(table.c.id)).mappings())
        found = {row['id']: row for row in rows}
        return {identity: found.get(identity) for identity in identities}

    def metadata(self):
        """One source/settings PK pair; never ORM relationships or Vault data."""
        from app import main
        self._reserve(12 * MAX_BASIS + 2 * ROW_BYTES)
        table = main.Source.__table__
        columns = [table.c.id]
        for name in SOURCE_FIELDS:
            column = table.c[name]
            columns.append(func.substr(column, 1, SOURCE_TEXT[name]+1).label(name) if name in SOURCE_TEXT else column)
        columns.append(func.substr(table.c.completion_estimate_json, 1, MAX_BASIS+1).label('completion_estimate_json'))
        row = self.connection.execute(select(*columns).where(table.c.id == self.source)).mappings().first()
        if row is None: raise OriginalInputUnavailable('ORIGINAL_REFERENCE_SOURCE_MISSING')
        source = dict(row)
        for name, cap in SOURCE_TEXT.items():
            if isinstance(source[name], str) and len(source[name]) > cap:
                raise OriginalInputUnavailable('ORIGINAL_REFERENCE_SCALAR_OVERSIZED')
        raw = source['completion_estimate_json']
        if raw is not None and len(raw) > MAX_BASIS:
            raise OriginalInputUnavailable('ORIGINAL_REFERENCE_BASIS_OVERSIZED')
        table = main.RuntimeSettings.__table__
        row = self.connection.execute(select(*(table.c[name] for name in SETTINGS_FIELDS)).where(table.c.id == 1)).mappings().first()
        if row is None: raise OriginalInputUnavailable('ORIGINAL_REFERENCE_SETTINGS_MISSING')
        result = dict(source=source, settings=dict(row))
        try: _json(result)
        except (ValueError, TypeError, OverflowError, RecursionError) as error:
            raise OriginalInputUnavailable('ORIGINAL_REFERENCE_SCALAR_INVALID') from error
        self.check()
        return result

    def text(self, batch, field, *, offset=0, limit=PART_CHARS):
        """A raw original fragment, not a preview or a canonical Root artifact.

        An extra character observes continuation without length(text), full
        Text transfer, or a growing client-side buffer. Offsets count database
        characters; NULL and an empty string remain distinct at offset zero.
        """
        if (not _integer(batch, minimum=1) or field not in TEXT_FIELDS
                or not _integer(offset, maximum=2**31-1) or not _integer(limit, minimum=1, maximum=PART_CHARS)):
            raise ValueError('Invalid original decision fragment')
        self._reserve(12 * (limit+1) + ROW_BYTES)
        table = self._table('transfer_dispatch_batches')
        row = self.connection.execute(select(table.c.id, table.c.source_id, table.c.wave_id,
            case((table.c.source_id == self.source, func.substr(table.c[field], offset+1, limit+1)),
                else_=None).label('fragment')).where(table.c.id == batch)).mappings().first()
        if row is None: raise OriginalInputUnavailable('ORIGINAL_REFERENCE_BATCH_MISSING')
        if row['source_id'] != self.source:
            raise OriginalInputUnavailable('ORIGINAL_REFERENCE_FOREIGN_TEXT')
        fragment = row['fragment']
        if fragment is not None and not isinstance(fragment, str):
            raise OriginalInputUnavailable('ORIGINAL_REFERENCE_TEXT_INVALID')
        if offset and not fragment: raise OriginalInputUnavailable('ORIGINAL_REFERENCE_TEXT_OFFSET')
        more = fragment is not None and len(fragment) > limit
        self.check()
        return dict(batch_id=batch, source_id=row['source_id'], wave_id=row['wave_id'], field=field,
            offset=offset, body=fragment[:limit] if fragment is not None else None,
            next_offset=offset+limit if more else None)
