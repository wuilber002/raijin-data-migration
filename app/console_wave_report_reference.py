"""Explicit admitted original-data comparison, never a GET/Root fallback.

This current-report comparison returns a proof bound to its actual parent. It
does not register/promote a family or write a flag. A rollout gate must recheck
the exact receipt, reader dependencies and fresh inboxes before enabling one.
"""

import hashlib
import json
import re
import time

from sqlalchemy import event, select, text

from app import console_current_report_inputs as originals
from app import console_current_report_reference as reference

LOCK_ID = 818001661
COMPONENT = 'console-report-reference'


def pending(connection, current, source):
    """Known source prefixes plus conservative unknown-owner metadata seeks."""
    from app import console_read_models as rm
    if rm.capture_namespace.pending(connection, current['tenant_id'], source_id=source, unknown_objects=True):
        return True
    kinds = ('waves', 'sources', 'tasks', 'restore_attempts', 'restore_object_results',
        'transfer_lane_segments', 'transfer_dispatch_batches', 'events', 'discovery_jobs', 'wave_recovery_snapshots')
    for tenant in rm.capture_namespace.for_tenant(connection, current['tenant_id']):
        if connection.execute(select(rm.changes.c.entity_id).where(rm.changes.c.tenant_id == tenant,
                rm.changes.c.entity_type.in_(kinds), rm.changes.c.source_id.is_(None)).limit(1)).first():
            return True
    return False


def _ready(connection, current, candidate):
    from app import console_read_models as rm, console_wave_report_frames as frames
    stamp = candidate['report_publication']
    if (stamp['kind'] != 'CURRENT' or current['state'] != 'SHADOW' or not current['capture_enabled']
            or not current['baseline_complete'] or not frames.enabled(connection, current)
            or pending(connection, current, stamp['source_id'])
            or 'REPORT_PUBLICATION_PENDING' in candidate['read_model']['reason_codes']):
        raise rm.ProjectionUnavailable('Relatório/fonte ainda em preparação ou mudando; nenhuma leitura promovida.')


def compare_current(engine, wave, *, candidate=None, max_bytes=originals.DEFAULT_BYTES, budget_seconds=2.0):
    from app import console_read_models as rm, console_read_panels as panels
    from app import console_wave_report_publication as publication, console_generation_admin as admin
    from app.console_report_page_tokens import PageChanged
    from app.console_failure_pages import PageChanged as FailurePageChanged
    originals.options(wave, max_bytes, budget_seconds)
    mode = 'PUBLISHED_PARENT' if candidate is None else 'PROVIDED_CANDIDATE'
    with admin.admitted(engine, component=COMPONENT):
        deadline = time.monotonic()+budget_seconds
        with panels._comparison_transaction(engine) as connection:
            if connection.dialect.name == 'sqlite' and not connection.connection.driver_connection.in_transaction:
                connection.exec_driver_sql('BEGIN')
            inputs = originals.Inputs(connection, wave, max_bytes=max_bytes, deadline=deadline)
            inputs.policy()
            if connection.dialect.name == 'postgresql' and not connection.scalar(
                    text('SELECT pg_try_advisory_xact_lock(:key)'), dict(key=LOCK_ID)):
                return dict(state='BUSY', wave_id=wave, mode=mode, promoted=False)
            current = rm.state(connection)
            published = publication.payload(connection, current, wave)
            _ready(connection, current, published)
            admitted = inputs.admit()
            if not admitted['admitted']:
                return dict(admitted, state='ADMISSION_REQUIRED', wave_id=wave, mode=mode, promoted=False)
            stamp = dict(published['report_publication'])
            published_revision = published['read_model']['version']
            subject = published if candidate is None else candidate
            try:
                raw = rm.dumps(subject)
                if len(raw) > publication.MAX_BODY+65536: raise ValueError('Oversized candidate')
                subject = json.loads(raw, parse_float=rm._finite_json_float, parse_constant=rm._reject_json_constant)
                # Same raw parent identity as storage, not the time-dependent
                # read health envelope attached by the HTTP adapter.
                digest = hashlib.sha256(rm.dumps({name: value for name, value in subject.items()
                    if name != 'read_model'}).encode('ascii')).hexdigest()
            except (TypeError, ValueError, RecursionError, OverflowError):
                return dict(matches=False, state='MISMATCH', reason_codes=['REPORT_BODY_MISMATCH'], wave_id=wave, mode=mode, promoted=False)
            def guard(_connection, cursor, statement, *_args):
                remaining = inputs.check()
                # Fail closed on unknown statements, including writable WITH
                # expressions (SQLite has no transaction READ ONLY mode).
                allowed = re.match(r'\s*select\b', statement, re.I) or re.fullmatch(
                    r'\s*PRAGMA\s+(?:(?:main|temp)\.)?(?:table_info|index_list|index_info|foreign_key_list)\s*\([^;]*\)\s*', statement, re.I)
                if not allowed:
                    raise RuntimeError('Report reference attempted a database write')
                if connection.dialect.name == 'postgresql':
                    cursor.execute("SET LOCAL statement_timeout='%dms'" % max(1, int(remaining*1000)))
            event.listen(connection, 'before_cursor_execute', guard)
            try:
                body, records, objects, original_wave = inputs.originals(stamp['sampled_at'])
                comparator = reference.Reference(inputs, current, subject, body, records, objects, original_wave)
                try:
                    reference.require(reference.same(subject.get('report_publication'), stamp), 'REPORT_POINT_MISMATCH')
                    result = comparator.compare()
                except reference.Mismatch as error:
                    result = dict(matches=False, reason_codes=[str(error)])
                except (PageChanged, FailurePageChanged) as error:
                    raise rm.ProjectionUnavailable('Uma referência do relatório mudou; repita a comparação antes de promover.') from error
                except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
                    result = dict(matches=False, reason_codes=['CURRENT_REFERENCE_MISMATCH'])
            finally:
                event.remove(connection, 'before_cursor_execute', guard)
            inputs.check()
        # A RR result is not authorization after a concurrent mutation. Do not
        # merely compare against the same old snapshot for the final fence.
        with engine.connect() as connection:
            check = originals.Inputs(connection, wave, max_bytes=max_bytes, deadline=deadline)
            check.policy()
            latest = publication.payload(connection, rm.state(connection), wave)
            _ready(connection, rm.state(connection), latest)
            if latest['report_publication'] != stamp or latest['read_model']['version'] != published_revision:
                raise rm.ProjectionUnavailable('O relatório mudou durante a comparação; repita antes de promover.')
            check.check()
        return dict(result, state='MATCH' if result['matches'] else 'MISMATCH', wave_id=wave, mode=mode, promoted=False,
            candidate_sha256=digest, reference=stamp, input_bytes=admitted['input_bytes'])
