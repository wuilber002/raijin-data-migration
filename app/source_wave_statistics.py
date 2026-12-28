"""Operational counters prepared by Kei, independent of UI reader promotion."""
from datetime import datetime, timedelta, timezone
import json
import math

from sqlalchemy import (BigInteger, Column, DateTime, Integer, JSON, MetaData, String,
                        Table, case, func, or_, select, text)
from sqlalchemy.exc import DBAPIError

from app.restore_monitor_totals import DELIVERED

points = Table("source_wave_statistics", MetaData(),
    Column("wave_id", BigInteger, primary_key=True, autoincrement=False),
    Column("source_id", BigInteger, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("status", String(32), nullable=False),
    Column("observed_at", DateTime(timezone=True)),
    Column("next_check", DateTime(timezone=True), nullable=False),
    Column("failures", Integer, nullable=False),
    Column("metrics", JSON))

QUIET = ("PAUSED", "FAILED", "VERIFIED", "COMPLETED", "TRANSFERRED", "TRANSFERRED_WITH_ERRORS",
         "VERIFICATION_FAILED", "RESTORE_REQUEST_FAILED", "RESTORE_REAPPROVAL_REQUIRED")


SMALL_WAVE_LIMIT = 2000
CELL_LIMIT = 512
CELL_BYTES = 8192
ACTIVE_QUEUE = ('AVAILABLE', 'READY', 'RETRY_WAIT', 'MULTIPART_RESUME', 'LEASED')


class StatisticsPending(RuntimeError):
    """No complete bounded input is available; preserve the prior point."""


def _finish(values):
    for key in ('requested_at', 'completed_at', 'expires_at'):
        if values[key] is not None:
            if values[key].tzinfo is None:
                values[key] = values[key].replace(tzinfo=timezone.utc)
            values[key] = values[key].isoformat()
    return values


def _projected(connection, wave):
    """Use covered applied cells, independently of browser reader promotion."""
    from app import console_read_models as rm, console_read_facts as facts
    from app import console_restore_monitor as monitor
    current = connection.execute(select(rm.control).where(rm.control.c.id == 1)).mappings().first()
    if (not current or not current['capture_enabled'] or not current['baseline_complete']
            or current['state'] != 'SHADOW' or current['consecutive_failures']):
        return None
    sampled = facts.timestamp(current['updated_at'])
    if sampled is None or not 0 <= (datetime.now(timezone.utc)-sampled).total_seconds() <= 180:
        return None
    tenant = current['tenant_id']
    kinds = ('objects', 'waves', 'transfer_queue_items')
    for table, flag in ((rm.bootstrap, 'enumerated'), (facts.checkpoint, 'done')):
        covered = dict(connection.execute(select(table.c.entity_type, table.c[flag]).where(
            table.c.tenant_id == tenant, table.c.entity_type.in_(kinds))).all())
        if set(covered) != set(kinds) or not all(covered.values()):
            return None
    if not rm.scopes.covers_reader(connection, 'wave', wave.id):
        return None
    owner = connection.execute(select(facts.facts.c.source_id, facts.facts.c.state).where(
        facts.facts.c.tenant_id == tenant, facts.facts.c.entity_type == 'waves',
        facts.facts.c.entity_id == wave.id)).first()
    if owner != (wave.source_id, wave.status):
        return None
    cells = rm.cells.c
    rows = connection.execute(select(cells.dimension, func.substr(cells.metrics_json, 1, CELL_BYTES+1)).where(
        cells.tenant_id == tenant, cells.scope_type == 'wave', cells.scope_id == wave.id,
        or_(cells.dimension.startswith('all:'), cells.dimension.startswith('queue:')))
        .order_by(cells.dimension).limit(CELL_LIMIT+1)).all()
    if len(rows) > CELL_LIMIT:
        raise StatisticsPending('Wave counter envelope exceeded')
    totals, queue = {}, {}
    pending_deadline = 0
    for dimension, raw in rows:
        try:
            values = json.loads(raw) if len(raw) <= CELL_BYTES else None
            if (not isinstance(values, dict) or any(type(v) not in (int, float)
                    or (type(v) is float and not math.isfinite(v)) or v < 0 for v in values.values())):
                raise ValueError('Invalid wave cell')
        except (ValueError, TypeError, RecursionError) as error:
            raise StatisticsPending('Wave counter packet unavailable') from error
        if dimension.startswith('queue:'):
            if values.get('owner_mismatches', 0):
                raise StatisticsPending('Wave queue ownership is inconsistent')
            queue[dimension[6:]] = values.get('objects', 0)
        else:
            if dimension.split(':', 2)[1] not in DELIVERED:
                pending_deadline += values.get('restore_requested_objects', 0)
            for field, value in values.items():
                totals[field] = totals.get(field, 0)+value
    fields = ('objects', 'bytes', 'transferred_objects', 'transferred_bytes', 'failed_objects',
              'restore_requested_objects', 'restore_available_objects')
    if any(type(totals.get(field, 0)) is not int for field in fields) or any(type(v) is not int for v in queue.values()):
        raise StatisticsPending('Wave count precision unavailable')
    if (totals.get('restore_available_objects', 0) > totals.get('restore_requested_objects', 0)
            or totals.get('restore_requested_objects', 0) > totals.get('objects', 0)
            or totals.get('transferred_objects', 0)+totals.get('failed_objects', 0) > totals.get('objects', 0)
            or totals.get('transferred_bytes', 0) > totals.get('bytes', 0)):
        raise StatisticsPending('Inconsistent restore counters')
    requested = facts.edge(connection, tenant, 'objects', 'wave', wave.id, 'requested_at')
    completed = None
    if (totals.get('restore_requested_objects', 0)
            and totals.get('restore_requested_objects', 0) == totals.get('restore_available_objects', 0)):
        f = facts.facts.c
        restored = connection.execute(select(f.restored_at, f.requested_at).where(
            f.tenant_id == tenant, f.entity_type == 'objects', f.wave_id == wave.id,
            f.restored_at.is_not(None)).order_by(f.restored_at.desc())
            .limit(SMALL_WAVE_LIMIT+1)).all()
        completed = next((stamp for stamp, request in restored if request is not None), None)
        if completed is None and len(restored) > SMALL_WAVE_LIMIT:
            raise StatisticsPending('Restore completion is outside the bounded edge page')
    expires = None
    if pending_deadline:
        saved = rm.snapshots.c
        point = connection.execute(select(func.substr(saved.payload_json, 1, monitor.MAX_ROW+1)).where(
            saved.tenant_id == tenant, saved.scope_type == monitor.SCOPE, saved.scope_id == wave.id,
            saved.generation == current['generation'], saved.contract_version == rm.CONTRACT_VERSION)).scalar_one_or_none()
        jobs = facts.panel_jobs.c
        pending = connection.execute(select(jobs.scope_id).where(jobs.tenant_id == tenant,
            jobs.family == monitor.FAMILY, jobs.scope_id == wave.id).limit(1)).first()
        body = None
        if point and len(point) <= monitor.MAX_ROW and not pending:
            try:
                body = json.loads(point)
                monitor._validate(body, wave.id, wave.source_id)
            except (ValueError, TypeError, KeyError, RecursionError, rm.ProjectionUnavailable):
                body = None
        if (body and body['status'] == wave.status and body['total_files'] == totals.get('objects', 0)
                and body['transferred_files'] == totals.get('transferred_objects', 0)
                and 'expiry_clock' in body):
            expires = facts.timestamp(body['expiry_clock']['expires_at'])
        else:
            # Never scan a delivered wave looking for one remaining expiry.
            f = facts.facts.c
            edges = connection.execute(select(f.expires_at, f.state, f.requested_at).where(f.tenant_id == tenant,
                f.entity_type == 'objects', f.wave_id == wave.id, f.expires_at.is_not(None))
                .order_by(f.expires_at).limit(SMALL_WAVE_LIMIT+1)).all()
            expires = next((stamp for stamp, state, request in edges
                            if state not in DELIVERED and request is not None), None)
            if expires is None and len(edges) > SMALL_WAVE_LIMIT:
                raise StatisticsPending('Pending expiry is outside the bounded edge page')
    return _finish(dict(objects=totals.get('objects', 0), bytes=totals.get('bytes', 0),
        transferred_objects=totals.get('transferred_objects', 0),
        transferred_bytes=totals.get('transferred_bytes', 0), failed_objects=totals.get('failed_objects', 0),
        work_seconds=int(totals['elapsed_seconds']) if 'elapsed_seconds' in totals else None,
        requested_at=requested, completed_at=completed, expires_at=expires,
        available=queue.get('AVAILABLE', 0)+queue.get('READY', 0),
        retry=queue.get('RETRY_WAIT', 0)+queue.get('MULTIPART_RESUME', 0), copying=queue.get('LEASED', 0),
        _sampled_at=sampled,
        _stale=rm.capture_namespace.pending(connection, tenant, source_id=wave.source_id, unknown_objects=True)))


def measure(connection, wave):
    """Prepared cells first; only a small complete keyset may use raw inputs."""
    from app.main import ObjectRecord as obj, TransferQueueItem as item
    prepared = _projected(connection, wave)
    if prepared is not None:
        return prepared
    rows = connection.execute(select(obj.source_id, obj.size_bytes, obj.state, obj.restore_requested_at,
        obj.restored_at, obj.restore_expires_at, obj.transfer_elapsed_seconds).where(obj.wave_id == wave.id)
        .order_by(obj.id).limit(SMALL_WAVE_LIMIT+1)).all()
    if len(rows) > SMALL_WAVE_LIMIT or any(row.source_id != wave.source_id for row in rows):
        raise StatisticsPending('Large wave awaits complete prepared counters')
    queued = connection.execute(select(item.source_id, item.state).where(
        item.wave_id == wave.id, item.state.in_(ACTIVE_QUEUE))
        .order_by(item.state, item.id).limit(SMALL_WAVE_LIMIT+1)).all()
    if len(queued) > SMALL_WAVE_LIMIT or any(row.source_id != wave.source_id for row in queued):
        raise StatisticsPending('Large wave queue awaits complete prepared counters')
    copied = [row for row in rows if row.state in ('TRANSFERRED', 'VERIFIED')]
    requested = [row for row in rows if row.restore_requested_at is not None]
    elapsed = [row.transfer_elapsed_seconds for row in rows if row.transfer_elapsed_seconds is not None]
    return _finish(dict(objects=len(rows), bytes=sum(row.size_bytes or 0 for row in rows),
        transferred_objects=len(copied), transferred_bytes=sum(row.size_bytes or 0 for row in copied),
        failed_objects=sum(row.state == 'FAILED' for row in rows),
        work_seconds=int(sum(elapsed)) if elapsed else None,
        requested_at=min((row.restore_requested_at for row in requested), default=None),
        completed_at=max((row.restored_at for row in requested), default=None)
            if all(row.restored_at is not None for row in requested) else None,
        expires_at=min((row.restore_expires_at for row in requested
            if row.state not in DELIVERED and row.restore_expires_at is not None), default=None),
        available=sum(row.state in ('AVAILABLE', 'READY') for row in queued),
        retry=sum(row.state in ('RETRY_WAIT', 'MULTIPART_RESUME') for row in queued),
        copying=sum(row.state == 'LEASED' for row in queued)))


def advance(engine, *, now=None):
    """Return the committed outcome, or None if no wave was sampled."""
    from app.main import Wave, WaveRecoverySnapshot
    now = now or datetime.now(timezone.utc)
    p = points.c
    with engine.begin() as connection:
        if connection.dialect.name == "postgresql":
            connection.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ'))
            connection.execute(text("SET LOCAL statement_timeout = '1500ms'"))
            connection.execute(text("SET LOCAL lock_timeout = '100ms'"))
            if not connection.scalar(text("SELECT pg_try_advisory_xact_lock(824195)")):
                return
        changed = (p.status != Wave.status) | (p.source_id != Wave.source_id) | (p.created_at != Wave.created_at)
        wave = connection.execute(select(Wave.id, Wave.source_id, Wave.created_at, Wave.status,
            p.wave_id, p.failures, changed.label("changed")).outerjoin(points, p.wave_id == Wave.id)
            .where((p.wave_id.is_(None) | changed | (p.next_check <= now)),
                   Wave.status != "SUPERSEDED",
                   ~select(WaveRecoverySnapshot.wave_id).where(WaveRecoverySnapshot.wave_id == Wave.id).exists())
            .order_by(case((changed, 0), (p.wave_id.is_(None) & ~Wave.status.in_(QUIET), 1), else_=2),
                      func.coalesce(p.next_check, now - timedelta(seconds=10)), Wave.id.desc()).limit(1)).first()
        if not wave:
            return
        values = dict(source_id=wave.source_id, created_at=wave.created_at, status=wave.status)
        try:
            with connection.begin_nested():
                metrics = measure(connection, wave)
        except (DBAPIError, StatisticsPending) as error:
            if isinstance(error, DBAPIError) and (getattr(error.orig, "sqlstate", None) or getattr(error.orig, "pgcode", None)) not in ("57014", "55P03"):
                raise
            failures = min(6, (wave.failures or 0) + 1)
            outcome = "DEFERRED"
            values.update(failures=failures, next_check=now + timedelta(seconds=
                60 if isinstance(error, StatisticsPending) else 15 * 2**failures))
            if wave.changed:
                values.update(metrics=None, observed_at=None)
        else:
            outcome = "UPDATED"
            interval = 1800 if wave.status in QUIET else 30
            sampled = metrics.pop('_sampled_at', now)
            stale = metrics.pop('_stale', False)
            values.update(metrics=metrics, observed_at=sampled, failures=int(stale),
                          next_check=now + timedelta(seconds=interval))
        if wave.wave_id is None:
            connection.execute(points.insert().values(wave_id=wave.id, **values))
        else:
            connection.execute(points.update().where(p.wave_id == wave.id).values(**values))
    return outcome


def page(session, query, total):
    """Join only the ten selected identities; never load manifests or inventory."""
    from app import express_priority
    from app.main import WaveCreationConfiguration as config, WaveRecoverySnapshot as history
    heads = query.subquery()
    h, p = heads.c, points.c
    statement = select(heads, express_priority.requires_window(h.id).label("express_p0"),
        p.metrics, p.observed_at, p.next_check, p.failures,
        p.status.label("sample_status"), history.wave_id.label("historical"),
        func.substr(config.parameters_json, 1, 16385).label("parameters")
    ).outerjoin(points, (p.wave_id == h.id) & (p.source_id == h.source_id) & (p.created_at == h.created_at)
    ).outerjoin(config, (config.id == h.creation_configuration_id) & (config.source_id == h.source_id)
    ).outerjoin(history, history.wave_id == h.id).order_by(h.id.desc())
    return [_row(dict(row), total, datetime.now(timezone.utc)) for row in session.execute(statement).mappings()]


def _row(row, total, now):
    raw = row.pop("parameters") or "{}"
    try:
        parameters = json.loads(raw) if len(raw) <= 16384 else {}
    except (ValueError, RecursionError):
        parameters = {}
    if isinstance(parameters, dict):
        description = parameters.get("current_description", parameters.get("description"))
        if isinstance(description, str):
            row["configuration_description"] = description[:500]
    metrics = row.pop("metrics")
    due = row.pop("next_check")
    failed = bool(row.pop("failures"))
    sampled = row.pop("sample_status")
    if row.pop("historical") is not None or row["status"] == "SUPERSEDED":
        row.update(status="SUPERSEDED", observed_at=None, statistics="HISTORICAL")
    elif not metrics:
        row["statistics"] = "UNAVAILABLE" if failed else "PENDING"
    else:
        if due.tzinfo is None:
            due = due.replace(tzinfo=timezone.utc)
        stale = failed or sampled != row["status"] or now > due + timedelta(seconds=45)
        row.update(metrics, statistics="STALE" if stale else "CURRENT")
        row["is_transferring"] = not stale and row["status"] not in QUIET and metrics["copying"] > 0
    return dict(row, total_waves=total)
