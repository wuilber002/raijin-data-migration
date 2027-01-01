"""Durable host maintenance barrier, independent of domain pause/drain state.

Admissions share a row lock; entering maintenance takes its exclusive form.
Operations remain registered across their own commits and external calls. An
unacknowledged/crashed operation is deliberately NOT expired by a heartbeat.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from contextvars import ContextVar
from contextlib import nullcontext
from functools import wraps
import json
import os
import re
import uuid
import time

from sqlalchemy import BigInteger, Boolean, Column, DateTime, Integer, MetaData, String, Table, Text, delete, insert, select, text, update
from sqlalchemy.exc import DBAPIError


PROTOCOL_VERSION = 1
COMPONENTS = ("raikou-shin", "raikou-sei", "raikou-ko", "raikou-kai", "raiju", "raikou-kei")
metadata = MetaData()
control = Table("maintenance_control", metadata,
    Column("id", Integer, primary_key=True),
    Column("active", Boolean, nullable=False, default=False),
    Column("generation", BigInteger, nullable=False, default=0),
    Column("execution_id", String(32)),
    Column("state", String(32), nullable=False, default="NORMAL"),
    Column("target_revision", String(40)),
    Column("updated_at", DateTime(timezone=True), nullable=False),
)
runs = Table("maintenance_runs", metadata,
    Column("id", String(32), primary_key=True),
    Column("generation", BigInteger, nullable=False),
    Column("actor", String(128), nullable=False),
    Column("reason", String(512), nullable=False),
    Column("target_revision", String(40)),
    Column("state", String(32), nullable=False),
    Column("previous_policy_json", Text, nullable=False),
    Column("update_result_json", Text),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("ended_at", DateTime(timezone=True)),
)
participants = Table("maintenance_participants", metadata,
    Column("component", String(64), primary_key=True),
    Column("protocol", Integer, nullable=False),
    Column("revision", String(64), nullable=False),
    Column("process_id", String(32), nullable=False),
    Column("generation", BigInteger, nullable=False),
    Column("state", String(16), nullable=False),
    Column("last_seen_at", DateTime(timezone=True), nullable=False),
)
operations = Table("maintenance_operations", metadata,
    Column("id", String(32), primary_key=True),
    Column("component", String(128), nullable=False),
    Column("process_id", String(32), nullable=False),
    Column("generation", BigInteger, nullable=False),
    Column("started_at", DateTime(timezone=True), nullable=False),
)
PROCESS_ID = uuid.uuid4().hex
WORKER_PULSE_SECONDS = 15
_worker_execution = ContextVar('maintenance_worker_execution', default=None)
_pulse_clock = time.monotonic


class MaintenanceActive(RuntimeError):
    pass


class WorkerCheckpoint(RuntimeError):
    """A worker reached a committed boundary after maintenance was requested."""


def checkpoint_requested(session):
    """Observe the barrier without taking ownership or acknowledging quiescence."""
    active=session.scalar(select(control.c.active).where(control.c.id==1))
    if active is None:
        raise MaintenanceActive('Estado de manutenção ausente; checkpoint recusado.')
    return bool(active)


def register_tables(target):
    for table in metadata.sorted_tables:
        table.to_metadata(target)


def now():
    return datetime.now(timezone.utc)


def locked_control(connection, *, shared=False):
    # Ordinary work never changes this row. FOR SHARE allows those fences to
    # coexist while still conflicting with EVERY control update and the
    # exclusive enter/mark/resume barrier. Never use FOR KEY SHARE here: it
    # would permit an active/generation update without changing the key.
    query = select(control).where(control.c.id == 1).with_for_update(read=shared)
    # Seed only a brand-new schema/test adapter. Losing the singleton after a
    # maintenance run is missing evidence, never permission to resume work.
    # Keep the existing history-table guard even for an initialized singleton:
    # missing durable maintenance evidence must not silently permit admission.
    connection.execute(text(
        "INSERT INTO maintenance_control (id, active, generation, state, updated_at) "
        "SELECT 1, false, 0, 'NORMAL', CURRENT_TIMESTAMP "
        "WHERE NOT EXISTS (SELECT 1 FROM maintenance_runs) ON CONFLICT (id) DO NOTHING"
    ))
    return dict(connection.execute(query).mappings().one())


def is_active(engine) -> bool:
    # Missing table/unavailable DB is an error, never permission to work.
    with engine.connect() as connection:
        value = connection.execute(select(control.c.active).where(control.c.id == 1)).scalar()
        if value is None:
            raise MaintenanceActive("Estado de manutenção ausente; admissão recusada.")
        return bool(value)


def _participant(connection, component, current, *, held=False):
    values = dict(protocol=PROTOCOL_VERSION, revision=os.getenv("RAIJIN_BUILD_REVISION", "development"),
                  process_id=PROCESS_ID, generation=current["generation"],
                  state="HELD" if held else "BUSY", last_seen_at=now())
    for name in COMPONENTS if component == "all" else (component,):
        if name not in COMPONENTS:
            continue
        # Shared admissions can initialize the same participant concurrently.
        # One atomic upsert avoids the former UPDATE/INSERT uniqueness race.
        connection.execute(text(
            "INSERT INTO maintenance_participants "
            "(component, protocol, revision, process_id, generation, state, last_seen_at) "
            "VALUES (:component, :protocol, :revision, :process_id, :generation, :state, :last_seen_at) "
            "ON CONFLICT (component) DO UPDATE SET protocol=excluded.protocol, "
            "revision=excluded.revision, process_id=excluded.process_id, generation=excluded.generation, "
            "state=excluded.state, last_seen_at=excluded.last_seen_at"
        ), dict(component=name, **values))


def admit(engine, component: str, *, worker=False) -> str | None:
    with engine.begin() as connection:
        current = locked_control(connection, shared=True)
        if current["active"]:
            if worker:
                _participant(connection, component, current, held=True)
            return None
        token = uuid.uuid4().hex
        connection.execute(insert(operations).values(id=token, component=component[:128],
            process_id=PROCESS_ID, generation=current["generation"], started_at=now()))
        if worker:
            _participant(connection, component, current)
        return token


def finish(engine, token: str, component: str, *, worker=False):
    with engine.begin() as connection:
        current = locked_control(connection, shared=True)
        connection.execute(delete(operations).where(operations.c.id == token, operations.c.process_id == PROCESS_ID))
        if worker:
            _participant(connection, component, current, held=bool(current["active"]))
            if not current["active"]:
                names = COMPONENTS if component == "all" else (component,)
                connection.execute(update(participants).where(participants.c.component.in_(names)).values(state="IDLE"))


def worker_pulse(session):
    """Refresh only the admitted BUSY owner's timestamp at a live loop boundary.

    This never grants admission, renews a lease, acknowledges a generation or
    expires an operation. It commits with the caller's transaction. No timer
    thread can mask a stalled coordinator, and a locked participant is skipped.
    """
    execution = _worker_execution.get()
    if not execution or session.get_bind().engine is not execution['engine']:
        return False
    tick = _pulse_clock()
    if tick < execution['next_at']:
        return False
    execution['next_at'] = tick + WORKER_PULSE_SECONDS
    component = execution['component']
    names = COMPONENTS if component == 'all' else (component,)
    if not set(names) <= set(COMPONENTS):
        return False
    owner = participants.alias('pulse_owner')
    stamp = now()
    tracked = select(operations.c.id).where(
        operations.c.id == execution['token'], operations.c.process_id == PROCESS_ID,
        operations.c.component == component, operations.c.generation == owner.c.generation
    ).correlate(owner).exists()
    selected = select(owner.c.component).where(
        owner.c.component.in_(names), owner.c.process_id == PROCESS_ID,
        owner.c.protocol == PROTOCOL_VERSION, owner.c.state == 'BUSY',
        owner.c.last_seen_at < stamp, tracked).with_for_update(skip_locked=True)
    connection = session.connection()
    try:
        # SQLite's legacy driver can commit an outermost SAVEPOINT on release.
        # Its single UPDATE already joins the caller's transaction directly.
        with (connection.begin_nested() if connection.dialect.name == 'postgresql' else nullcontext()):
            result = connection.execute(update(participants).where(
                participants.c.component.in_(selected)).values(last_seen_at=stamp))
        return result.rowcount > 0
    except DBAPIError as error:
        if (getattr(error.orig, 'sqlstate', None) or getattr(error.orig, 'pgcode', None)) not in ('55P03', '57014'):
            raise
        return False


def guarded_worker(function):
    @wraps(function)
    def wrapped(*args, **kwargs):
        factory = function.__globals__["SessionLocal"]
        engine = factory.kw["bind"]
        component = kwargs.get("role", args[0] if args else function.__defaults__[0])
        if component == "transfer":
            component = "raiju"
        token = admit(engine, component, worker=True)
        if token is None:
            return None
        context = _worker_execution.set(dict(engine=engine, token=token, component=component,
            next_at=_pulse_clock()+WORKER_PULSE_SECONDS))
        try:
            return function(*args, **kwargs)
        except WorkerCheckpoint:
            return None
        finally:
            _worker_execution.reset(context)
            # If final acknowledgement fails, keep the operation registered.
            # Unknown work is not silently reclaimed just to permit an update.
            finish(engine, token, component, worker=True)
    return wrapped


def enter(engine, *, actor: str, reason: str, revision: str | None = None,
          authorize_update: bool = False) -> dict:
    with engine.begin() as connection:
        current = locked_control(connection)
        if current["active"]:
            # Applying an approved update from a manual maintenance window is
            # an explicit target authorization, not an implicit target change.
            if authorize_update and current["state"] == "UPDATING":
                raise MaintenanceActive("An update is still in progress")
            if revision and (current["target_revision"] is None or authorize_update) and current["state"] in {
                "DRAINING", "QUIESCENT", "ERROR_PAUSED", "PAUSED_AFTER_UPDATE",
            }:
                connection.execute(update(control).where(control.c.id == 1).values(target_revision=revision, updated_at=now()))
                connection.execute(update(runs).where(runs.c.id == current["execution_id"]).values(target_revision=revision))
                return {**current, "target_revision": revision}
            if current["target_revision"] != revision:
                raise MaintenanceActive("Outra manutenção já está ativa; encerre-a explicitamente antes de mudar a revisão alvo.")
            return current
        execution_id = uuid.uuid4().hex
        policy = connection.execute(text(
            "SELECT continuous_transfer_drain_requested, deep_audit_queue_paused FROM runtime_settings WHERE id=1"
        )).mappings().first()
        values = dict(generation=current["generation"] + 1, execution_id=execution_id,
                      state="DRAINING", target_revision=revision, updated_at=now(), active=True)
        connection.execute(update(control).where(control.c.id == 1).values(**values))
        connection.execute(insert(runs).values(id=execution_id, generation=values["generation"],
            actor=actor[:128], reason=reason[:512], target_revision=revision, state="DRAINING",
            previous_policy_json=json.dumps(dict(policy or {})), created_at=now()))
        return {"id": 1, **values}


def reconcile_update_transfers(engine, execution_id, revision):
    """Host drain only. A timeout alone is never proof of worker shutdown."""
    if not execution_id or not revision:
        return 0
    with engine.begin() as db:
        if db.dialect.name == 'postgresql':
            db.execute(text("SET LOCAL lock_timeout='500ms'"))
            db.execute(text("SET LOCAL statement_timeout='1500ms'"))
        current = locked_control(db)
        if (not current['active'] or current['state'] != 'DRAINING'
                or current['execution_id'] != execution_id or current['target_revision'] != revision):
            return 0
        stamp = now()
        held = set(db.scalars(select(participants.c.component).where(
            participants.c.generation == current['generation'], participants.c.state == 'HELD',
            participants.c.protocol == PROTOCOL_VERSION,
            participants.c.last_seen_at.between(stamp - timedelta(seconds=90), stamp))))
        if not held.issuperset(COMPONENTS) or db.scalar(select(operations.c.id).limit(1)):
            return 0
        if db.scalar(text("SELECT 1 FROM transfer_queue_items WHERE state='LEASED' LIMIT 1")) or (
                db.scalar(text("SELECT 1 FROM discovery_jobs WHERE state='RUNNING' LIMIT 1"))):
            return 0
        # Bound the entire set and refuse mixed/unknown ownership. Keep all
        # checkpoints, queue entries, failure counts and attempt history.
        query = "SELECT id, wave_id, kind, worker_id, lease_expires_at FROM tasks WHERE state='RUNNING' LIMIT 33"
        if db.dialect.name == 'postgresql':
            query += ' FOR UPDATE NOWAIT'
        rows = db.execute(text(query).columns(lease_expires_at=DateTime(timezone=True))).mappings().all()
        if len(rows) > 32 or any(
                row['kind'] != 'TRANSFER_CONTINUOUS' or row['worker_id'] != 'raiju-vm'
                or not row['lease_expires_at']
                or (row['lease_expires_at'] if row['lease_expires_at'].tzinfo else
                    row['lease_expires_at'].replace(tzinfo=timezone.utc)) >= stamp
                for row in rows):
            return 0
        for row in rows:
            changed = db.execute(text("""
                UPDATE tasks SET state='READY', worker_id=NULL, lease_expires_at=NULL,
                    available_at=:stamp, error='Expired Raiju lease recovered during update drain'
                WHERE id=:id AND state='RUNNING' AND kind='TRANSFER_CONTINUOUS'
                  AND worker_id='raiju-vm' AND lease_expires_at < :stamp
            """), dict(id=row['id'], stamp=stamp))
            if changed.rowcount != 1:
                raise MaintenanceActive("A reserva mudou durante a manutenção.")
            db.execute(text("""
                INSERT INTO events (kind, message, wave_id, source_id, migration_project_id, created_at)
                SELECT 'TASK_RECOVERED', :message, w.id, s.id, s.migration_project_id, :stamp
                FROM waves w JOIN sources s ON s.id=w.source_id WHERE w.id=:wave
                RETURNING id
            """), dict(wave=row['wave_id'], stamp=stamp,
                message=f"Maintenance {execution_id}: expired Raiju task {row['id']} returned to READY")).one()
        return len(rows)


def _samples(connection, sql):
    rows = [dict(row) for row in connection.execute(text(sql)).mappings()]
    return {"items": rows[:20], "more": len(rows) > 20, "count_lower_bound": len(rows)}


def status(engine, *, inspect_work=True) -> dict:
    with engine.begin() as connection:
        # NORMAL status is observational. Its backlog/lease inspection must
        # not hold the global barrier while potentially slow domain reads run.
        # Active maintenance still serializes reconciliation and QUIESCENT
        # transitions exactly as before. A concurrent enter can make a NORMAL
        # response stale, never authorize work or report quiescence.
        current = connection.execute(select(control).where(control.c.id == 1)).mappings().first()
        current = locked_control(connection) if current is None or current['active'] else dict(current)
        # Only the fenced read-only inventory protocol can be reconciled from
        # database evidence. Legacy HTTP calls and workers never expire here.
        from app.inventory_csv import reconcile
        recovered = reconcile(connection, current)
        worker_rows = [dict(row) for row in connection.execute(select(participants)).mappings()]
        active = [dict(row) for row in connection.execute(select(operations).order_by(operations.c.started_at).limit(21)).mappings()]
        result = {**current, "protocol": PROTOCOL_VERSION, "workers": worker_rows,
                  "operations": active[:20], "operations_more": len(active) > 20}
        if recovered:
            result["recovered_http_exports"] = recovered
        result["capability_ready"] = all(any(row["component"] == component and row["protocol"] == PROTOCOL_VERSION
                                              for row in worker_rows) for component in COMPONENTS)
        if current["execution_id"]:
            run = connection.execute(select(runs).where(runs.c.id == current["execution_id"])).mappings().first()
            result["previous_policy"] = json.loads(run["previous_policy_json"]) if run else {}
            result["execution"] = {key: run[key] for key in ("actor", "reason", "created_at", "ended_at")} if run else {}
            result["update_result"] = json.loads(run["update_result_json"]) if run and run["update_result_json"] else None
        blockers = [f"Execução local: {row['component']}" for row in active]
        if current["active"]:
            # The operations preview is capped; check even workers outside it.
            working = set(connection.scalars(select(operations.c.component).where(
                operations.c.component.in_((*COMPONENTS, "all"))).distinct()))
            result["checkpoints"] = []
            result["observed_at"] = now()
            for component in COMPONENTS:
                worker = next((row for row in worker_rows if row["component"] == component), None)
                held = bool(worker and worker["protocol"] == PROTOCOL_VERSION
                            and worker["generation"] == current["generation"] and worker["state"] == "HELD")
                if not held:
                    blockers.append(f"Aguardando confirmação de repouso: {component}")
                if component in working or "all" in working:
                    state = "WORKING"
                elif not worker or worker["protocol"] != PROTOCOL_VERSION:
                    state = "UNKNOWN"
                else:
                    state = "HELD" if held else "WAITING"
                result["checkpoints"].append({"component": component, "state": state})
        # Safety uses existence checks, not sampled lists or full counts.
        # A RUNNING row must not hide behind a page of older READY jobs.
        for table, predicate, label in (
            ("tasks", "state='RUNNING'", "Tarefa local ainda em execução"),
            ("transfer_queue_items", "state='LEASED'", "Transferência atribuída ainda não liberada"),
            ("discovery_jobs", "state='RUNNING'", "Discovery ainda em execução"),
        ):
            if connection.execute(text(f"SELECT 1 FROM {table} WHERE {predicate} LIMIT 1")).scalar():
                blockers.append(label)
        if inspect_work:
            result["categories"] = {
                "running_tasks": _samples(connection, "SELECT id, wave_id, kind, state, worker_id, lease_expires_at FROM tasks WHERE state='RUNNING' ORDER BY id LIMIT 21"),
                "pending_tasks": _samples(connection, "SELECT id, wave_id, kind, state, available_at FROM tasks WHERE state='READY' ORDER BY id LIMIT 21"),
                "discovery": _samples(connection, "SELECT id, source_id, state, mode, checkpoint_pages_completed, checkpoint_objects_observed, checkpoint_recorded_at FROM discovery_jobs WHERE state IN ('READY','RUNNING') ORDER BY id LIMIT 21"),
                "running_discovery": _samples(connection, "SELECT id, source_id, state, mode FROM discovery_jobs WHERE state='RUNNING' ORDER BY id LIMIT 21"),
                "transfer_leases": _samples(connection, """
                    SELECT q.id, q.source_id, q.wave_id, q.state, q.lease_owner, q.lease_expires_at,
                           (o.state='TRANSFERRING' AND o.multipart_upload_id IS NOT NULL) AS multipart
                    FROM (SELECT id, source_id, wave_id, state, lease_owner, lease_expires_at, object_id
                          FROM transfer_queue_items WHERE state='LEASED' LIMIT 21) q
                    LEFT JOIN objects o ON o.id=q.object_id
                """),
                "external_restores": _samples(connection, "SELECT id, source_id, status, batch_job_id FROM waves WHERE status IN ('RESTORE_REQUESTED','RESTORE_REQUEST_ACCEPTED','RESTORING','RESTORE_DRAINING') ORDER BY id LIMIT 21"),
                "transfer_backlog": _samples(connection, "SELECT id, source_id, wave_id, state FROM transfer_queue_items WHERE state IN ('AVAILABLE','READY','MULTIPART_RESUME','RETRY_WAIT') LIMIT 21"),
            }
        result["blockers"] = blockers
        result["quiescent"] = bool(current["active"] and not blockers)
        if result["quiescent"] and current["state"] == "DRAINING":
            connection.execute(update(control).where(control.c.id == 1).values(state="QUIESCENT", updated_at=now()))
            connection.execute(update(runs).where(runs.c.id == current["execution_id"]).values(state="QUIESCENT"))
            result["state"] = "QUIESCENT"
        return result


def mark(engine, state: str, *, execution_id: str, update_result: dict | None = None):
    if state not in {"UPDATING", "PAUSED_AFTER_UPDATE", "ERROR_PAUSED"}:
        raise ValueError("Invalid maintenance state")
    with engine.begin() as connection:
        current = locked_control(connection)
        if not current["active"] or current["execution_id"] != execution_id:
            raise MaintenanceActive("Execução de manutenção não corresponde à solicitação.")
        connection.execute(update(control).where(control.c.id == 1).values(state=state, updated_at=now()))
        run_values = {"state": state}
        if update_result and update_result.get("maintenance_id") == execution_id and update_result.get("state") in {"SUCCEEDED", "FAILED", "ROLLED_BACK", "REJECTED", "CANCELLED"}:
            # Preserve terminal evidence when a later 'check updates' replaces
            # the host's current result.json. Never accept arbitrary payloads.
            evidence = {key: str(update_result.get(key) or "")[:2048] for key in
                        ("state", "message", "request_id", "current_revision", "available_revision", "previous_revision", "updated_at", "backup_outcome")}
            run_values["update_result_json"] = json.dumps(evidence)
        connection.execute(update(runs).where(runs.c.id == execution_id).values(**run_values))


def resume(engine, *, execution_id: str) -> dict:
    snapshot = status(engine)
    if not snapshot["active"]:
        if snapshot["execution_id"] == execution_id:
            return snapshot
        raise MaintenanceActive("Execução de manutenção não corresponde à solicitação.")
    if snapshot["state"] == "UPDATING" or not snapshot["quiescent"]:
        raise MaintenanceActive("Aguarde o repouso dos executores e o término da atualização antes de encerrar a manutenção.")
    with engine.begin() as connection:
        current = locked_control(connection)
        if current["execution_id"] != execution_id or current["state"] == "UPDATING":
            raise MaintenanceActive("O estado da manutenção mudou; atualize a prévia.")
        connection.execute(update(control).where(control.c.id == 1).values(active=False, state="NORMAL", updated_at=now()))
        connection.execute(update(runs).where(runs.c.id == execution_id).values(state="NORMAL", ended_at=now()))
    # No task, wave, source or runtime setting is rewritten on release.
    return status(engine)


SAFE_MUTATIONS = {"/api/admin/maintenance/enter", "/api/admin/maintenance/resume", "/api/admin/updates/check", "/api/admin/updates/apply", "/api/admin/updates/cancel", "/api/console-presence/heartbeat"}

# Evidence collection is not migration work. Keep the whole administrative
# diagnostic flow available in EVERY barrier state, without durable operation
# tokens that could themselves become orphaned. RBAC and CSRF still apply.
DIAGNOSTIC_REQUESTS = {
    ("GET", "/api/admin/application-logs"),
    ("POST", "/api/admin/application-logs"),
    ("GET", "/api/admin/application-logs/download"),
    ("GET", "/api/admin/diagnostic-bundle"),
    ("POST", "/api/admin/diagnostic-bundle"),
    ("PUT", "/api/admin/diagnostic-bundle/par"),
    ("DELETE", "/api/admin/diagnostic-bundle/par"),
}


def request_requires_admission(path, method):
    # This operation fences maintenance internally and cannot run outside
    # QUIESCENT. It must not create an admission token that blocks itself.
    if method == "POST" and re.fullmatch(r"/api/admin/aws-connections/[0-9]+/regions/[0-9]+/(s3-endpoint-rollout|profile-rollout)", path):
        return False
    # The existing route check only probes TCP/TLS and persists fingerprinted
    # observations; it does not admit migration work or use bucket credentials.
    if method == "POST" and re.fullmatch(r"/api/aws-connections/[0-9]+/regions/[0-9]+/test-route", path):
        return False
    if (method, path) in DIAGNOSTIC_REQUESTS:
        return False
    if not path.startswith("/api/") or path.startswith("/api/auth/") or path in SAFE_MUTATIONS:
        return False
    # Cancellation only releases a draft; it never admits cloud/planning work.
    # RBAC, owner checks and CSRF still apply in the ordinary HTTP middleware.
    if method=='DELETE' and re.fullmatch(r'/api/sources/[0-9]+/waves/import-discovery/[0-9a-f-]{36}',path):
        return False
    if method=='DELETE' and re.fullmatch(r'/api/sources/[0-9]+/waves/missing-reports/[0-9a-f-]{36}',path):
        return False
    # Existing lease owners must still acknowledge completion/retry. These
    # handlers validate RUNNING + owner; neither claims nor lease recovery is
    # exempt. RUNNING continues to block quiescence until settlement commits.
    if method == "POST" and re.fullmatch(r"/api/tasks/[0-9]+/(heartbeat|succeed|fail)", path):
        return False
    if method not in {"GET", "HEAD", "OPTIONS"}:
        return True
    if path in {"/api/readiness", "/api/oci/iam-preflight"}:
        return False
    return (path.endswith((".csv", ".pdf", "/pdf", "/package", "/cost-estimate"))
            or path.startswith(("/api/aws-secrets", "/api/oci/"))
            # Configuration is now local, non-sensitive registration metadata.
            # Explicit pre-check/refresh POSTs still require ordinary admission.
            or (path.startswith("/api/aws-connections/") and path.endswith("/cost-pricing")))
