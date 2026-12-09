"""Bounded legacy inventory download with a recoverable, read-only DB fence.

The v1 component attests this protocol: acquire a transaction advisory lock
BEFORE publishing the operation, use that same read-only snapshot without
reconnection, and release it before acknowledging completion. Obtaining its
lock proves the read transaction is gone, not that an arbitrary worker died.
Old/unclassified operations deliberately do not participate in this protocol.
"""

from contextlib import contextmanager
import csv
import hashlib
import io
import json
import logging
import os
import re
import tempfile
import threading
import time
import uuid

from anyio import fail_after
from fastapi import HTTPException
from sqlalchemy import func, insert, select, text, tuple_
from sqlalchemy.exc import SQLAlchemyError
from starlette.responses import StreamingResponse

from app import maintenance as m


COMPONENT = "HTTP READONLY v1 /api/sources/{source_id}/inventory.csv"
LEGACY_COMPONENT = "HTTP GET /api/sources/{source_id}/inventory.csv"
SLOT_KEY = 818001709
BATCH_ROWS = 64
CELL_CHARS = 65536
DOWNLOAD_BYTES = 65536
_slots = threading.BoundedSemaphore(2)
_clock = time.monotonic
_log = logging.getLogger(__name__)
HEADER = ["object_key", "destination_object_key", "version_id", "size_bytes", "etag",
          "storage_class", "archive_status", "last_modified", "state", "delivery_evidence",
          "delivery_evidence_at", "wave_id", "metadata_json", "tags_json"]


def lock_key(token):
    return int.from_bytes(hashlib.blake2b(
        ("raijin:inventory-read-v1:" + token).encode(), digest_size=8).digest(),
        "big", signed=True)


def _limit(name, default, low, high):
    value = os.getenv(name, str(default))
    if not value.isascii() or not value.isdecimal() or len(value) > 12:
        raise HTTPException(503, detail="Limite da exportação de inventário inválido.")
    result = int(value)
    if not low <= result <= high:
        raise HTTPException(503, detail="Limite da exportação de inventário inválido.")
    return result


def _check(engine, deadline):
    if _clock() >= deadline:
        raise HTTPException(503, detail="A exportação excedeu o tempo permitido. Nenhum CSV foi disponibilizado.")
    with engine.begin() as connection:
        if connection.dialect.name == "postgresql":
            connection.exec_driver_sql("SET LOCAL statement_timeout='2000ms'")
            connection.exec_driver_sql("SET LOCAL lock_timeout='250ms'")
        active = connection.scalar(select(m.control.c.active).where(m.control.c.id == 1))
        if active is None:
            raise HTTPException(503, detail="Não foi possível validar a manutenção com segurança.")
        if active:
            raise HTTPException(423, detail="Exportação interrompida para manutenção. Solicite um novo CSV após a liberação.")


def _finish(engine, token):
    with engine.begin() as connection:
        if connection.dialect.name == "postgresql":
            connection.exec_driver_sql("SET LOCAL statement_timeout='2000ms'")
            connection.exec_driver_sql("SET LOCAL lock_timeout='250ms'")
        m.locked_control(connection, shared=True)
        connection.execute(m.operations.delete().where(m.operations.c.id == token,
            m.operations.c.process_id == m.PROCESS_ID))


@contextmanager
def snapshot(engine, *, source_id=None):
    """One connection/transaction; NEVER retry/reconnect a lost snapshot."""
    token = None
    connection = engine.connect()
    try:
        postgres = connection.dialect.name == "postgresql"
        if postgres:
            connection = connection.execution_options(isolation_level="REPEATABLE READ")
            connection.exec_driver_sql("SET TRANSACTION READ ONLY")
            connection.exec_driver_sql("SET LOCAL statement_timeout='2000ms'")
            connection.exec_driver_sql("SET LOCAL lock_timeout='250ms'")
            connection.exec_driver_sql("SET LOCAL idle_in_transaction_session_timeout='15000ms'")
            if not connection.scalar(text("SELECT pg_try_advisory_xact_lock(:key)"), {"key": SLOT_KEY}):
                raise HTTPException(429, detail="Outra exportação de inventário está sendo preparada. Tente novamente.")
        candidate = uuid.uuid4().hex
        with engine.begin() as control:
            if postgres:
                control.exec_driver_sql("SET LOCAL statement_timeout='2000ms'")
                control.exec_driver_sql("SET LOCAL lock_timeout='250ms'")
            current = m.locked_control(control, shared=True)
            if current["active"]:
                raise HTTPException(423, detail="Raijin em manutenção; novas exportações estão bloqueadas.")
            if postgres and not connection.scalar(text("SELECT pg_try_advisory_xact_lock(:key)"),
                                                   {"key": lock_key(candidate)}):
                raise HTTPException(503, detail="Não foi possível proteger a exportação.")
            control.execute(insert(m.operations).values(id=candidate,
                component=COMPONENT if postgres else LEGACY_COMPONENT,
                process_id=m.PROCESS_ID, generation=current["generation"], started_at=m.now()))
        token = candidate
        _log.info("INVENTORY_EXPORT_STARTED operation=%s source_id=%s protocol=%s",
                  token, source_id, 1 if postgres else "legacy-sqlite")
        yield connection
    finally:
        # No HTTP client or database acknowledgement can extend this snapshot.
        try:
            connection.close()
        finally:
            if token:
                try:
                    _finish(engine, token)
                except SQLAlchemyError:
                    # The DB fence is already gone. Status can recover ONLY v1.
                    _log.warning("INVENTORY_EXPORT_ACK_PENDING operation=%s", token)


def reconcile(connection, current):
    """Called under the maintenance row lock; no heartbeat/age-based expiry."""
    if (connection.dialect.name != "postgresql" or not current["active"]
            or current["state"] not in {"DRAINING", "ERROR_PAUSED", "PAUSED_AFTER_UPDATE", "QUIESCENT"}):
        return []
    candidates = connection.execute(select(m.operations).where(
        m.operations.c.component == COMPONENT,
        m.operations.c.generation <= current["generation"]
    ).order_by(m.operations.c.started_at, m.operations.c.id).limit(20)).mappings().all()
    recovered = []
    for operation in candidates:
        if any(not re.fullmatch(r"[0-9a-f]{32}", operation[name]) for name in ("id", "process_id")):
            continue
        if not connection.scalar(text("SELECT pg_try_advisory_xact_lock(:key)"),
                                 {"key": lock_key(operation["id"])}):
            continue
        evidence = dict(operation_id=operation["id"], process_id=operation["process_id"],
            component=COMPONENT, execution_id=current["execution_id"],
            evidence="readonly-snapshot-transaction-ended", protocol=1)
        # Audit and acknowledgement commit together. No workers, leases, domain
        # policy, maintenance state or update outcome is rewritten here.
        connection.execute(text("INSERT INTO events (kind, message, created_at) VALUES (:kind, :message, :at)"),
            dict(kind="HTTP_INVENTORY_EXPORT_RECOVERED", message=json.dumps(evidence), at=m.now()))
        connection.execute(m.operations.delete().where(m.operations.c.id == operation["id"],
            m.operations.c.component == COMPONENT, m.operations.c.process_id == operation["process_id"]))
        recovered.append(evidence)
    return recovered


class Download(StreamingResponse):
    """Close the file even when ASGI cancels before the first iterator step."""
    def __init__(self, file, size, source_id, seconds):
        self.file, self.seconds = file, seconds
        self.closed = False

        def body():
            try:
                yield from iter(lambda: file.read(DOWNLOAD_BYTES), b"")
            finally:
                self.close()

        super().__init__(body(), media_type="text/csv",
            headers={"Content-Disposition": f'attachment; filename="source-{source_id}-inventory.csv"',
                     "Content-Length": str(size), "Cache-Control": "private, no-store"})

    def close(self):
        if not self.closed:
            self.closed = True
            try:
                self.file.close()
            finally:
                _slots.release()

    async def __call__(self, scope, receive, send):
        try:
            with fail_after(self.seconds):
                await super().__call__(scope, receive, send)
        finally:
            self.close()


def export(engine, source_id):
    """Prepare a complete file before headers; bound rows AND oversized cells.

    Successful CSV bytes/order are compatible with the legacy endpoint. The
    async artifact adapter, when explicitly deployed, remains the preferred
    large-export path and is selected before this bounded compatibility path.
    """
    from app.main import ObjectRecord as O, Source
    seconds = _limit("RAIJIN_INVENTORY_CSV_SECONDS", 120, 1, 600)
    max_bytes = _limit("RAIJIN_INVENTORY_CSV_MAX_BYTES", 512 * 1024**2, 1024, 2 * 1024**3)
    if not _slots.acquire(blocking=False):
        raise HTTPException(429, detail="Limite de downloads de inventário atingido. Tente novamente.")
    file = None
    started = _clock()
    row_count = 0
    try:
        deadline = started + seconds
        file = tempfile.TemporaryFile(mode="w+b")
        buffer = io.StringIO(newline="")
        writer = csv.writer(buffer, lineterminator="\n")

        def write(values):
            buffer.seek(0)
            buffer.truncate()
            writer.writerow(values)
            body = buffer.getvalue().encode("utf-8")
            if file.tell() + len(body) > max_bytes:
                raise HTTPException(413, detail="CSV excede o limite desta exportação direta; nenhum arquivo foi disponibilizado.")
            file.write(body)

        with snapshot(engine, source_id=source_id) as connection:
            if connection.scalar(select(Source.id).where(Source.id == source_id)) is None:
                raise HTTPException(404, detail="Source not found")
            write(HEADER)
            columns = [O.id, O.object_key, O.destination_object_key, O.version_id, O.size_bytes,
                O.etag, O.storage_class, O.archive_status, O.last_modified, O.state,
                O.delivery_integrity_status, O.delivery_integrity_verified_at, O.wave_id,
                func.substr(O.metadata_json, 1, CELL_CHARS + 1).label("metadata_json"),
                func.substr(O.tags_json, 1, CELL_CHARS + 1).label("tags_json")]
            after = None
            while True:
                _check(engine, deadline)
                query = select(*columns).where(O.source_id == source_id, O.is_current_revision.is_(True))
                if after is not None:
                    query = query.where(tuple_(O.object_key, O.id) > after)
                rows = connection.execute(query.order_by(O.object_key, O.id).limit(BATCH_ROWS)).mappings().all()
                for row in rows:
                    if any(len(row[name] or "") > CELL_CHARS for name in ("metadata_json", "tags_json")):
                        raise HTTPException(413, detail="Metadados excedem o limite desta exportação direta; nenhum dado foi truncado.")
                    write([row["object_key"], row["destination_object_key"] or row["object_key"],
                        row["version_id"] or "", row["size_bytes"], row["etag"] or "",
                        row["storage_class"] or "", row["archive_status"] or "",
                        row["last_modified"].isoformat() if row["last_modified"] else "", row["state"],
                        row["delivery_integrity_status"] or "",
                        row["delivery_integrity_verified_at"].isoformat() if row["delivery_integrity_verified_at"] else "",
                        row["wave_id"] or "", row["metadata_json"], row["tags_json"]])
                    row_count += 1
                if len(rows) < BATCH_ROWS:
                    break
                after = (rows[-1]["object_key"], rows[-1]["id"])
            _check(engine, deadline)
        size = file.tell()
        file.seek(0)
        _log.info("INVENTORY_EXPORT_PREPARED source_id=%s rows=%s bytes=%s elapsed_ms=%s",
                  source_id, row_count, size, round((_clock() - started) * 1000))
        return Download(file, size, source_id, seconds)
    except BaseException as error:
        _log.warning("INVENTORY_EXPORT_ABORTED source_id=%s rows=%s failure=%s elapsed_ms=%s",
                     source_id, row_count, getattr(error, "status_code", type(error).__name__),
                     round((_clock() - started) * 1000))
        if file is not None:
            file.close()
        _slots.release()
        if isinstance(error, SQLAlchemyError):
            raise HTTPException(503, detail="Exportação interrompida pelo banco; solicite um novo CSV. Nenhum arquivo foi disponibilizado.") from error
        if isinstance(error, OSError):
            raise HTTPException(503, detail="Não foi possível preparar o arquivo temporário do CSV.") from error
        raise
