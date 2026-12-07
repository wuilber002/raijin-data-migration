"""Explicit operator-assisted recovery, never timeout-based lease reclamation.

The caller must independently prove the sole API container restarted. A process
UUID is not an OS PID, and neither age nor a quiet database proves owner death.
This module is deliberately CLI-only; normal status/resume never invokes it.
"""

from datetime import datetime, timezone
import re

from sqlalchemy import delete, select, text

from app import maintenance as m


RECOVERABLE_COMPONENT = "HTTP GET /api/sources/{source_id}/inventory.csv"
RECOVERABLE_STATES = {"ERROR_PAUSED", "PAUSED_AFTER_UPDATE", "QUIESCENT"}


def _utc(value):
    # DB timestamps from SQLite have no zone; supplied restart evidence must.
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def recover_http_export(engine, *, execution_id, operation_id, process_id,
                        owner_restarted_at, confirmed=False):
    """Preview/acknowledge one dead read-only export, keeping maintenance active.

    ``owner_restarted_at`` is an operator attestation from the owning container,
    NOT an inferred timeout or a timestamp obtained from another container.
    Unknown operations, workers, cloud actions and live owners are never cleared.
    """
    if any(not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{32}", value)
           for value in (execution_id, operation_id, process_id)):
        raise m.MaintenanceActive("Identificadores de recuperação inválidos.")
    if (not isinstance(owner_restarted_at, datetime) or owner_restarted_at.tzinfo is None
            or owner_restarted_at.utcoffset() is None):
        raise m.MaintenanceActive("Informe o reinício comprovado do container com fuso horário.")
    restarted_at = _utc(owner_restarted_at)
    if restarted_at > m.now():
        raise m.MaintenanceActive("A evidência de reinício não pode estar no futuro.")
    with engine.begin() as connection:
        if connection.dialect.name == "postgresql":
            connection.execute(text("SET LOCAL lock_timeout = '3s'"))
            connection.execute(text("SET LOCAL statement_timeout = '5s'"))
        # Do not seed/repair missing control state, even during a preview.
        current = connection.execute(select(m.control).where(m.control.c.id == 1)
                                     .with_for_update()).mappings().first()
        if (not current or not current["active"] or current["execution_id"] != execution_id
                or current["state"] not in RECOVERABLE_STATES):
            raise m.MaintenanceActive("Recuperação exige a mesma manutenção ativa e atualização já encerrada.")
        operation = connection.execute(select(m.operations).where(m.operations.c.id == operation_id)
                                       .with_for_update()).mappings().first()
        if (not operation or operation["process_id"] != process_id
                or operation["component"] != RECOVERABLE_COMPONENT
                or operation["generation"] > current["generation"]
                or _utc(operation["started_at"]) >= restarted_at
                or process_id == m.PROCESS_ID):
            raise m.MaintenanceActive("Operação não corresponde a uma exportação anterior ao reinício comprovado.")
        workers = list(connection.execute(select(m.participants)).mappings())
        if any(row["process_id"] == process_id for row in workers):
            raise m.MaintenanceActive("O dono informado ainda consta nos participantes; confirme sua substituição.")
        for component in m.COMPONENTS:
            worker = next((row for row in workers if row["component"] == component), None)
            if (not worker or worker["protocol"] != m.PROTOCOL_VERSION
                    or worker["generation"] != current["generation"] or worker["state"] != "HELD"):
                raise m.MaintenanceActive("Aguarde todos os executores reconhecerem o repouso nesta manutenção.")
        for table, state in (("tasks", "RUNNING"), ("discovery_jobs", "RUNNING"),
                             ("transfer_queue_items", "LEASED")):
            if connection.execute(text(f"SELECT 1 FROM {table} WHERE state=:state LIMIT 1"),
                                  {"state": state}).first():
                raise m.MaintenanceActive("Ainda existe trabalho local em execução; recuperação recusada.")
        evidence = {
            "action": "recover-http-export", "confirmed": bool(confirmed),
            "execution_id": execution_id, "maintenance_active": True,
            "maintenance_state": current["state"], "operation": dict(operation),
            "owner_restarted_at": restarted_at.isoformat(),
            "owner_death_evidence": "operator-attested-container-restart",
            "recorded_at": m.now().isoformat(),
        }
        if confirmed:
            connection.execute(delete(m.operations).where(m.operations.c.id == operation_id,
                                                         m.operations.c.process_id == process_id))
        return evidence
