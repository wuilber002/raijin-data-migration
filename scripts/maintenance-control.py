#!/usr/bin/env python3
"""Host/CLI adapter for the persistent barrier. Never bypasses missing evidence."""

import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import re
import sys

from sqlalchemy import create_engine
from sqlalchemy.engine import make_url

from app import maintenance


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("status", "check", "enter", "updating", "complete", "failed", "resume", "recover-http-export", "recover-csv-publication"))
    parser.add_argument("--execution-id")
    parser.add_argument("--revision")
    parser.add_argument("--confirm", action="store_true")
    parser.add_argument("--operation-id")
    parser.add_argument("--process-id")
    parser.add_argument("--owner-restarted-at", help="Reinício comprovado pelo operador no container dono, em ISO 8601 com fuso; não é um timeout")
    options = parser.parse_args()
    if options.execution_id and not re.fullmatch(r"[0-9a-f]{32}", options.execution_id):
        parser.error("Invalid execution ID")
    if options.revision and not re.fullmatch(r"[0-9a-f]{40}", options.revision):
        parser.error("Invalid revision")
    restarted_at = None
    if options.action in {"recover-http-export", "recover-csv-publication"}:
        if not options.execution_id or not all(value and re.fullmatch(r"[0-9a-f]{32}", value)
                                               for value in (options.operation_id, options.process_id)):
            parser.error("Recovery requires --execution-id, --operation-id and --process-id")
        try:
            restarted_at = datetime.fromisoformat(options.owner_restarted_at.replace("Z", "+00:00"))
            if restarted_at.tzinfo is None or restarted_at.utcoffset() is None:
                raise ValueError("missing timezone")
        except (AttributeError, ValueError):
            parser.error("--owner-restarted-at requires ISO 8601 with timezone and independently verified owner death")
    elif any((options.operation_id, options.process_id, options.owner_restarted_at)):
        parser.error("Recovery evidence requires an explicit recovery action")
    url = make_url(os.environ["DATABASE_URL"])
    if url.get_backend_name() == "postgresql" and not url.password:
        url = url.set(password=Path(os.environ["POSTGRES_PASSWORD_FILE"]).read_text().strip())
    engine = create_engine(url, pool_pre_ping=True)
    try:
        if options.action == "recover-http-export":
            from app.maintenance_recovery import recover_http_export
            result = recover_http_export(engine, execution_id=options.execution_id,
                                         operation_id=options.operation_id, process_id=options.process_id,
                                         owner_restarted_at=restarted_at, confirmed=options.confirm)
            print(json.dumps(result, default=str))
            return 0
        if options.action == "recover-csv-publication":
            from app.executive_automation_recovery import recover_publication
            result = recover_publication(engine, execution_id=options.execution_id,
                operation_id=options.operation_id, process_id=options.process_id,
                owner_restarted_at=restarted_at, confirmed=options.confirm)
            print(json.dumps(result, default=str))
            return 0
        if options.action == "enter":
            if not options.confirm:
                parser.error("enter requires --confirm")
            maintenance.enter(engine, actor="host-cli", reason="Manutenção administrativa via CLI", revision=options.revision)
        snapshot = maintenance.status(engine)
        if options.action == "status" or options.action == "enter":
            print(json.dumps(snapshot, default=str))
            return 0
        if snapshot["execution_id"] != options.execution_id or (not snapshot["active"] and options.action != "resume"):
            raise maintenance.MaintenanceActive("Execução de manutenção não corresponde à solicitação do host.")
        if options.revision and snapshot["target_revision"] != options.revision:
            raise maintenance.MaintenanceActive("A revisão não corresponde à autorização da manutenção.")
        if options.action in {"check", "updating"}:
            if (options.action == "check" and not snapshot["quiescent"]
                    and maintenance.reconcile_update_transfers(engine, options.execution_id, options.revision)):
                snapshot = maintenance.status(engine)
                if (not snapshot["active"] or snapshot["execution_id"] != options.execution_id
                        or snapshot["target_revision"] != options.revision):
                    raise maintenance.MaintenanceActive("A manutenção mudou após a recuperação.")
            if not snapshot["quiescent"]:
                print("; ".join(snapshot["blockers"][:6]))
                return 3
            if options.action == "updating":
                maintenance.mark(engine, "UPDATING", execution_id=options.execution_id)
        elif options.action in {"complete", "failed"}:
            try:
                result = json.loads(Path(os.getenv("RAIJIN_UPDATE_RESULT_FILE", "/run/update-control/result.json")).read_text(encoding="utf-8"))
                if not isinstance(result, dict):
                    result = None
            except (OSError, ValueError):
                result = None
            maintenance.mark(engine, "PAUSED_AFTER_UPDATE" if options.action == "complete" else "ERROR_PAUSED", execution_id=options.execution_id, update_result=result)
        elif options.action == "resume":
            if not options.confirm:
                parser.error("resume requires --confirm")
            maintenance.resume(engine, execution_id=options.execution_id)
        print(json.dumps({"state": maintenance.status(engine)["state"], "execution_id": options.execution_id}))
        return 0
    except Exception as error:
        # Do not print database URLs, SQL parameters or provider error bodies.
        print(str(error) if isinstance(error, maintenance.MaintenanceActive) else f"Maintenance evidence unavailable ({type(error).__name__})", file=sys.stderr)
        return 2
    finally:
        engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
