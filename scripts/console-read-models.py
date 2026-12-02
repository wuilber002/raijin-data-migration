#!/usr/bin/env python3
"""Explicit local projection administration; no cloud calls or implicit rollout."""

import argparse
import json
import sys

from app import console_read_models as models
from app.main import engine


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("status", "start-bootstrap", "tick", "suspend", "resume",
                                           "promote-executive", "demote-executive",
                                           "rebuild-source", "cancel-source-rebuild"))
    parser.add_argument("--project-id", type=int)
    parser.add_argument("--source-id", type=int)
    parser.add_argument("--batch-size", type=int, default=200)
    parser.add_argument("--budget-seconds", type=float, default=2.0)
    parser.add_argument("--confirm", action="store_true")
    options = parser.parse_args()
    if options.action != "status" and not options.confirm:
        parser.error("A mutating action requires --confirm")
    if options.action in {"promote-executive", "demote-executive"} and (not options.project_id or options.project_id <= 0):
        parser.error("A positive --project-id is required")
    if options.action in {"rebuild-source", "cancel-source-rebuild"} and (not options.source_id or options.source_id <= 0):
        parser.error("A positive --source-id is required")
    if not 1 <= options.batch_size <= 1000 or not .01 <= options.budget_seconds <= 30:
        parser.error("Budget requires batch-size 1..1000 and budget-seconds .01..30")
    try:
        if options.action == "start-bootstrap":
            result = models.start_bootstrap(engine)
        elif options.action == "tick":
            result = models.consume(engine, batch_size=options.batch_size, budget_seconds=options.budget_seconds)
        elif options.action == "promote-executive":
            result = models.promote_executive(engine, options.project_id)
        elif options.action == "demote-executive":
            result = models.demote_executive(engine, options.project_id)
        elif options.action in {"suspend", "resume"}:
            result = models.suspend(engine, resume=options.action == "resume")
        elif options.action in {"rebuild-source", "cancel-source-rebuild"}:
            result = models.inventory.configure_rebuild(engine, options.source_id,
                cancel=options.action == "cancel-source-rebuild")
        else:
            with engine.connect() as connection:
                result = models.status_report(connection)
        print(json.dumps(result, default=str))
        return 0
    except models.ProjectionUnavailable as error:
        print(str(error), file=sys.stderr)
        return 2
    except Exception as error:
        print(f"Projection operation failed ({type(error).__name__}); no provider details exposed", file=sys.stderr)
        return 3


if __name__ == "__main__":
    raise SystemExit(main())
