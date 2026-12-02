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
                                           "promote-executive", "demote-executive"))
    parser.add_argument("--project-id", type=int)
    parser.add_argument("--confirm", action="store_true")
    options = parser.parse_args()
    if options.action != "status" and not options.confirm:
        parser.error("A mutating action requires --confirm")
    if options.action in {"promote-executive", "demote-executive"} and (not options.project_id or options.project_id <= 0):
        parser.error("A positive --project-id is required")
    try:
        if options.action == "start-bootstrap":
            result = models.start_bootstrap(engine)
        elif options.action == "tick":
            result = models.consume(engine)
        elif options.action == "promote-executive":
            result = models.promote_executive(engine, options.project_id)
        elif options.action == "demote-executive":
            result = models.demote_executive(engine, options.project_id)
        elif options.action in {"suspend", "resume"}:
            result = models.suspend(engine, resume=options.action == "resume")
        else:
            with engine.connect() as connection:
                result = models.state(connection)
                result["bootstrap"] = [dict(row) for row in connection.execute(models.bootstrap.select().where(
                    models.bootstrap.c.tenant_id == result["tenant_id"])).mappings()]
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
