#!/usr/bin/env python3
"""Inspect or explicitly prepare Batch indexes online. Never enables capture."""

import argparse
import json
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('check','prepare'))
    parser.add_argument('--confirm', action='store_true')
    parser.add_argument('--timeout-seconds', type=int, default=1800)
    options = parser.parse_args()
    if options.action == 'prepare' and not options.confirm:
        parser.error('Index builds read table data and require an approved window and --confirm')
    if not 60 <= options.timeout_seconds <= 7200:
        parser.error('--timeout-seconds must be 60..7200')
    from app import console_batch_indexes as indexes
    from app.main import engine
    try:
        if options.action == 'prepare':
            result = indexes.prepare(engine, confirmed=True, timeout_seconds=options.timeout_seconds)
        else:
            with engine.connect() as connection:
                result = indexes.report(connection)
        print(json.dumps(result))
        return 0 if result['ready'] else 2
    except Exception as error:
        print(f'Batch index operation failed ({type(error).__name__}); inspect the local schema before retrying', file=sys.stderr)
        return 3


if __name__ == '__main__':
    raise SystemExit(main())
