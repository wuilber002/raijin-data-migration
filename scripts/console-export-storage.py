#!/usr/bin/env python3
"""Explicit private local export storage setup/check; no DB or cloud calls."""
import argparse
import json
import sys

from app import console_export_setup as setup
from app.console_export_store import Unavailable
from app.console_export_jobs import Unavailable as JobUnavailable


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('initialize', 'check'))
    parser.add_argument('--store', required=True)
    parser.add_argument('--key-file', required=True)
    parser.add_argument('--confirm', action='store_true')
    options = parser.parse_args(argv)
    if options.action == 'initialize' and not options.confirm:
        parser.error('initialize requires --confirm; no file has been created')
    try:
        operation = setup.initialize if options.action == 'initialize' else setup.check
        result = operation(options.store, options.key_file)
    except (Unavailable, JobUnavailable) as error:
        print(json.dumps(dict(state='UNAVAILABLE', code=str(error))), file=sys.stderr)
        return 2
    print(json.dumps(dict(state='VERIFIED', **result), sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
