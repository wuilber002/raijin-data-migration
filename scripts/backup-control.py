#!/usr/bin/env python3
"""Private container entry point invoked by the serialized host backup."""
import argparse
import json
import sys

from app import backup_runtime
from app.main import engine


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=('begin', 'upload', 'complete', 'fail', 'inspect'))
    parser.add_argument('--kind', choices=('daily', 'update', 'restore'))
    parser.add_argument('--update-request-id')
    parser.add_argument('--execution-id')
    parser.add_argument('--error-code', choices=('DUMP_FAILED', 'CATALOG_INVALID', 'LOCAL_CHANGED',
                                                'LOCAL_CLEANUP_FAILED', 'FINALIZE_FAILED', 'INTERRUPTED'))
    args = parser.parse_args()
    try:
        if args.action == 'begin':
            if not args.kind: parser.error('--kind required')
            print(backup_runtime.start(engine, args.kind, update_request_id=args.update_request_id) or 'SKIPPED')
        elif args.action == 'upload':
            if not args.execution_id: parser.error('--execution-id required')
            backup_runtime.upload(engine, args.execution_id, '/run/raijin-backup-staging')
            print('VERIFIED')
        elif args.action == 'complete':
            if not args.execution_id: parser.error('--execution-id required')
            backup_runtime.mark(engine, args.execution_id, 'SUCCEEDED')
            print('SUCCEEDED')
        elif args.action == 'inspect':
            if not args.execution_id: parser.error('--execution-id required')
            print(json.dumps(backup_runtime.inspect_execution(engine, args.execution_id),
                             default=str, sort_keys=True, separators=(',', ':')))
        else:
            if not args.execution_id or not args.error_code: parser.error('execution and error code required')
            backup_runtime.mark(engine, args.execution_id, 'FAILED', error_code=args.error_code)
            print('FAILED')
    except Exception as error:
        # Provider responses can include account data; no raw exception text.
        print('BACKUP_CONTROL_ERROR ' + type(error).__name__, file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
