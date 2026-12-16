#!/usr/bin/env python3
"""Publish advisory sizes only; never open or change backup contents."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import stat
import tempfile
import time


def publish(path, output, request_id, execution_id, complete=False):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise ValueError('Invalid backup staging file')
    payload = {'request_id': request_id, 'execution_id': execution_id,
               'size_bytes': info.st_size, 'dump_complete': complete,
               'observed_at': datetime.now(timezone.utc).isoformat()}
    fd, name = tempfile.mkstemp(prefix='.backup-size-', dir=output.parent)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as target:
            os.fchmod(target.fileno(), 0o644)
            json.dump(payload, target, separators=(',', ':'))
        os.replace(name, output)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--file', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--request-id', required=True)
    parser.add_argument('--execution-id', required=True)
    parser.add_argument('--once', action='store_true')
    parser.add_argument('--parent-pid', type=int)
    args = parser.parse_args()
    if not all(re.fullmatch('[0-9a-f]{32}', value) for value in (args.request_id, args.execution_id)):
        parser.error('Invalid backup identity')
    if args.file.name != args.execution_id + '.dump':
        parser.error('Backup identity does not match file')
    while True:
        if args.parent_pid is not None and os.getppid() != args.parent_pid:
            break
        publish(args.file, args.output, args.request_id, args.execution_id, args.once)
        if args.once:
            break
        time.sleep(2)


if __name__ == '__main__':
    main()
