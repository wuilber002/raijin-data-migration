"""Best-effort host timings for the update backup; never backup authority."""
from __future__ import annotations

import datetime
import fcntl
import json
import os
from pathlib import Path
import re
import sys
import tempfile

from app.update_runtime_progress import _date, _read

STEPS = ('backup-space', 'backup-dump', 'backup-catalog', 'backup-upload-verify', 'backup-finalize')


def read_progress(path: Path, request_id: str, execution_id: str) -> list[dict] | None:
    try:
        value = _read(path)
        if value.get('request_id') != request_id or value.get('execution_id') != execution_id:
            return None
        entries = value.get('steps')
        if not isinstance(entries, list) or len(entries) != len(STEPS):
            return None
        safe, incomplete = [], False
        for key, entry in zip(STEPS, entries):
            if not isinstance(entry, dict) or entry.get('id') != key or entry.get('state') not in {'PENDING','RUNNING','SUCCEEDED','FAILED'}:
                return None
            start, end, state = entry.get('started_at'), entry.get('finished_at'), entry['state']
            if start is not None and not _date(start) or end is not None and not _date(end):
                return None
            if state == 'PENDING' and (start is not None or end is not None):
                return None
            if state == 'RUNNING' and (start is None or end is not None):
                return None
            if state in {'SUCCEEDED','FAILED'} and (start is None or end is None):
                return None
            if incomplete and state != 'PENDING':
                return None
            if state != 'SUCCEEDED':
                incomplete = True
            if start and end and datetime.datetime.fromisoformat(end.replace('Z', '+00:00')) < datetime.datetime.fromisoformat(start.replace('Z', '+00:00')):
                return None
            safe.append({'id':key,'state':state,'started_at':start,'finished_at':end})
        return safe
    except (OSError, ValueError, TypeError, json.JSONDecodeError, KeyError):
        return None


def write_progress(root: Path, request: str, execution: str, action: str, step: str = '') -> None:
    if not re.fullmatch(r'[0-9a-f]{32}', request) or not re.fullmatch(r'[0-9a-f]{32}', execution):
        return
    with (root / 'backup-progress.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        control = _read(root / 'result.json')
        if control.get('state') != 'BACKING_UP' or control.get('request_id') != request:
            return
        target = root / 'backup-progress.json'
        if action == 'init':
            steps = [{'id':key,'state':'PENDING','started_at':None,'finished_at':None} for key in STEPS]
        else:
            steps = read_progress(target, request, execution)
            if steps is None:
                return
            entry = (next((item for item in steps if item['state']=='RUNNING'), None) if action == 'fail-current'
                     else next((item for item in steps if item['id']==step), None))
            if entry is None:
                return
            now = datetime.datetime.now(datetime.timezone.utc).isoformat()
            if action == 'start' and entry['state'] == 'PENDING':
                if any(item['state'] != 'SUCCEEDED' for item in steps[:steps.index(entry)]) or any(item['state']=='RUNNING' for item in steps):
                    return
                entry.update(state='RUNNING', started_at=now)
            elif action in {'complete','fail-current'} and entry['state'] == 'RUNNING':
                entry.update(state='SUCCEEDED' if action=='complete' else 'FAILED', finished_at=now)
            else:
                return
        fd, temporary = tempfile.mkstemp(prefix='.backup-progress-', dir=root)
        try:
            os.fchmod(fd, 0o640)
            with os.fdopen(fd, 'w', encoding='utf-8') as destination:
                json.dump({'request_id':request,'execution_id':execution,'steps':steps}, destination, separators=(',', ':'))
            os.replace(temporary, target)
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)


if __name__ == '__main__':
    try:
        write_progress(Path(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5] if len(sys.argv)>5 else '')
    except (OSError, ValueError, TypeError, IndexError, json.JSONDecodeError):
        pass
