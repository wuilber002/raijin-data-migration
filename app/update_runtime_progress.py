"""Best-effort, correlated display evidence for a runtime update.

This file is never an authorization or readiness signal.  The host writes it
only while the matching update result is VERIFYING; the API accepts only the
fixed schema below and only for the same request and target revision.
"""
from __future__ import annotations

import datetime
import fcntl
import json
import os
from pathlib import Path
import re
import sys
import tempfile

COMPONENTS = ('raikou-shin', 'raikou-sei', 'raikou-ko', 'raikou-kai', 'raiju', 'raikou-kei')
ROLE_COMPONENT = {'controller': 'raikou-shin', 'restore': 'raikou-sei', 'discovery': 'raikou-ko',
                  'audit': 'raikou-kai', 'transfer': 'raiju'}
STATES = {'PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED'}
MAX_BYTES = 32768


def plan(component: str, exporter: bool = False) -> list[str]:
    if component not in {'full', 'web', *ROLE_COMPONENT}:
        raise ValueError('Invalid component')
    result = ['database-startup']
    if component in {'full', 'web'}:
        result.append('api-startup')
    workers = list(COMPONENTS) if component == 'full' else ([ROLE_COMPONENT[component]] if component in ROLE_COMPONENT else [])
    if component == 'full' and exporter:
        workers.append('console-detailed-export')
    if workers:
        result.append('workers-startup')
        result.extend('heartbeat:' + worker for worker in workers)
    return result


def _read(path: Path) -> dict:
    with path.open('rb') as source:
        data = source.read(MAX_BYTES + 1)
    if len(data) > MAX_BYTES:
        raise ValueError('Progress file too large')
    value = json.loads(data)
    if not isinstance(value, dict):
        raise ValueError('Invalid progress file')
    return value


def _date(value: object) -> bool:
    if not isinstance(value, str) or len(value) > 40:
        return False
    try:
        parsed = datetime.datetime.fromisoformat(value.replace('Z', '+00:00'))
        return parsed.tzinfo is not None
    except ValueError:
        return False


def read_progress(path: Path, request_id: str, revision: str) -> dict | None:
    """Return a strictly bounded, validated snapshot, or no evidence."""
    try:
        value = _read(path)
        if value.get('request_id') != request_id or value.get('revision') != revision:
            return None
        component = value.get('component')
        exporter = value.get('exporter')
        if type(exporter) is not bool:
            return None
        expected = plan(component, exporter)
        entries = value.get('steps')
        if not isinstance(entries, list) or len(entries) != len(expected):
            return None
        safe = []
        incomplete = False
        for key, entry in zip(expected, entries):
            if not isinstance(entry, dict) or entry.get('id') != key or entry.get('state') not in STATES:
                return None
            start, end = entry.get('started_at'), entry.get('finished_at')
            if start is not None and not _date(start) or end is not None and not _date(end):
                return None
            if entry['state'] == 'PENDING' and (start is not None or end is not None):
                return None
            if entry['state'] == 'RUNNING' and (start is None or end is not None):
                return None
            if entry['state'] in {'SUCCEEDED', 'FAILED'} and (start is None or end is None):
                return None
            if incomplete and entry['state'] != 'PENDING':
                return None
            if entry['state'] != 'SUCCEEDED':
                incomplete = True
            if start and end and datetime.datetime.fromisoformat(end.replace('Z', '+00:00')) < datetime.datetime.fromisoformat(start.replace('Z', '+00:00')):
                return None
            safe.append({'id': key, 'state': entry['state'], 'started_at': start, 'finished_at': end})
        return {'component': component, 'steps': safe}
    except (OSError, ValueError, TypeError, json.JSONDecodeError, KeyError):
        return None


def write_progress(root: Path, revision: str, component: str, exporter: bool, action: str, step: str = '') -> None:
    if not re.fullmatch(r'[0-9a-f]{40}', revision):
        return
    # Serialize independent helper invocations; the runtime and update host
    # do not share the same process. Never modify the authoritative result.
    with (root / 'runtime-progress.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        control = _read(root / 'result.json')
        request = control.get('request_id')
        if (control.get('state') != 'VERIFYING' or control.get('available_revision') != revision
                or not isinstance(request, str) or not re.fullmatch(r'[0-9a-f]{32}', request)):
            return
        target = root / 'runtime-progress.json'
        expected = plan(component, exporter)
        if action == 'init':
            value = {'request_id': request, 'revision': revision, 'component': component, 'exporter': exporter,
                     'steps': [{'id': key, 'state': 'PENDING', 'started_at': None, 'finished_at': None} for key in expected]}
        else:
            snapshot = read_progress(target, request, revision)
            if snapshot is None or snapshot['component'] != component or [entry['id'] for entry in snapshot['steps']] != expected:
                return
            value = {'request_id': request, 'revision': revision, 'component': component, 'exporter': exporter, **snapshot}
            if action == 'fail-current':
                entry = next((entry for entry in value['steps'] if entry['state'] == 'RUNNING'), None)
                if entry is None:
                    return
                action = 'fail'
            else:
                entry = next((entry for entry in value['steps'] if entry['id'] == step), None)
            if entry is None:
                return
            now = datetime.datetime.now(datetime.timezone.utc).isoformat()
            if action == 'start' and entry['state'] == 'PENDING':
                position = value['steps'].index(entry)
                if any(item['state'] != 'SUCCEEDED' for item in value['steps'][:position]) or any(item['state'] == 'RUNNING' for item in value['steps']):
                    return
                entry.update(state='RUNNING', started_at=now)
            elif action in {'complete', 'fail'} and entry['state'] == 'RUNNING':
                entry.update(state='SUCCEEDED' if action == 'complete' else 'FAILED', finished_at=now)
            else:
                return
        fd, temporary = tempfile.mkstemp(prefix='.runtime-progress-', dir=root)
        try:
            os.fchmod(fd, 0o640)
            with os.fdopen(fd, 'w', encoding='utf-8') as destination:
                json.dump(value, destination, separators=(',', ':'))
            os.replace(temporary, target)
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)


if __name__ == '__main__':
    # Telemetry must never prevent a runtime start or alter its exit status.
    try:
        write_progress(Path(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4] == '1', sys.argv[5],
                       sys.argv[6] if len(sys.argv) > 6 else '')
    except (OSError, ValueError, TypeError, IndexError, json.JSONDecodeError):
        pass
